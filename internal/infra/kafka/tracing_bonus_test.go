package kafka

import (
	"context"
	"encoding/json"
	"fmt"
	"testing"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/propagation"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"
	"go.uber.org/mock/gomock"
)

func TestProducerInjectsPublishSpanIntoKafkaHeaders(t *testing.T) {
	// Global OTel state must be restored; this test must not run in parallel.
	previousProvider := otel.GetTracerProvider()
	previousPropagator := otel.GetTextMapPropagator()
	recorder := tracetest.NewSpanRecorder()
	provider := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(recorder))
	otel.SetTracerProvider(provider)
	otel.SetTextMapPropagator(propagation.TraceContext{})
	t.Cleanup(func() {
		otel.SetTextMapPropagator(previousPropagator)
		otel.SetTracerProvider(previousProvider)
		if err := provider.Shutdown(context.Background()); err != nil {
			t.Error(err)
		}
	})

	ctx, parent := provider.Tracer("bonus-test").Start(context.Background(), "upstream")
	parentContext := parent.SpanContext()
	publisher := NewMockPublisher(gomock.NewController(t))
	publisher.EXPECT().PublishRecord(gomock.Any(), gomock.Any()).DoAndReturn(func(ctx context.Context, record Record) error {
		publishContext := trace.SpanContextFromContext(ctx)
		if !publishContext.IsValid() || publishContext.SpanID() == parentContext.SpanID() || publishContext.TraceID() != parentContext.TraceID() {
			t.Errorf("publisher context = %v; want new publish span in upstream trace %v", publishContext, parentContext)
		}
		var traceparent string
		for _, header := range record.Headers {
			if header.Key == "traceparent" {
				traceparent = string(header.Value)
			}
		}
		want := fmt.Sprintf("00-%s-%s-01", publishContext.TraceID(), publishContext.SpanID())
		if traceparent != want {
			t.Errorf("Kafka traceparent = %q; want active publish span %q", traceparent, want)
		}
		var body map[string]any
		if err := json.Unmarshal(record.Value, &body); err != nil {
			t.Errorf("event JSON: %v", err)
		} else if _, present := body["trace_id"]; present {
			t.Error("trace ID belongs in Kafka headers, not event body")
		} else if _, present := body["traceparent"]; present {
			t.Error("traceparent belongs in Kafka headers, not event body")
		}
		return nil
	})
	if err := NewProducerWithPublisher(publisher, EventsTopic, nil, nil).Publish(ctx, completedTrip()); err != nil {
		t.Fatal(err)
	}
	parent.End()
	var publishCount int
	for _, span := range recorder.Ended() {
		if span.Name() == "publish" {
			publishCount++
			if span.SpanKind() != trace.SpanKindProducer || !span.Parent().Equal(parentContext) {
				t.Errorf("publish span kind=%v parent=%v; want producer child of %v", span.SpanKind(), span.Parent(), parentContext)
			}
		}
	}
	if publishCount != 1 {
		t.Errorf("ended publish spans = %d; want 1", publishCount)
	}
}
