package tripcommands

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"testing"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/propagation"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"
	"go.uber.org/mock/gomock"

	"github.com/UnusualNick/template/internal/infra/kafka"
	"github.com/UnusualNick/template/internal/observability"
	"github.com/UnusualNick/template/internal/usecase/trip/createcommand"
)

func TestConsumerExtractsKafkaTraceparentIntoHandlerContext(t *testing.T) {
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

	senderCtx, sender := provider.Tracer("bonus-test").Start(context.Background(), "sender")
	senderContext := sender.SpanContext()
	carrier := propagation.MapCarrier{}
	otel.GetTextMapPropagator().Inject(senderCtx, carrier)
	sender.End()
	wantTraceparent := fmt.Sprintf("00-%s-%s-01", senderContext.TraceID(), senderContext.SpanID())
	if carrier.Get("traceparent") != wantTraceparent {
		t.Fatalf("injected traceparent = %q; want %q", carrier.Get("traceparent"), wantTraceparent)
	}
	record := msg(3, validBody) // No trace fields in JSON: the only propagated parent is the Kafka header.
	for key, value := range carrier {
		record.Headers = append(record.Headers, kafka.Header{Key: key, Value: []byte(value)})
	}

	ctrl := gomock.NewController(t)
	source := NewMockSource(ctrl)
	handler := NewMockCommandHandler(ctrl)
	publisher := NewMockPublisher(ctrl)
	var handlerSpan trace.SpanContext
	handler.EXPECT().Execute(gomock.Any(), gomock.Any()).DoAndReturn(func(ctx context.Context, _ createcommand.Command) (createcommand.Result, error) {
		handlerSpan = trace.SpanContextFromContext(ctx)
		if !handlerSpan.IsValid() || handlerSpan.TraceID() != senderContext.TraceID() || handlerSpan.SpanID() == senderContext.SpanID() {
			t.Errorf("handler span = %v; want child in sender trace %v", handlerSpan, senderContext)
		}
		return createcommand.Result{}, nil
	})
	source.EXPECT().Commit(gomock.Any(), record).DoAndReturn(func(ctx context.Context, _ kafka.Record) error {
		if got := trace.SpanContextFromContext(ctx); !got.Equal(handlerSpan) {
			t.Errorf("commit span = %v; want handler consume span %v", got, handlerSpan)
		}
		return nil
	})
	if err := New(source, publisher, handler, nil, nil).Process(context.Background(), record); err != nil {
		t.Fatal(err)
	}
	var consumeCount int
	for _, span := range recorder.Ended() {
		if span.Name() == "consume" {
			consumeCount++
			if span.SpanKind() != trace.SpanKindConsumer || span.Parent().TraceID() != senderContext.TraceID() || span.Parent().SpanID() != senderContext.SpanID() || !span.SpanContext().Equal(handlerSpan) {
				t.Errorf("consume span kind=%v parent=%v context=%v; want consumer child of %v passed to handler %v", span.SpanKind(), span.Parent(), span.SpanContext(), senderContext, handlerSpan)
			}
			if !span.Parent().IsRemote() {
				t.Error("consume parent must be extracted from remote Kafka headers")
			}
		}
	}
	if consumeCount != 1 {
		t.Errorf("ended consume spans = %d; want 1", consumeCount)
	}
}

func TestDLQLogUsesConsumeSpanContext(t *testing.T) {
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

	record := msg(3, "invalid JSON")
	record.Headers = append(record.Headers, kafka.Header{Key: "traceparent", Value: []byte("00-1234567890abcdef1234567890abcdef-1234567890abcdef-01")})
	source, writer, handler, consumer := mocks(t)
	var logs bytes.Buffer
	consumer.logger = slog.New(observability.NewJSONLogHandler(&logs, nil))
	writer.EXPECT().PublishRecord(gomock.Any(), gomock.Any()).Return(nil)
	source.EXPECT().Commit(gomock.Any(), record).Return(nil)
	_ = handler // An invalid command must never reach the generated handler mock.
	if err := consumer.Process(context.Background(), record); err != nil {
		t.Fatal(err)
	}
	var consume trace.SpanContext
	for _, span := range recorder.Ended() {
		if span.Name() == "consume" {
			consume = span.SpanContext()
		}
	}
	if !consume.IsValid() || consume.SpanID().String() == "1234567890abcdef" {
		t.Fatalf("missing child consume span: %v", consume)
	}
	var logEntry map[string]any
	if err := json.Unmarshal(bytes.TrimSpace(logs.Bytes()), &logEntry); err != nil {
		t.Fatal(err)
	}
	if logEntry["trace_id"] != consume.TraceID().String() || logEntry["span_id"] != consume.SpanID().String() {
		t.Fatalf("DLQ log trace/span = %v/%v; want consume span %v", logEntry["trace_id"], logEntry["span_id"], consume)
	}
}
