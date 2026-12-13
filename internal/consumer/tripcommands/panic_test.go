package tripcommands

import (
	"bytes"
	"context"
	"encoding/json"
	"log/slog"
	"strings"
	"testing"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/propagation"
	"go.uber.org/goleak"
	"go.uber.org/mock/gomock"

	"github.com/UnusualNick/template/internal/infra/kafka"
	"github.com/UnusualNick/template/internal/observability"
	"github.com/UnusualNick/template/internal/usecase/trip/createcommand"
)

const (
	privatePanic  = "customer-secret: name and token must never leave the process"
	redactedPanic = "[redacted]"
)

func panicEvents(t *testing.T, data []byte) []map[string]any {
	t.Helper()
	var events []map[string]any
	for _, line := range bytes.Split(bytes.TrimSpace(data), []byte("\n")) {
		var entry map[string]any
		if err := json.Unmarshal(line, &entry); err != nil {
			t.Fatalf("invalid JSON log: %v", err)
		}
		if strings.Contains(string(line), privatePanic) {
			t.Fatal("raw panic payload leaked into log")
		}
		if entry["panic.type"] != nil {
			events = append(events, entry)
		}
	}
	return events
}

func awaitStart(t *testing.T, started <-chan struct{}) {
	t.Helper()
	select {
	case <-started:
	case <-time.After(2 * time.Second):
		t.Fatal("partition handler did not start")
	}
}

func TestRunRecoversPartitionPanicWithoutSkippingOffsetOrClosingEarly(t *testing.T) {
	defer goleak.VerifyNone(t)
	previous := otel.GetTextMapPropagator()
	otel.SetTextMapPropagator(propagation.TraceContext{})
	t.Cleanup(func() { otel.SetTextMapPropagator(previous) })

	source, writer, handler, consumer := mocks(t)
	var logs bytes.Buffer
	consumer.logger = slog.New(observability.NewJSONLogHandler(&logs, nil))
	failed := msg(0, validBody)
	failed.Headers = append(failed.Headers, kafka.Header{Key: "traceparent", Value: []byte("00-1234567890abcdef1234567890abcdef-1234567890abcdef-01")})
	skipped := msg(1, validBody)
	other := msg(0, strings.Replace(validBody, "3a7c1e55-2f90-4b6d-9a11-6d4e0f2b8c73", "4a7c1e55-2f90-4b6d-9a11-6d4e0f2b8c73", 1))
	other.Partition = 3
	started := make(chan struct{}, 2)
	panicNow := make(chan struct{})
	finishOther := make(chan struct{})
	closed := make(chan struct{})
	source.EXPECT().Poll(gomock.Any()).Return([]kafka.Record{failed, skipped, other}, nil)
	handler.EXPECT().Execute(gomock.Any(), gomock.Any()).DoAndReturn(func(_ context.Context, command createcommand.Command) (createcommand.Result, error) {
		started <- struct{}{}
		if command.ID.String() == "3a7c1e55-2f90-4b6d-9a11-6d4e0f2b8c73" {
			<-panicNow
			panic(privatePanic)
		}
		<-finishOther
		return createcommand.Result{}, nil
	}).Times(2) // The next offset in the failed partition must not execute.
	source.EXPECT().Commit(gomock.Any(), other).Return(nil)
	source.EXPECT().Release()
	source.EXPECT().Close().Do(func() { close(closed) })
	_ = writer // Any DLQ publish fails the generated GoMock's unexpected-call check.
	done := make(chan error, 1)
	go func() { done <- consumer.Run(context.Background()) }()
	awaitStart(t, started)
	awaitStart(t, started)
	close(panicNow)
	select {
	case <-closed:
		t.Fatal("source closed before all partition goroutines completed")
	case err := <-done:
		t.Fatalf("Run returned before the healthy partition finished: %v", err)
	default:
	}
	close(finishOther)
	err := awaitRun(t, done)
	if err == nil || !strings.Contains(err.Error(), "command partition panic") || strings.Contains(err.Error(), privatePanic) {
		t.Fatalf("Run error must be safe and report panic: %v", err)
	}
	select {
	case <-closed:
	default:
		t.Fatal("source not closed after all partition goroutines finished")
	}
	events := panicEvents(t, logs.Bytes())
	if len(events) != 1 {
		t.Fatalf("panic logged %d times, want once", len(events))
	}
	event := events[0]
	if event["panic.type"] != "string" || event["panic.value"] != redactedPanic || event["trace_id"] != "1234567890abcdef1234567890abcdef" || event["span_id"] != "1234567890abcdef" || event["stack"] == "" {
		t.Fatalf("panic log missing sanitized fields: %v", event)
	}

	// The supervisor may create a fresh consumer: the previously failed offset
	// remains available for an ordinary successful retry.
	retrySource, _, retryHandler, retry := mocks(t)
	retryHandler.EXPECT().Execute(gomock.Any(), gomock.Any()).Return(createcommand.Result{}, nil)
	retrySource.EXPECT().Commit(gomock.Any(), failed).Return(nil)
	if err := retry.Process(context.Background(), failed); err != nil {
		t.Fatalf("retry did not complete: %v", err)
	}
}

func TestPartitionRecoverySurvivesPanickingTracePropagator(t *testing.T) {
	previous := otel.GetTextMapPropagator()
	propagator := NewMockTextMapPropagator(gomock.NewController(t))
	propagator.EXPECT().Extract(gomock.Any(), gomock.Any()).DoAndReturn(func(context.Context, propagation.TextMapCarrier) context.Context {
		panic(privatePanic)
	}).Times(2) // Process extraction and recovery extraction; fallback logs the batch context.
	otel.SetTextMapPropagator(propagator)
	t.Cleanup(func() { otel.SetTextMapPropagator(previous) })
	source, _, _, consumer := mocks(t)
	var logs bytes.Buffer
	consumer.logger = slog.New(observability.NewJSONLogHandler(&logs, nil))
	record := msg(0, validBody)
	if err := consumer.processBatch(context.Background(), []kafka.Record{record}); err == nil || err.Error() != "command partition panic" {
		t.Fatalf("unsafe or missing propagator panic error: %v", err)
	}
	_ = source // Commit or DLQ would be an unexpected generated GoMock call.
	events := panicEvents(t, logs.Bytes())
	if len(events) != 1 || events[0]["panic.value"] != redactedPanic {
		t.Fatalf("recovery should log exactly once even when extraction panics: %v", events)
	}
}

func TestRunRecoversPollPanicAndClosesSource(t *testing.T) {
	defer goleak.VerifyNone(t)
	source, _, _, consumer := mocks(t)
	var logs bytes.Buffer
	consumer.logger = slog.New(observability.NewJSONLogHandler(&logs, nil))
	source.EXPECT().Poll(gomock.Any()).DoAndReturn(func(context.Context) ([]kafka.Record, error) {
		panic(privatePanic)
	})
	source.EXPECT().Close()
	err := consumer.Run(context.Background())
	if err == nil || err.Error() != "command consumer panic" {
		t.Fatalf("unsafe or missing Poll panic error: %v", err)
	}
	events := panicEvents(t, logs.Bytes())
	if len(events) != 1 || events[0]["panic.type"] != "string" || events[0]["panic.value"] != redactedPanic || events[0]["stack"] == "" {
		t.Fatalf("Poll panic should be logged once with safe diagnostics: %v", events)
	}
}
