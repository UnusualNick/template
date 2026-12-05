package container

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"testing"
	"time"

	"github.com/google/uuid"
	"go.uber.org/goleak"
	"go.uber.org/mock/gomock"

	"github.com/UnusualNick/template/internal/consumer/tripcommands"
	"github.com/UnusualNick/template/internal/domain"
	"github.com/UnusualNick/template/internal/infra/kafka"
	positionworker "github.com/UnusualNick/template/internal/worker/positions"
)

func TestCloseConsumerDeadlineCancelsBatchWithoutClosingTelemetry(t *testing.T) {
	baseline := goleak.IgnoreCurrent()
	logger := slog.New(slog.NewTextHandler(&bytes.Buffer{}, nil))
	controller := gomock.NewController(t)
	source := NewMockSource(controller)
	sourceClosed := make(chan struct{})
	source.EXPECT().Poll(gomock.Any()).DoAndReturn(func(context.Context) ([]kafka.Record, error) {
		return []kafka.Record{{Topic: kafka.CommandsTopic, Value: []byte("not json")}}, nil
	})
	source.EXPECT().Release().DoAndReturn(func() {})
	source.EXPECT().Close().DoAndReturn(func() { close(sourceClosed) })
	publisher := NewMockPublisher(controller)
	entered := make(chan struct{})
	canceled := make(chan struct{})
	release := make(chan struct{})
	publisher.EXPECT().PublishRecord(gomock.Any(), gomock.Any()).DoAndReturn(func(ctx context.Context, _ kafka.Record) error {
		close(entered)
		<-ctx.Done()
		close(canceled)
		<-release // Simulate downstream work that ignores cancellation after observing it.
		return ctx.Err()
	})
	handler := NewMockCommandHandler(controller) // Invalid JSON must never reach Execute.
	consumer := tripcommands.New(source, publisher, handler, nil, logger)
	consumerCtx, cancelConsumer := context.WithCancel(context.Background())
	defer cancelConsumer()
	done := make(chan struct{})
	go func() {
		defer close(done)
		_ = consumer.Run(consumerCtx)
	}()
	// Always unblock and join the test consumer, even when an assertion fails.
	t.Cleanup(func() {
		cancelConsumer()
		consumer.Close()
		select {
		case <-release:
		default:
			close(release)
		}
		select {
		case <-done:
		case <-time.After(3 * time.Second):
			t.Error("test consumer did not exit")
		}
		goleak.VerifyNone(t, baseline)
	})
	select {
	case <-entered:
	case <-time.After(3 * time.Second):
		t.Fatal("consumer did not enter in-flight batch")
	}
	telemetry := make(chan struct{})
	app := &App{
		consumer: consumer, consumerCancel: cancelConsumer, consumerDone: done, logger: logger,
		telemetryShutdown: func(context.Context) error { close(telemetry); return nil },
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
	defer cancel()
	closed := make(chan error, 1)
	go func() { closed <- app.Close(ctx) }()
	select {
	case <-canceled:
	case <-time.After(3 * time.Second):
		t.Fatal("shutdown did not cancel the in-flight batch at the shared deadline")
	}
	select {
	case err := <-closed:
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("Close() error = %v, want deadline exceeded", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("Close blocked behind an in-flight batch after its deadline")
	}
	select {
	case <-telemetry:
		t.Fatal("telemetry closed while the consumer batch was still active")
	default:
	}
	if err := app.Close(context.Background()); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("repeated Close() error = %v, want original deadline error", err)
	}
	close(release)
	<-done
	<-sourceClosed
	select {
	case <-telemetry:
		t.Fatal("timed-out Close must not close telemetry after a later drain")
	default:
	}
}

func TestCloseWorkerDeadlineDoesNotFlushTelemetry(t *testing.T) {
	baseline := goleak.IgnoreCurrent()
	logger := slog.New(slog.NewTextHandler(&bytes.Buffer{}, nil))
	ticks := make(chan time.Time, 1)
	trip := domain.Trip{ID: uuid.New(), DriverID: uuid.New(), Status: domain.TripStatusActive}
	source := NewMockStaleTrips(gomock.NewController(t))
	source.EXPECT().ListStale(gomock.Any(), gomock.Any()).Return([]domain.Trip{trip}, nil)
	entered := make(chan struct{})
	release := make(chan struct{})
	requester := NewMockPositionRequester(gomock.NewController(t))
	requester.EXPECT().RequestPosition(gomock.Any(), trip.ID, trip.DriverID).DoAndReturn(func(ctx context.Context, _, _ uuid.UUID) error {
		close(entered)
		<-release
		return ctx.Err()
	})
	worker, err := positionworker.New(source, requester, positionworker.Config{
		Interval: time.Minute, StaleAfter: time.Minute, RequestTimeout: 5 * time.Second,
		Workers: 1, QueueCapacity: 1, Tick: ticks, Logger: logger,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := worker.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		select {
		case <-release:
		default:
			close(release)
		}
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		if err := worker.Stop(ctx); err != nil {
			t.Errorf("test worker did not exit: %v", err)
		}
		goleak.VerifyNone(t, baseline)
	})
	ticks <- time.Now()
	select {
	case <-entered:
	case <-time.After(3 * time.Second):
		t.Fatal("worker did not enter in-flight request")
	}
	telemetry := make(chan struct{})
	app := &App{worker: worker, logger: logger, telemetryShutdown: func(context.Context) error {
		close(telemetry)
		return nil
	}}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
	defer cancel()
	closed := make(chan error, 1)
	go func() { closed <- app.Close(ctx) }()
	select {
	case err := <-closed:
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("Close() error = %v, want deadline exceeded", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("Close blocked on the worker after its deadline")
	}
	select {
	case <-telemetry:
		t.Fatal("telemetry closed while a worker request was still active")
	default:
	}
	close(release)
	if err := worker.Stop(context.Background()); err != nil {
		t.Fatalf("worker did not finish after release: %v", err)
	}
}

func TestCloseExpiredBudgetDoesNotCloseTelemetry(t *testing.T) {
	telemetry := make(chan struct{})
	app := &App{telemetryShutdown: func(context.Context) error { close(telemetry); return nil }}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := app.Close(ctx); !errors.Is(err, context.Canceled) {
		t.Fatalf("Close() error = %v, want canceled", err)
	}
	select {
	case <-telemetry:
		t.Fatal("telemetry closed after shared budget expired")
	default:
	}
}
