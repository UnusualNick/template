package container

import (
	"context"
	"log/slog"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/UnusualNick/template/internal/config"
	"github.com/UnusualNick/template/internal/consumer/tripcommands"
	"github.com/UnusualNick/template/internal/infra/kafka"
	"github.com/UnusualNick/template/internal/observability"
	"github.com/UnusualNick/template/internal/usecase/trip/createcommand"
)

// superviseConsumer creates a NEW group reader after any failed commit or DLQ
// write. Reusing the old fetch position could commit past a failed message;
// a new group member starts from the last durable committed offset instead.
func (a *App) superviseConsumer(ctx context.Context, cfg config.Config, command *createcommand.Usecase, metrics *observability.MessagingMetrics, client *kgo.Client) {
	defer close(a.consumerDone)
	for ctx.Err() == nil {
		reader, err := kafka.NewReader(cfg.BrokerBrokers, cfg.TripCommandsTopic, cfg.ConsumerGroup)
		if err != nil {
			a.logger.WarnContext(ctx, "command consumer reader unavailable", "error.type", "broker_config")
			if !retryConsumer(ctx) {
				return
			}
			continue
		}
		consumer := tripcommands.New(reader, &kafka.Writer{Client: client}, command, metrics, a.logger,
			tripcommands.WithDLQTopic(cfg.TripCommandsDLQTopic),
			tripcommands.WithWorkers(3),
			tripcommands.WithRequestTimeout(cfg.BrokerRequestTimeout),
		)
		a.consumerMu.Lock()
		if ctx.Err() != nil {
			a.consumerMu.Unlock()
			consumer.Close()
			return
		}
		a.consumer = consumer
		a.consumerMu.Unlock()

		err = consumer.Run(ctx)
		consumer.Close()
		a.consumerMu.Lock()
		if a.consumer == consumer {
			a.consumer = nil
		}
		a.consumerMu.Unlock()
		if ctx.Err() != nil {
			return
		}
		if err != nil {
			a.logger.WarnContext(ctx, "command consumer restarting with committed offsets", "error.type", "processing_failed")
		}
		if !retryConsumer(ctx) {
			return
		}
	}
}

func retryConsumer(ctx context.Context) bool {
	timer := time.NewTimer(time.Second)
	defer timer.Stop()
	select {
	case <-timer.C:
		return true
	case <-ctx.Done():
		return false
	}
}

// BeginShutdown stops accepting new broker messages while the public servers
// drain. It is idempotent and does not interrupt an in-flight batch.
func (a *App) BeginShutdown() {
	if a == nil {
		return
	}
	// Close active WatchTripPositions streams before gRPC GracefulStop waits
	// for them, otherwise an idle stream could occupy the full shutdown budget.
	if a.positionHub != nil {
		a.positionHub.Close()
	}
	if a.consumerCancel != nil {
		a.consumerCancel()
	}
	a.consumerMu.Lock()
	current := a.consumer
	a.consumerMu.Unlock()
	if current != nil {
		current.Close()
	}
}

// stopConsumer waits for the current batch before closing the shared DLQ
// writer, database and telemetry providers.
func (a *App) stopConsumer(ctx context.Context) error {
	a.BeginShutdown()
	// Close only stops polling. Tie the current batch to the same grace period
	// used by the servers and worker, so detached batch work is canceled when
	// that period expires rather than continuing for its processing timeout.
	a.consumerMu.Lock()
	current := a.consumer
	a.consumerMu.Unlock()
	if current != nil {
		current.Shutdown(ctx)
	}
	if a.consumerDone != nil {
		select {
		case <-a.consumerDone:
		case <-ctx.Done():
			if a.logger != nil {
				a.logger.WarnContext(ctx, "command consumer shutdown timed out", slog.String("error.type", "timeout"))
			}
			return ctx.Err()
		}
	}
	return nil
}
