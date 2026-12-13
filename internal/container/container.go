// Package container wires infrastructure to consumer-owned usecase interfaces.
// No business or transport package constructs a pool.
package container

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/twmb/franz-go/pkg/kgo"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/grpc"

	"github.com/UnusualNick/template/internal/config"
	"github.com/UnusualNick/template/internal/consumer/tripcommands"
	"github.com/UnusualNick/template/internal/domain"
	"github.com/UnusualNick/template/internal/gateway/push"
	grpcapi "github.com/UnusualNick/template/internal/grpc"
	"github.com/UnusualNick/template/internal/infra/kafka"
	"github.com/UnusualNick/template/internal/observability"
	"github.com/UnusualNick/template/internal/storage/postgres"
	positionstream "github.com/UnusualNick/template/internal/stream/positions"
	"github.com/UnusualNick/template/internal/transport/httpapi"
	httppositions "github.com/UnusualNick/template/internal/transport/httpapi/positions"
	tripcreate "github.com/UnusualNick/template/internal/usecase/trip/create"
	"github.com/UnusualNick/template/internal/usecase/trip/createcommand"
	tripfinish "github.com/UnusualNick/template/internal/usecase/trip/finish"
	tripget "github.com/UnusualNick/template/internal/usecase/trip/get"
	positionlist "github.com/UnusualNick/template/internal/usecase/trip/positions/list"
	positionsave "github.com/UnusualNick/template/internal/usecase/trip/positions/save"
	positionworker "github.com/UnusualNick/template/internal/worker/positions"
)

// App owns the server and resources created by New.
type App struct {
	Server            *http.Server
	GRPCServer        *grpc.Server
	pool              *pgxpool.Pool
	worker            *positionworker.Worker
	push              *push.Client
	producer          *kafka.Producer
	positionHub       *positionstream.Hub
	consumer          *tripcommands.Consumer
	consumerMu        sync.Mutex
	consumerCancel    context.CancelFunc
	consumerDone      chan struct{}
	telemetryShutdown func(context.Context) error
	logger            *slog.Logger
	closeOnce         sync.Once
	closeErr          error
}

// tripActions adapts the three independently tested actions to the generated
// transport's stable three-method contract.
type tripActions struct {
	create    *tripcreate.UseCase
	get       *tripget.UseCase
	finish    *tripfinish.UseCase
	streams   *streamBoundary
	logger    *slog.Logger
	publisher interface {
		Publish(context.Context, domain.Trip) error
	}
	publishTimeout time.Duration
}

func (a tripActions) Create(ctx context.Context, input domain.CreateTrip) (domain.Trip, error) {
	trip, err := a.create.Execute(ctx, input)
	if err == nil {
		logTripEvent(ctx, a.logger, "trip created", trip.ID)
	}
	return trip, err
}

func (a tripActions) Get(ctx context.Context, id uuid.UUID) (domain.Trip, error) {
	return a.get.Execute(ctx, id)
}

func (a tripActions) Finish(ctx context.Context, id uuid.UUID) (domain.Trip, error) {
	trip, err := a.finishAndCloseStream(ctx, id)
	if err != nil {
		return trip, err
	}
	logTripEvent(ctx, a.logger, "trip completed", trip.ID)
	// Kafka is not part of the database transaction. A failed publication must
	// be observable but cannot undo the committed finish or change its response.
	if a.publisher != nil {
		// The database commit has already succeeded. A disconnected HTTP/gRPC
		// client must not pre-cancel this best-effort broker publication; retain
		// trace values but give the independent attempt a strict time budget.
		publishCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), a.publishTimeout)
		defer cancel()
		if publishErr := a.publisher.Publish(publishCtx, trip); publishErr != nil {
			a.logger.ErrorContext(ctx, "trip completion event publish failed", "error.type", "broker_publish_failed")
		}
	}
	return trip, nil
}

func (a tripActions) finishAndCloseStream(ctx context.Context, id uuid.UUID) (domain.Trip, error) {
	if a.streams == nil {
		return a.finish.Execute(ctx, id)
	}
	unlock := a.streams.lock(id)
	defer unlock()
	trip, err := a.finish.Execute(ctx, id)
	if err == nil {
		a.streams.hub.Finish(id)
	}
	return trip, err
}

func logTripEvent(ctx context.Context, logger *slog.Logger, event string, tripID uuid.UUID) {
	attrs := []any{"trip_id", tripID.String()}
	if span := trace.SpanFromContext(ctx).SpanContext(); span.IsValid() {
		attrs = append(attrs, "trace_id", span.TraceID().String(), "span_id", span.SpanID().String())
	}
	logger.InfoContext(ctx, event, attrs...)
}

// New validates the database connection before accepting HTTP or gRPC requests.
// ctx is the service lifecycle context, not a single request's context.
func New(ctx context.Context, cfg config.Config, logger *slog.Logger) (_ *App, err error) {
	telemetryShutdown := observability.Init(ctx, logger)
	defer func() {
		if err != nil {
			ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
			defer cancel()
			if shutdownErr := telemetryShutdown(ctx); shutdownErr != nil && logger != nil {
				logger.Warn("telemetry shutdown failed", "error", shutdownErr)
			}
		}
	}()
	poolConfig, err := pgxpool.ParseConfig(cfg.DatabaseURL)
	if err != nil {
		return nil, err
	}
	poolConfig.MaxConns = cfg.DatabaseMaxConns
	poolConfig.MinConns = cfg.DatabaseMinConns
	poolConfig.MaxConnLifetime = cfg.DatabaseMaxConnLifetime
	poolConfig.ConnConfig.ConnectTimeout = cfg.DatabaseConnectTimeout
	poolConfig.ConnConfig.Tracer = observability.NewPGXTracer(logger)

	startupCtx, cancelStartup := context.WithTimeout(ctx, cfg.DatabaseConnectTimeout)
	defer cancelStartup()
	pool, err := pgxpool.NewWithConfig(startupCtx, poolConfig)
	if err != nil {
		return nil, err
	}
	if err := pool.Ping(startupCtx); err != nil {
		pool.Close()
		return nil, err
	}

	counters, err := observability.NewTripCounters()
	if err != nil {
		pool.Close()
		return nil, err
	}
	positionMetrics, err := observability.NewPositionMetrics()
	if err != nil {
		pool.Close()
		return nil, err
	}
	positionHub, err := positionstream.New(cfg.PositionStreamBuffer)
	if err != nil {
		pool.Close()
		return nil, err
	}
	defer func() {
		if err != nil {
			positionHub.Close()
		}
	}()
	streams := &streamBoundary{hub: positionHub}
	pushClient, err := push.New(cfg.PushGRPCAddr, cfg.PushRequestTimeout)
	if err != nil {
		pool.Close()
		return nil, err
	}
	messagingMetrics, err := observability.NewMessagingMetrics()
	if err != nil {
		_ = pushClient.Close()
		pool.Close()
		return nil, err
	}
	brokerClient, err := kafka.NewClient(cfg.BrokerBrokers, kgo.RecordDeliveryTimeout(cfg.BrokerRequestTimeout))
	if err != nil {
		_ = pushClient.Close()
		pool.Close()
		return nil, err
	}
	producer := kafka.NewProducer(brokerClient, cfg.TripEventsTopic, logger, messagingMetrics)
	txManager := postgres.NewTxManager(pool)
	repository := postgres.NewTripRepository(txManager, cfg.DatabaseQueryTimeout)
	worker, err := positionworker.New(repository, pushClient, positionworker.Config{
		Interval: cfg.PositionCheckInterval, StaleAfter: cfg.PositionStaleAfter,
		RequestTimeout: cfg.PushRequestTimeout, Workers: cfg.PositionWorkers,
		QueueCapacity: cfg.PositionQueueSize, Logger: logger,
		Hooks: positionworker.Hooks{
			OnStaleCheck: positionMetrics.StaleCheck, OnQueueDepth: positionMetrics.QueueDepth,
			OnWorkersActive: positionMetrics.WorkersActive, OnRequest: positionMetrics.Request,
		},
	})
	if err != nil {
		producer.Close()
		_ = pushClient.Close()
		pool.Close()
		return nil, err
	}
	positionMetrics.QueueDepth(0)
	positionMetrics.WorkersActive(0)
	positionSave := positionsave.New(repository, txManager, nil, func(ctx context.Context, tripID uuid.UUID) {
		worker.PositionArrived(tripID)
		positionMetrics.Saved(ctx)
	})
	streamingSave := positionAction{save: positionSave, streams: streams}
	positionList := positionlist.New(repository)
	tripActions := tripActions{
		create:         tripcreate.New(repository, txManager, nil, nil, counters.Created),
		get:            tripget.New(repository),
		finish:         tripfinish.New(repository, txManager, counters.Completed),
		streams:        streams,
		logger:         logger,
		publisher:      producer,
		publishTimeout: cfg.BrokerRequestTimeout,
	}
	commandUC := createcommand.New(
		tripcreate.New(repository, txManager, nil, nil, nil),
		postgres.NewProcessedCommandsRepository(txManager, cfg.DatabaseQueryTimeout),
		txManager, counters.Created,
	)
	grpcServer := grpcapi.NewServer(grpcCreateAction{tripActions}, tripActions.get,
		grpcFinishAction{tripActions}, streamingSave, positionList, logger, positionHub)
	handler := httpapi.NewHandler(tripActions, pool, cfg.DatabaseQueryTimeout, logger, httpapi.PositionHandlers{
		Create: httppositions.NewCreate(streamingSave), List: httppositions.NewList(positionList),
	})
	// chi installs these outside the routes, preserving a stable route template.
	// Outer to inner: Recover → Tracing → Logging → Metrics → routes.
	routes := httpapi.NewRouter(handler,
		observability.Recover(logger, handler.WriteInternalError), observability.Tracing(),
		observability.Logging(logger), observability.HTTPMiddleware(logger),
	)

	if err := worker.Start(ctx); err != nil {
		producer.Close()
		_ = pushClient.Close()
		pool.Close()
		return nil, err
	}
	logger.InfoContext(ctx, "positions worker started", "workers", cfg.PositionWorkers, "queue_capacity", cfg.PositionQueueSize)
	consumerCtx, cancelConsumer := context.WithCancel(ctx)
	app := &App{
		pool: pool, worker: worker, push: pushClient, producer: producer, positionHub: positionHub,
		GRPCServer: grpcServer, consumerCancel: cancelConsumer, consumerDone: make(chan struct{}),
		telemetryShutdown: telemetryShutdown, logger: logger, Server: &http.Server{
			Addr: cfg.HTTPAddr, Handler: routes, ReadTimeout: cfg.HTTPReadTimeout,
			ReadHeaderTimeout: cfg.HTTPReadHeaderTimeout, WriteTimeout: cfg.HTTPWriteTimeout,
			IdleTimeout: cfg.HTTPIdleTimeout,
		},
	}
	go app.superviseConsumer(consumerCtx, cfg, commandUC, messagingMetrics, brokerClient)
	return app, nil
}

// Close runs after both public servers have stopped: drain the consumer and
// worker before closing clients, the database pool, and telemetry.
func (a *App) Close(ctx context.Context) error {
	if a == nil {
		return nil
	}
	a.closeOnce.Do(func() {
		if err := a.stopConsumer(ctx); err != nil {
			a.closeErr = errors.Join(a.closeErr, err)
		}
		if a.worker != nil {
			if err := a.worker.Stop(ctx); err != nil {
				a.closeErr = errors.Join(a.closeErr, err)
				if a.logger != nil {
					a.logger.WarnContext(ctx, "positions worker shutdown timed out", "error.type", "timeout")
				}
			} else if a.logger != nil {
				a.logger.InfoContext(ctx, "positions worker stopped")
			}
		}
		// A failed drain means a batch or worker may still be using the shared
		// clients, database, and telemetry. Do not block in pool.Close (which
		// waits for checked-out connections) or close a resource underneath
		// that work. main exits with an error when the shared budget expires.
		if err := ctx.Err(); err != nil {
			a.closeErr = errors.Join(a.closeErr, err)
		}
		if a.closeErr != nil {
			return
		}
		if a.push != nil {
			a.closeErr = errors.Join(a.closeErr, a.push.Close())
		}
		if a.producer != nil {
			a.producer.Close()
		}
		if err := ctx.Err(); err != nil {
			a.closeErr = errors.Join(a.closeErr, err)
			return
		}
		if a.pool != nil {
			a.pool.Close()
		}
		if err := ctx.Err(); err != nil {
			a.closeErr = errors.Join(a.closeErr, err)
			return
		}
		if a.telemetryShutdown != nil {
			if err := a.telemetryShutdown(ctx); err != nil && a.logger != nil {
				// Exporters are optional: an unavailable collector must not turn a
				// successful SIGTERM drain into a failed service exit.
				a.logger.WarnContext(ctx, "telemetry shutdown failed", "error.type", "exporter_unavailable")
			}
		}
	})
	return a.closeErr
}
