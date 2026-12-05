// Package positions periodically scans for trips needing a driver position and
// submits bounded, deduplicated push requests without spawning a goroutine per trip.
package positions

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"runtime/debug"
	"sync"
	"time"

	"github.com/google/uuid"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"

	"github.com/UnusualNick/template/internal/domain"
	"github.com/UnusualNick/template/internal/observability"
)

//go:generate go run go.uber.org/mock/mockgen -source=worker.go -destination=mocks_test.go -package=positions -mock_names=StaleTrips=MockStaleTrips,PositionRequester=MockPositionRequester

// StaleTrips is owned by this consumer; storage returns only active trips whose
// most recent position (or start time) precedes before.
type StaleTrips interface {
	ListStale(ctx context.Context, before time.Time) ([]domain.Trip, error)
}

// PositionRequester is owned by this consumer; the gateway must honor ctx.
type PositionRequester interface {
	RequestPosition(ctx context.Context, tripID, driverID uuid.UUID) error
}

// Result values are fixed, low-cardinality metric labels.
const (
	ResultQueued    = "queued"
	ResultDuplicate = "duplicate"
	ResultDropped   = "dropped"
	ResultCancelled = "cancelled"
	ResultSuccess   = "success"
	ResultError     = "error"
)

// Hooks must not block or call Worker methods: gauge callbacks run under locks
// to preserve ordering. Queue depth includes invalidated entries until consumed.
type Hooks struct {
	OnStaleCheck    func(result string) // queued, duplicate, dropped
	OnQueueDepth    func(int)
	OnWorkersActive func(int)
	OnRequest       func(result string, duration time.Duration) // success, error, cancelled
	OnScanError     func(error)
}

// Tick and Now override the clock for deterministic tests.
type Config struct {
	Interval       time.Duration
	StaleAfter     time.Duration
	RequestTimeout time.Duration
	Workers        int
	QueueCapacity  int
	Logger         *slog.Logger
	Hooks          Hooks
	Tick           <-chan time.Time
	Now            func() time.Time
}

var (
	ErrNotStarted     = errors.New("positions worker not started")
	ErrAlreadyStarted = errors.New("positions worker already started")
	errWorkerPanic    = errors.New("positions worker panic")
)

const tracerName = "github.com/UnusualNick/template/internal/worker/positions"

type entry struct {
	trip        domain.Trip
	scanSpan    trace.SpanContext  // a link, never a parent of the async worker span
	cancel      context.CancelFunc // set while executing; guarded by Worker.mu
	invalidated bool               // guarded by Worker.mu
}

// Worker owns one scanner and a fixed number of request goroutines. Start may
// only be called once. Stop is safe for concurrent callers and drains queued
// work unless its context expires, at which point it cancels running requests.
type Worker struct {
	source    StaleTrips
	requester PositionRequester
	cfg       Config
	logger    *slog.Logger
	queue     chan *entry

	mu       sync.Mutex
	pending  map[uuid.UUID]*entry
	started  bool
	scanStop context.CancelFunc
	workStop context.CancelFunc
	done     chan struct{}
	stopOnce sync.Once
	activeMu sync.Mutex // serialize gauge callbacks from concurrent workers
	active   int
}

func New(source StaleTrips, requester PositionRequester, cfg Config) (*Worker, error) {
	if source == nil || requester == nil {
		return nil, errors.New("positions source and requester are required")
	}
	if cfg.Interval <= 0 || cfg.StaleAfter <= 0 || cfg.RequestTimeout <= 0 || cfg.Workers <= 0 || cfg.QueueCapacity <= 0 {
		return nil, fmt.Errorf("positions interval, stale age, request timeout, worker count and queue capacity must be positive")
	}
	if cfg.Now == nil {
		cfg.Now = time.Now
	}
	logger := cfg.Logger
	if logger == nil {
		logger = slog.Default()
	}
	return &Worker{
		source:    source,
		requester: requester,
		cfg:       cfg,
		logger:    logger,
		queue:     make(chan *entry, cfg.QueueCapacity),
		pending:   make(map[uuid.UUID]*entry),
	}, nil
}

// Start launches one scanner and exactly Config.Workers request goroutines.
// Cancellation of ctx stops scanning and drains the queue; call Stop with a
// shutdown budget to bound the drain and cancel requests if that budget expires.
func (w *Worker) Start(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.started {
		return ErrAlreadyStarted
	}
	w.started = true
	scanCtx, scanStop := context.WithCancel(ctx)
	workCtx, workStop := context.WithCancel(context.WithoutCancel(ctx)) // drain after scanner cancellation; preserve context values
	w.scanStop, w.workStop = scanStop, workStop
	w.done = make(chan struct{})

	var workers sync.WaitGroup
	workers.Add(w.cfg.Workers)
	for range w.cfg.Workers {
		go func() {
			defer workers.Done()
			defer func() {
				if recovered := recover(); recovered != nil {
					w.logPanic(workCtx, "positions worker stopped after panic", "worker", uuid.Nil, recovered)
				}
			}()
			w.runWorker(workCtx)
		}()
	}
	go w.scan(scanCtx)
	go func() {
		workers.Wait()
		scanStop()
		workStop()
		close(w.done)
	}()
	return nil
}

// Stop stops scanning first, then waits for the queue and active requests to
// drain. If ctx expires, active requests are canceled and ctx.Err is returned;
// request implementations must respect ctx to guarantee prompt goroutine exit.
func (w *Worker) Stop(ctx context.Context) error {
	w.mu.Lock()
	if !w.started {
		w.mu.Unlock()
		return ErrNotStarted
	}
	done, scanStop, workStop := w.done, w.scanStop, w.workStop
	w.mu.Unlock()
	w.stopOnce.Do(scanStop)
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		workStop()
		return ctx.Err()
	}
}

// PositionArrived invalidates queued requests for a trip and cancels an active
// request. A later scan may enqueue the same UUID again. Identity-checked queue
// entries ensure that an earlier canceled entry cannot consume that new task.
func (w *Worker) PositionArrived(tripID uuid.UUID) {
	w.mu.Lock()
	item := w.pending[tripID]
	delete(w.pending, tripID)
	var cancel context.CancelFunc
	if item != nil {
		item.invalidated = true
		cancel = item.cancel
	}
	w.mu.Unlock()
	if cancel != nil {
		cancel()
	}
}

func (w *Worker) scan(ctx context.Context) {
	defer close(w.queue) // scanner is the sole producer
	defer func() {
		if recovered := recover(); recovered != nil {
			w.logPanic(ctx, "positions scanner stopped after panic", "scan", uuid.Nil, recovered)
		}
	}()
	var ticks <-chan time.Time
	if w.cfg.Tick != nil {
		ticks = w.cfg.Tick
	} else {
		ticker := time.NewTicker(w.cfg.Interval)
		defer ticker.Stop()
		ticks = ticker.C
	}
	for {
		select {
		case <-ctx.Done():
			return
		case _, ok := <-ticks:
			if !ok {
				return
			}
		}
		if ctx.Err() != nil {
			return
		}
		w.scanOnce(ctx)
	}
}

func (w *Worker) scanOnce(ctx context.Context) {
	scanCtx, span := otel.Tracer(tracerName).Start(ctx, "positions.scan")
	defer span.End()
	scanErrorHookCalled := false
	defer func() {
		if recovered := recover(); recovered != nil {
			span.SetAttributes(attribute.String("error.type", "panic"))
			span.SetStatus(codes.Error, "panic")
			w.logPanic(scanCtx, "positions scan panicked", "scan", uuid.Nil, recovered)
			if w.cfg.Hooks.OnScanError != nil && !scanErrorHookCalled {
				func() {
					defer func() {
						if hookPanic := recover(); hookPanic != nil {
							w.logPanic(scanCtx, "positions scan observation panicked", "metric", uuid.Nil, hookPanic)
						}
					}()
					w.cfg.Hooks.OnScanError(errWorkerPanic)
				}()
			}
		}
	}()
	trips, err := w.source.ListStale(scanCtx, w.cfg.Now().Add(-w.cfg.StaleAfter))
	if err != nil {
		if ctx.Err() != nil {
			return
		}
		category := errorType(err, "database_error")
		span.SetAttributes(attribute.String("error.type", category))
		span.SetStatus(codes.Error, category)
		w.logger.WarnContext(scanCtx, "positions scan failed", traceAttrs(scanCtx, "error.type", category)...)
		if w.cfg.Hooks.OnScanError != nil {
			scanErrorHookCalled = true
			w.cfg.Hooks.OnScanError(err)
		}
		return
	}
	for _, trip := range trips {
		if ctx.Err() != nil {
			return
		}
		w.enqueue(scanCtx, trip, span.SpanContext())
	}
}

func errorType(err error, fallback string) string {
	if errors.Is(err, context.DeadlineExceeded) {
		return "timeout"
	}
	if errors.Is(err, context.Canceled) {
		return "canceled"
	}
	return fallback
}

func (w *Worker) enqueue(ctx context.Context, trip domain.Trip, scanSpan trace.SpanContext) {
	result := func() string {
		w.mu.Lock()
		defer w.mu.Unlock()
		if _, exists := w.pending[trip.ID]; exists {
			return ResultDuplicate
		}
		item := &entry{trip: trip, scanSpan: scanSpan}
		select {
		case w.queue <- item:
			w.pending[trip.ID] = item
			if w.cfg.Hooks.OnQueueDepth != nil {
				w.cfg.Hooks.OnQueueDepth(len(w.queue))
			}
			return ResultQueued
		default:
			return ResultDropped
		}
	}()
	if result == ResultDropped {
		w.logger.WarnContext(ctx, "positions queue full; dropping request", traceAttrs(ctx, "trip_id", trip.ID)...)
	}
	if w.cfg.Hooks.OnStaleCheck != nil {
		w.cfg.Hooks.OnStaleCheck(result)
	}
}

func (w *Worker) observeActive(ctx context.Context, delta int) {
	w.activeMu.Lock()
	defer w.activeMu.Unlock()
	w.active += delta
	if w.cfg.Hooks.OnWorkersActive != nil {
		func() {
			defer func() {
				if recovered := recover(); recovered != nil {
					w.logPanic(ctx, "positions active-worker observation panicked", "metric", uuid.Nil, recovered)
				}
			}()
			w.cfg.Hooks.OnWorkersActive(w.active)
		}()
	}
}

func (w *Worker) runWorker(ctx context.Context) {
	for item := range w.queue {
		w.processItem(ctx, item)
	}
}

func (w *Worker) processItem(ctx context.Context, item *entry) {
	started := time.Now()
	taskCtx := ctx
	var taskSpan trace.Span
	var cancel context.CancelFunc
	var err error
	var active, skipped bool
	defer func() {
		if recovered := recover(); recovered != nil {
			err = errWorkerPanic
			w.logPanic(taskCtx, "positions request panicked", "request", item.trip.ID, recovered)
		}
		if taskSpan != nil {
			if err != nil {
				category := errorType(err, "push_error")
				if errors.Is(err, errWorkerPanic) {
					category = "panic"
				}
				taskSpan.SetAttributes(attribute.String("error.type", category))
				taskSpan.SetStatus(codes.Error, category)
			}
			taskSpan.End()
		}
		if cancel != nil {
			cancel()
		}
		if active {
			w.observeActive(taskCtx, -1)
		}
		w.mu.Lock()
		invalidated := item.invalidated
		if w.pending[item.trip.ID] == item {
			delete(w.pending, item.trip.ID)
		}
		w.mu.Unlock()
		if skipped && !invalidated && err == nil {
			return
		}
		result := ResultSuccess
		if err != nil {
			result = ResultError
		}
		if invalidated {
			result = ResultCancelled
		}
		if w.cfg.Hooks.OnRequest != nil {
			elapsed := time.Since(started)
			if skipped {
				elapsed = 0
			}
			func() {
				defer func() {
					if recovered := recover(); recovered != nil {
						w.logPanic(taskCtx, "positions request observation panicked", "metric", item.trip.ID, recovered)
					}
				}()
				w.cfg.Hooks.OnRequest(result, elapsed)
			}()
		}
	}()

	requestCtx, valid := func() (context.Context, bool) {
		w.mu.Lock()
		defer w.mu.Unlock()
		if w.cfg.Hooks.OnQueueDepth != nil {
			w.cfg.Hooks.OnQueueDepth(len(w.queue))
		}
		if w.pending[item.trip.ID] != item {
			return nil, false
		}
		requestCtx, requestCancel := context.WithTimeout(ctx, w.cfg.RequestTimeout)
		cancel = requestCancel
		item.cancel = cancel
		return requestCtx, true
	}()
	if !valid {
		skipped = true
		return
	}
	taskCtx = requestCtx
	options := []trace.SpanStartOption{trace.WithNewRoot()}
	if item.scanSpan.IsValid() {
		options = append(options, trace.WithLinks(trace.Link{SpanContext: item.scanSpan}))
	}
	taskCtx, taskSpan = otel.Tracer(tracerName).Start(requestCtx, "positions.request", options...)
	active = true
	w.observeActive(taskCtx, 1)
	if requestCtx.Err() == nil {
		err = w.requester.RequestPosition(taskCtx, item.trip.ID, item.trip.DriverID)
	} else {
		err = requestCtx.Err()
	}
	if err == nil && requestCtx.Err() != nil {
		err = requestCtx.Err()
	}
}

func (w *Worker) logPanic(ctx context.Context, message, operation string, tripID uuid.UUID, recovered any) {
	attrs := []any{"operation", operation, "panic.type", fmt.Sprintf("%T", recovered), "panic.value", observability.SafePanicValue(recovered), "stack", string(debug.Stack())}
	if tripID != uuid.Nil {
		attrs = append(attrs, "trip_id", tripID)
	}
	w.logger.ErrorContext(ctx, message, traceAttrs(ctx, attrs...)...)
}

func traceAttrs(ctx context.Context, attrs ...any) []any {
	if span := trace.SpanFromContext(ctx).SpanContext(); span.IsValid() {
		attrs = append(attrs, "trace_id", span.TraceID().String(), "span_id", span.SpanID().String())
	}
	return attrs
}
