package tripcommands

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"runtime/debug"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"

	"github.com/UnusualNick/template/internal/domain"
	"github.com/UnusualNick/template/internal/infra/kafka"
	"github.com/UnusualNick/template/internal/observability"
	"github.com/UnusualNick/template/internal/usecase/trip/createcommand"
)

//go:generate go run go.uber.org/mock/mockgen -source=consumer.go -destination=mocks_test.go -package=tripcommands

// Source permits deterministic tests and keeps Kafka details out of the
// command handler. Release unlocks franz-go group rebalancing after each batch.
type Source interface {
	Poll(context.Context) ([]kafka.Record, error)
	Commit(context.Context, kafka.Record) error
	Release()
	Close()
}
type CommandHandler interface {
	Execute(context.Context, createcommand.Command) (createcommand.Result, error)
}

type Publisher interface {
	PublishRecord(context.Context, kafka.Record) error
}

type Consumer struct {
	source            Source
	dlq               Publisher
	handler           CommandHandler
	metrics           *observability.MessagingMetrics
	logger            *slog.Logger
	dlqTopic          string
	workers           int
	processingTimeout time.Duration
	requestTimeout    time.Duration
	now               func() time.Time
	stateMu           sync.Mutex
	started           bool
	closed            bool
	pollCancel        context.CancelFunc
	batchCancel       context.CancelFunc
	shutdownCtx       context.Context
	stopShutdownWatch func() bool
	closeSource       sync.Once
	lagMu             sync.Mutex
	lag               map[partitionKey]partitionLag
}
type Option func(*Consumer)

func WithWorkers(n int) Option {
	return func(c *Consumer) {
		if n > 0 {
			c.workers = n
		}
	}
}

func WithDLQTopic(topic string) Option {
	return func(c *Consumer) {
		if topic != "" {
			c.dlqTopic = topic
		}
	}
}

func WithProcessingTimeout(d time.Duration) Option {
	return func(c *Consumer) {
		if d > 0 {
			c.processingTimeout = d
		}
	}
}

// WithRequestTimeout bounds each outgoing DLQ write and offset commit.
func WithRequestTimeout(d time.Duration) Option {
	return func(c *Consumer) {
		if d > 0 {
			c.requestTimeout = d
		}
	}
}

func New(source Source, dlq Publisher, handler CommandHandler, metrics *observability.MessagingMetrics, logger *slog.Logger, options ...Option) *Consumer {
	if logger == nil {
		logger = slog.Default()
	}
	c := &Consumer{source: source, dlq: dlq, handler: handler, metrics: metrics, logger: logger, dlqTopic: kafka.DLQTopic, workers: 4, processingTimeout: 2 * time.Minute, requestTimeout: 5 * time.Second, now: time.Now, lag: make(map[partitionKey]partitionLag)}
	for _, option := range options {
		option(c)
	}
	return c
}

// Close interrupts polling but never tears down a connection during an
// in-flight batch. Run closes the reader after committing the batch. Close is
// safe before Run, while Run is active, and after Run has returned.
func (c *Consumer) Close() {
	c.stateMu.Lock()
	if c.closed {
		c.stateMu.Unlock()
		return
	}
	c.closed = true
	cancel := c.pollCancel
	started := c.started
	c.stateMu.Unlock()
	if cancel != nil {
		cancel()
	}
	if !started {
		c.closeSource.Do(func() {
			if c.source != nil {
				c.source.Close()
			}
		})
	}
}

// Shutdown stops polling, allows the current batch to drain during ctx's grace
// period, and cancels batch work when that period expires. Unlike Close, it
// bounds detached batch work by the application's shutdown deadline.
func (c *Consumer) Shutdown(ctx context.Context) {
	c.Close()
	c.stateMu.Lock()
	defer c.stateMu.Unlock()
	// If Run has finished (or never started), there is no batch to watch.
	if c.pollCancel == nil || c.shutdownCtx != nil {
		return
	}
	c.shutdownCtx = ctx
	c.stopShutdownWatch = context.AfterFunc(ctx, func() {
		c.stateMu.Lock()
		defer c.stateMu.Unlock()
		if c.batchCancel != nil {
			c.batchCancel()
		}
	})
	// AfterFunc is asynchronous when ctx is already done. Make registration
	// atomic with an expired grace period as well as future batch registration.
	if ctx.Err() != nil && c.batchCancel != nil {
		c.batchCancel()
	}
}

// Run processes at most workers partitions concurrently and all messages of
// each partition serially. It waits for the current batch before stopping.
// Kafka poll failures (including broker outages) recover without killing HTTP.
func (c *Consumer) Run(ctx context.Context) (runErr error) {
	// Poll and batch setup execute on this goroutine; partition workers have
	// their own recovery below. A panic must reach the supervisor as an error.
	defer func() {
		if recovered := recover(); recovered != nil {
			c.logPanic(ctx, "command consumer panicked", recovered)
			runErr = errors.New("command consumer panic")
		}
	}()
	if c.source == nil || c.dlq == nil || c.handler == nil {
		return errors.New("command consumer dependencies unavailable")
	}
	pollCtx, cancelPoll := context.WithCancel(ctx)
	c.stateMu.Lock()
	if c.closed || c.started {
		c.stateMu.Unlock()
		cancelPoll()
		return nil
	}
	c.started, c.pollCancel = true, cancelPoll
	c.stateMu.Unlock()
	defer func() {
		cancelPoll()
		c.stateMu.Lock()
		c.pollCancel = nil
		if c.batchCancel != nil {
			c.batchCancel()
			c.batchCancel = nil
		}
		if c.stopShutdownWatch != nil {
			c.stopShutdownWatch()
			c.stopShutdownWatch = nil
		}
		c.shutdownCtx = nil
		c.stateMu.Unlock()
		c.closeSource.Do(c.source.Close)
		c.logger.InfoContext(ctx, "command consumer stopped")
	}()
	c.logger.InfoContext(ctx, "command consumer started")
	for pollCtx.Err() == nil {
		records, pollErr := c.source.Poll(pollCtx)
		if len(records) == 0 {
			c.source.Release()
			if pollCtx.Err() != nil {
				break
			}
			if pollErr != nil {
				c.logger.WarnContext(pollCtx, "command consumer poll failed", "error.type", "broker_error")
				if !wait(pollCtx, time.Second) {
					break
				}
			}
			continue
		}
		// Poll's context can already be canceled. Do not lose fetched records:
		// finish the in-flight batch, unless shutdown grace expires first.
		workCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), c.processingTimeout)
		c.stateMu.Lock()
		c.batchCancel = cancel
		if c.shutdownCtx != nil && c.shutdownCtx.Err() != nil {
			cancel()
		}
		c.stateMu.Unlock()
		err := c.processBatch(workCtx, records)
		c.stateMu.Lock()
		c.batchCancel = nil
		c.stateMu.Unlock()
		cancel()
		c.source.Release()
		if err != nil {
			return err
		}
		if pollErr != nil {
			c.logger.WarnContext(pollCtx, "command consumer poll failed", "error.type", "broker_error")
			if !wait(pollCtx, time.Second) {
				break
			}
		}
	}
	return nil
}

func wait(ctx context.Context, duration time.Duration) bool {
	timer := time.NewTimer(duration)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}

const (
	invalidCommandReason = "invalid_command"
	malformedJSONReason  = "malformed_json"
)

type partitionKey [2]string

type partitionLag struct {
	highWatermark   int64
	committedOffset int64
}

func (c *Consumer) trackLag(ctx context.Context, record kafka.Record, committed bool) {
	key := partitionKey{record.Topic, strconv.FormatInt(int64(record.Partition), 10)}
	c.lagMu.Lock()
	defer c.lagMu.Unlock()
	if c.lag == nil {
		c.lag = make(map[partitionKey]partitionLag)
	}
	state, present := c.lag[key]
	if !present {
		state.committedOffset = record.Offset
	}
	state.highWatermark = max(state.highWatermark, record.HighWatermark)
	if committed {
		state.committedOffset = max(state.committedOffset, record.Offset+1)
	}
	c.lag[key] = state
	var total int64
	for _, part := range c.lag {
		total += max(0, part.highWatermark-part.committedOffset)
	}
	c.metrics.ConsumerLag(ctx, total)
}

func (c *Consumer) processBatch(ctx context.Context, records []kafka.Record) error {
	groups := make(map[partitionKey][]kafka.Record)
	var keys []partitionKey
	for _, record := range records {
		key := partitionKey{record.Topic, strconv.FormatInt(int64(record.Partition), 10)}
		if _, present := groups[key]; !present {
			keys = append(keys, key)
		}
		groups[key] = append(groups[key], record)
	}
	// The broker delivers each partition in offset order. Never run two
	// batches of the same partition concurrently.
	limit := make(chan struct{}, c.workers)
	var wg sync.WaitGroup
	var mu sync.Mutex
	var firstErr error
	for _, record := range records {
		c.trackLag(ctx, record, false)
	}
	for _, key := range keys {
		limit <- struct{}{}
		wg.Add(1)
		go func(key partitionKey) {
			defer wg.Done()
			defer func() { <-limit }()
			var current kafka.Record
			defer func() {
				if recovered := recover(); recovered != nil {
					mu.Lock()
					if firstErr == nil {
						firstErr = errors.New("command partition panic")
					}
					mu.Unlock()
					c.logRecordPanic(ctx, current, recovered)
				}
			}()
			for _, record := range groups[key] {
				current = record
				if err := c.Process(ctx, record); err != nil {
					mu.Lock()
					if firstErr == nil {
						firstErr = err
					}
					mu.Unlock()
					return // do not skip a failed offset in this partition
				}
				c.trackLag(ctx, record, true)
			}
		}(key)
	}
	wg.Wait()
	return firstErr
}

// Extraction is also untrusted (a custom propagator can panic). Fall back to
// the batch context rather than panicking again while recovering a worker.
func (c *Consumer) logRecordPanic(ctx context.Context, record kafka.Record, recovered any) {
	defer func() {
		if recover() != nil {
			c.logPanic(ctx, "command partition panicked", recovered)
		}
	}()
	c.logPanic(recordContext(ctx, record), "command partition panicked", recovered)
}

// logPanic must never panic itself, including if a custom slog handler fails.
// Neither the returned error nor the log contains an arbitrary panic payload.
func (c *Consumer) logPanic(ctx context.Context, message string, recovered any) {
	defer func() { _ = recover() }()
	attrs := []any{"panic.type", fmt.Sprintf("%T", recovered), "panic.value", observability.SafePanicValue(recovered), "stack", string(debug.Stack())}
	if span := trace.SpanContextFromContext(ctx); span.IsValid() {
		attrs = append(attrs, "trace_id", span.TraceID().String(), "span_id", span.SpanID().String())
	}
	c.logger.ErrorContext(ctx, message, attrs...)
}

func recordContext(ctx context.Context, record kafka.Record) context.Context {
	carrier := propagation.MapCarrier{}
	for _, header := range record.Headers {
		carrier.Set(header.Key, string(header.Value))
	}
	return otel.GetTextMapPropagator().Extract(ctx, carrier)
}

// Process handles one record; it commits only after success, duplicate, or a
// successful DLQ write. A failed DLQ write never advances the source offset.
func (c *Consumer) Process(ctx context.Context, record kafka.Record) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	ctx, span := otel.Tracer("tripgo/kafka").Start(recordContext(ctx, record), "consume", trace.WithSpanKind(trace.SpanKindConsumer))
	defer span.End()
	command, reason, message := parseCommand(record)
	result := "ok"
	var createdTripID uuid.UUID
	if reason == "" {
		outcome, err := c.handler.Execute(ctx, command)
		if ctxErr := ctx.Err(); ctxErr != nil {
			return ctxErr // canceled work must not be sent to DLQ or committed
		}
		if err != nil {
			reason, message = "handler_error", "command execution failed"
			// Use a fixed error in telemetry: database/domain errors can embed PII.
			span.RecordError(errors.New(message))
		}
		if outcome.Duplicate && err == nil {
			result = "duplicate"
		} else if err == nil {
			createdTripID = outcome.Trip.ID
		}
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if reason != "" {
		publishCtx, cancel := context.WithTimeout(ctx, c.requestTimeout)
		err := c.publishDLQ(publishCtx, record, reason, message)
		cancel()
		if err != nil {
			span.RecordError(err)
			return fmt.Errorf("publish command DLQ: %w", err)
		}
		result = "dlq"
		c.logger.ErrorContext(ctx, "command sent to DLQ", "dlq.reason", reason, "topic", record.Topic, "partition", record.Partition, "offset", record.Offset)
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	commitCtx, cancel := context.WithTimeout(ctx, c.requestTimeout)
	err := c.source.Commit(commitCtx, record)
	cancel()
	if err != nil {
		span.RecordError(err)
		return fmt.Errorf("commit command offset: %w", err)
	}
	c.metrics.Consume(ctx, result)
	if result == "ok" {
		attrs := []any{"trip_id", createdTripID.String()}
		if sc := span.SpanContext(); sc.IsValid() {
			attrs = append(attrs, "trace_id", sc.TraceID().String(), "span_id", sc.SpanID().String())
		}
		c.logger.InfoContext(ctx, "trip created", attrs...)
	}
	return nil
}

func (c *Consumer) publishDLQ(ctx context.Context, original kafka.Record, reason, message string) error {
	if c.dlq == nil {
		return errors.New("DLQ publisher unavailable")
	}
	headers := append([]kafka.Header(nil), original.Headers...)
	headers = append(headers,
		kafka.Header{Key: "dlq.reason", Value: []byte(reason)},
		kafka.Header{Key: "dlq.error", Value: []byte(message)},
		kafka.Header{Key: "dlq.original_topic", Value: []byte(original.Topic)},
		kafka.Header{Key: "dlq.original_partition", Value: []byte(strconv.FormatInt(int64(original.Partition), 10))},
		kafka.Header{Key: "dlq.original_offset", Value: []byte(strconv.FormatInt(original.Offset, 10))},
		kafka.Header{Key: "dlq.occurred_at", Value: []byte(c.now().UTC().Format(time.RFC3339Nano))},
	)
	return c.dlq.PublishRecord(ctx, kafka.Record{Topic: c.dlqTopic, Key: original.Key, Value: original.Value, Headers: headers})
}

// Pointers preserve the difference between a required JSON number set to zero
// and an absent or null field, just as the HTTP create request does.
type coordinatesJSON struct {
	Latitude  *float64 `json:"latitude"`
	Longitude *float64 `json:"longitude"`
}

type commandJSON struct {
	CommandID  string           `json:"command_id"`
	UserID     string           `json:"user_id"`
	DriverID   string           `json:"driver_id"`
	StartPoint *coordinatesJSON `json:"start_point"`
	EndPoint   *coordinatesJSON `json:"end_point"`
	Price      *int64           `json:"price"`
	IssuedAt   string           `json:"issued_at"`
}

func parseCommand(record kafka.Record) (createcommand.Command, string, string) {
	var input commandJSON
	decoder := json.NewDecoder(bytes.NewReader(record.Value))
	if err := decoder.Decode(&input); err != nil {
		return createcommand.Command{}, malformedJSONReason, "invalid JSON command"
	}
	var extra any
	if err := decoder.Decode(&extra); err != io.EOF {
		return createcommand.Command{}, malformedJSONReason, "invalid JSON command"
	}
	id, err := requiredID(input.CommandID)
	if err != nil {
		return createcommand.Command{}, invalidCommandReason, "invalid command_id"
	}
	userID, err := requiredID(input.UserID)
	if err != nil {
		return createcommand.Command{}, invalidCommandReason, "invalid user_id"
	}
	driverID, err := requiredID(input.DriverID)
	if err != nil {
		return createcommand.Command{}, invalidCommandReason, "invalid driver_id"
	}
	if !strings.EqualFold(string(record.Key), driverID.String()) {
		return createcommand.Command{}, invalidCommandReason, "key must match driver_id"
	}
	if input.StartPoint == nil || input.EndPoint == nil ||
		input.StartPoint.Latitude == nil || input.StartPoint.Longitude == nil ||
		input.EndPoint.Latitude == nil || input.EndPoint.Longitude == nil {
		return createcommand.Command{}, invalidCommandReason, "missing coordinates"
	}
	if input.Price == nil {
		return createcommand.Command{}, invalidCommandReason, "missing price"
	}
	startPoint := domain.Coordinates{Latitude: *input.StartPoint.Latitude, Longitude: *input.StartPoint.Longitude}
	endPoint := domain.Coordinates{Latitude: *input.EndPoint.Latitude, Longitude: *input.EndPoint.Longitude}
	if err := (domain.CreateTrip{UserID: userID, DriverID: driverID, StartPoint: startPoint, EndPoint: endPoint, Price: *input.Price}).Validate(); err != nil {
		return createcommand.Command{}, invalidCommandReason, "invalid trip fields"
	}
	issuedAt, err := time.Parse(time.RFC3339Nano, input.IssuedAt)
	if err != nil || issuedAt.IsZero() {
		return createcommand.Command{}, invalidCommandReason, "invalid issued_at"
	}
	_, offset := issuedAt.Zone()
	if offset != 0 {
		return createcommand.Command{}, invalidCommandReason, "invalid issued_at"
	}
	return createcommand.Command{
		ID: id, UserID: userID, DriverID: driverID, StartPoint: startPoint,
		EndPoint: endPoint, Price: *input.Price, IssuedAt: issuedAt.UTC(),
	}, "", ""
}

func requiredID(raw string) (uuid.UUID, error) {
	id, err := uuid.Parse(raw)
	if err != nil || id == uuid.Nil || !strings.EqualFold(id.String(), raw) {
		return uuid.Nil, errors.New("invalid UUID")
	}
	return id, nil
}
