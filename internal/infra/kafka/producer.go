package kafka

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/google/uuid"
	"github.com/twmb/franz-go/pkg/kgo"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"

	"github.com/UnusualNick/template/internal/domain"
	"github.com/UnusualNick/template/internal/observability"
)

const (
	EventsTopic   = "trip.events.v1"
	CommandsTopic = "trip.commands.v1"
	DLQTopic      = "trip.commands.v1.dlq"
	ConsumerGroup = "trip-service"
)

// Record is the broker-independent message envelope. Payload and key are bytes
// so a DLQ can preserve an invalid input exactly, without JSON round-tripping.
type Record struct {
	Topic         string
	Partition     int32
	Offset        int64
	HighWatermark int64
	Key           []byte
	Value         []byte
	Headers       []Header
}

type Header struct {
	Key   string
	Value []byte
}

//go:generate go run go.uber.org/mock/mockgen -source=producer.go -destination=mocks_test.go -package=kafka

type Publisher interface {
	PublishRecord(context.Context, Record) error
}

type Producer struct {
	publisher Publisher
	client    *kgo.Client
	topic     string
	metrics   *observability.MessagingMetrics
	now       func() time.Time
	newID     func() uuid.UUID
}

// NewProducer owns the supplied client: Close closes it after all callers stop.
func NewProducer(client *kgo.Client, topic string, logger *slog.Logger, metrics *observability.MessagingMetrics) *Producer {
	return NewProducerWithPublisher(&Writer{Client: client}, topic, logger, metrics).withClient(client)
}

// NewProducerWithPublisher is useful for deterministic tests and custom transports.
func NewProducerWithPublisher(publisher Publisher, topic string, _ *slog.Logger, metrics *observability.MessagingMetrics) *Producer {
	if topic == "" {
		topic = EventsTopic
	}
	return &Producer{publisher: publisher, topic: topic, metrics: metrics, now: time.Now, newID: uuid.New}
}
func (p *Producer) withClient(client *kgo.Client) *Producer { p.client = client; return p }
func (p *Producer) Close() {
	if p != nil && p.client != nil {
		p.client.Close()
	}
}

// TripCompletedEvent is the public JSON contract of trip.events.v1.
type TripCompletedEvent struct {
	EventID    uuid.UUID `json:"event_id"`
	EventType  string    `json:"event_type"`
	TripID     uuid.UUID `json:"trip_id"`
	UserID     uuid.UUID `json:"user_id"`
	DriverID   uuid.UUID `json:"driver_id"`
	Price      int64     `json:"price"`
	StartedAt  time.Time `json:"started_at"`
	FinishedAt time.Time `json:"finished_at"`
	OccurredAt time.Time `json:"occurred_at"`
}

// Publish synchronously waits for a broker acknowledgement. A failed publish is
// returned to the caller, which must log it without undoing a committed finish.
func (p *Producer) Publish(ctx context.Context, trip domain.Trip) (err error) {
	start := time.Now()
	ctx, span := otel.Tracer("tripgo/kafka").Start(ctx, "publish", trace.WithSpanKind(trace.SpanKindProducer), trace.WithAttributes(attribute.String("messaging.destination.name", p.topic)))
	defer span.End()
	defer func() {
		result := "ok"
		if err != nil {
			result = "error"
			span.RecordError(err)
		}
		p.metrics.Publish(ctx, p.topic, result, time.Since(start))
	}()
	if trip.Status != domain.TripStatusCompleted || trip.ID == uuid.Nil || trip.UserID == uuid.Nil || trip.DriverID == uuid.Nil || trip.FinishedAt == nil || trip.StartedAt.IsZero() || trip.FinishedAt.IsZero() {
		return errors.New("completed trip missing required event fields")
	}
	if p.publisher == nil {
		return errors.New("event publisher unavailable")
	}
	event := TripCompletedEvent{
		EventID: p.newID(), EventType: "trip.completed", TripID: trip.ID, UserID: trip.UserID,
		DriverID: trip.DriverID, Price: trip.Price, StartedAt: trip.StartedAt.UTC(),
		FinishedAt: trip.FinishedAt.UTC(), OccurredAt: p.now().UTC(),
	}
	body, err := json.Marshal(event)
	if err != nil {
		return fmt.Errorf("marshal trip completed event: %w", err)
	}
	record := Record{Topic: p.topic, Key: []byte(trip.ID.String()), Value: body, Headers: []Header{
		{Key: "event_type", Value: []byte(event.EventType)},
		{Key: "event_id", Value: []byte(event.EventID.String())},
		{Key: "content-type", Value: []byte("application/json")},
	}}
	carrier := propagation.MapCarrier{}
	otel.GetTextMapPropagator().Inject(ctx, carrier)
	for key, value := range carrier {
		record.Headers = append(record.Headers, Header{Key: key, Value: []byte(value)})
	}
	if err := p.publisher.PublishRecord(ctx, record); err != nil {
		return fmt.Errorf("publish trip completed event: %w", err)
	}
	return nil
}

// Writer makes a synchronous, acknowledged franz-go producer usable by the DLQ.
type Writer struct{ Client *kgo.Client }

func (w *Writer) PublishRecord(ctx context.Context, record Record) error {
	if w == nil || w.Client == nil {
		return errors.New("kafka writer unavailable")
	}
	headers := make([]kgo.RecordHeader, 0, len(record.Headers))
	for _, header := range record.Headers {
		headers = append(headers, kgo.RecordHeader{Key: header.Key, Value: header.Value})
	}
	return w.Client.ProduceSync(ctx, &kgo.Record{Topic: record.Topic, Key: record.Key, Value: record.Value, Headers: headers}).FirstErr()
}
