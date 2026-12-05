package observability

import (
	"context"
	"fmt"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
)

// MessagingMetrics uses only fixed, low-cardinality topic/event/result labels.
type MessagingMetrics struct {
	publishDuration metric.Float64Histogram
	published       metric.Int64Counter
	consumed        metric.Int64Counter
	lag             metric.Int64Gauge
}

func NewMessagingMetrics() (*MessagingMetrics, error) {
	meter := otel.Meter(meterName)
	duration, err := meter.Float64Histogram("messaging.publish.duration", metric.WithUnit("s"))
	if err != nil {
		return nil, fmt.Errorf("create publish duration: %w", err)
	}
	published, err := meter.Int64Counter("tripgo.events.published")
	if err != nil {
		return nil, fmt.Errorf("create published counter: %w", err)
	}
	consumed, err := meter.Int64Counter("tripgo.commands.consumed")
	if err != nil {
		return nil, fmt.Errorf("create consumed counter: %w", err)
	}
	lag, err := meter.Int64Gauge("tripgo.consumer.lag")
	if err != nil {
		return nil, fmt.Errorf("create consumer lag gauge: %w", err)
	}
	return &MessagingMetrics{duration, published, consumed, lag}, nil
}

func (m *MessagingMetrics) Publish(ctx context.Context, topic, result string, elapsed time.Duration) {
	if m == nil {
		return
	}
	m.publishDuration.Record(ctx, elapsed.Seconds(), metric.WithAttributes(attribute.String("messaging.destination.name", topic)))
	m.published.Add(ctx, 1, metric.WithAttributes(attribute.String("event_type", "trip.completed"), attribute.String("result", result)))
}

func (m *MessagingMetrics) Consume(ctx context.Context, result string) {
	if m == nil {
		return
	}
	m.consumed.Add(ctx, 1, metric.WithAttributes(attribute.String("result", result)))
}

func (m *MessagingMetrics) ConsumerLag(ctx context.Context, lag int64) {
	if m == nil {
		return
	}
	if lag < 0 {
		lag = 0
	}
	m.lag.Record(ctx, lag)
}
