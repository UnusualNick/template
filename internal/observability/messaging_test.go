package observability

import (
	"context"
	"testing"
	"time"

	"go.opentelemetry.io/otel"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
)

func TestMessagingMetricsNamesAndLabels(t *testing.T) {
	reader := sdkmetric.NewManualReader()
	provider := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	previous := otel.GetMeterProvider()
	otel.SetMeterProvider(provider)
	t.Cleanup(func() { otel.SetMeterProvider(previous); _ = provider.Shutdown(context.Background()) })
	metrics, err := NewMessagingMetrics()
	if err != nil {
		t.Fatal(err)
	}
	metrics.Publish(context.Background(), "trip.events.v1", "ok", 40*time.Millisecond)
	metrics.Publish(context.Background(), "trip.events.v1", "error", 10*time.Millisecond)
	metrics.Consume(context.Background(), "ok")
	metrics.Consume(context.Background(), "duplicate")
	metrics.Consume(context.Background(), "dlq")
	metrics.ConsumerLag(context.Background(), 9)
	var data metricdata.ResourceMetrics
	if err := reader.Collect(context.Background(), &data); err != nil {
		t.Fatal(err)
	}
	seen := map[string]bool{}
	for _, scope := range data.ScopeMetrics {
		for _, entry := range scope.Metrics {
			seen[entry.Name] = true
			switch value := entry.Data.(type) {
			case metricdata.Sum[int64]:
				for _, point := range value.DataPoints {
					maxLabels := 1
					if entry.Name == "tripgo.events.published" {
						maxLabels = 2
					}
					if point.Attributes.Len() != maxLabels {
						t.Errorf("%s has unexpected labels: %v", entry.Name, point.Attributes)
					}
				}
			case metricdata.Histogram[float64]:
				if len(value.DataPoints) != 1 || value.DataPoints[0].Attributes.Len() != 1 {
					t.Errorf("publish duration labels: %+v", value.DataPoints)
				}
			case metricdata.Gauge[int64]:
				if len(value.DataPoints) != 1 || value.DataPoints[0].Value != 9 || value.DataPoints[0].Attributes.Len() != 0 {
					t.Errorf("consumer lag: %+v", value.DataPoints)
				}
			default:
				t.Errorf("unexpected metric type for %s: %T", entry.Name, entry.Data)
			}
		}
	}
	for _, name := range []string{"messaging.publish.duration", "tripgo.events.published", "tripgo.commands.consumed", "tripgo.consumer.lag"} {
		if !seen[name] {
			t.Errorf("missing metric %s", name)
		}
	}
}
