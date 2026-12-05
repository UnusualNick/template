package tripcommands

import (
	"context"
	"testing"
	"time"

	"go.opentelemetry.io/otel"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	"go.uber.org/mock/gomock"

	"github.com/UnusualNick/template/internal/infra/kafka"
	"github.com/UnusualNick/template/internal/observability"
	"github.com/UnusualNick/template/internal/usecase/trip/createcommand"
)

func TestLagSurvivesEmptyPollAfterPartialBacklog(t *testing.T) {
	reader := sdkmetric.NewManualReader()
	provider := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	previous := otel.GetMeterProvider()
	otel.SetMeterProvider(provider)
	t.Cleanup(func() { otel.SetMeterProvider(previous); _ = provider.Shutdown(context.Background()) })
	metrics, err := observability.NewMessagingMetrics()
	if err != nil {
		t.Fatal(err)
	}
	source, writer, handler, c := mocks(t)
	c.metrics = metrics
	first := msg(0, validBody)
	first.HighWatermark = 5
	handler.EXPECT().Execute(gomock.Any(), gomock.Any()).Return(createcommand.Result{}, nil)
	source.EXPECT().Commit(gomock.Any(), first).Return(nil)
	if err := c.processBatch(context.Background(), []kafka.Record{first}); err != nil {
		t.Fatal(err)
	}
	emptyObserved := make(chan struct{})
	source.EXPECT().Poll(gomock.Any()).DoAndReturn(func(context.Context) ([]kafka.Record, error) { close(emptyObserved); return nil, nil })
	source.EXPECT().Poll(gomock.Any()).DoAndReturn(func(ctx context.Context) ([]kafka.Record, error) { <-ctx.Done(); return nil, ctx.Err() }).AnyTimes()
	source.EXPECT().Release().AnyTimes()
	source.EXPECT().Close()
	_ = writer
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- c.Run(ctx) }()
	select {
	case <-emptyObserved:
	case <-time.After(2 * time.Second):
		cancel()
		t.Fatal("empty poll not observed")
	}
	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("consumer did not stop")
	}
	var data metricdata.ResourceMetrics
	if err := reader.Collect(context.Background(), &data); err != nil {
		t.Fatal(err)
	}
	found := false
	for _, scope := range data.ScopeMetrics {
		for _, entry := range scope.Metrics {
			if entry.Name != "tripgo.consumer.lag" {
				continue
			}
			value, ok := entry.Data.(metricdata.Gauge[int64])
			if !ok || len(value.DataPoints) != 1 {
				t.Fatalf("unexpected lag metric: %+v", entry.Data)
			}
			if value.DataPoints[0].Value != 4 {
				t.Fatalf("lag = %d, want 4 after empty poll", value.DataPoints[0].Value)
			}
			found = true
		}
	}
	if !found {
		t.Fatal("lag metric missing")
	}
}
