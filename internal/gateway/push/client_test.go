package push

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/metric"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"
	"go.uber.org/mock/gomock"
	"google.golang.org/grpc"
	grpcCodes "google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"

	pushv1 "github.com/UnusualNick/template/internal/generated/push/v1"
)

func testHistogram(t *testing.T) metric.Float64Histogram {
	t.Helper()
	h, err := otel.Meter(tracerName).Float64Histogram("rpc.client.duration", metric.WithUnit("s"))
	if err != nil {
		t.Fatal(err)
	}
	return h
}

func TestRequestPositionMockPayloadDeadlineAndNoRetry(t *testing.T) {
	tripID, driverID := uuid.New(), uuid.New()
	mock := NewMockPushServiceClient(gomock.NewController(t))
	var ids []string
	mock.EXPECT().SendPush(gomock.Any(), gomock.Any()).DoAndReturn(func(ctx context.Context, req *pushv1.SendPushRequest, _ ...grpc.CallOption) (*pushv1.SendPushResponse, error) {
		deadline, hasDeadline := ctx.Deadline()
		remaining := time.Until(deadline)
		if !hasDeadline || remaining <= 0 || remaining > time.Second {
			t.Errorf("expected per-RPC one-second deadline, got %v, present %v", deadline, hasDeadline)
		}
		if _, err := uuid.Parse(req.GetRequestId()); err != nil {
			t.Errorf("request_id must be a UUID: %q", req.GetRequestId())
		}
		if req.GetRecipientId() != driverID.String() || req.GetKind() != pushv1.PushKind_PUSH_KIND_REQUEST_POSITION || req.GetData()["trip_id"] != tripID.String() || len(req.GetData()) != 1 {
			t.Errorf("incorrect Push proto request: %+v", req)
		}
		ids = append(ids, req.GetRequestId())
		return &pushv1.SendPushResponse{MessageId: "accepted"}, nil
	}).Times(2)
	client := &Client{client: mock, timeout: time.Second, duration: testHistogram(t)}
	for range 2 {
		if err := client.RequestPosition(context.Background(), tripID, driverID); err != nil {
			t.Fatal(err)
		}
	}
	if len(ids) != 2 || ids[0] == ids[1] {
		t.Fatalf("expected unique request IDs across calls, got %v", ids)
	}
}

func TestRequestPositionStatusRedactionLogsMetricsAndSpans(t *testing.T) {
	reader := sdkmetric.NewManualReader()
	meterProvider := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	oldMeterProvider := otel.GetMeterProvider()
	otel.SetMeterProvider(meterProvider)
	traceExporter := tracetest.NewInMemoryExporter()
	traceProvider := sdktrace.NewTracerProvider(sdktrace.WithSyncer(traceExporter))
	oldTraceProvider := otel.GetTracerProvider()
	otel.SetTracerProvider(traceProvider)
	t.Cleanup(func() {
		otel.SetMeterProvider(oldMeterProvider)
		otel.SetTracerProvider(oldTraceProvider)
		_ = meterProvider.Shutdown(context.Background())
		_ = traceProvider.Shutdown(context.Background())
	})

	var logs bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&logs, nil))
	h := testHistogram(t)
	cases := []struct {
		code grpcCodes.Code
		name string
		want error
	}{
		{grpcCodes.Unavailable, "UNAVAILABLE", ErrUnavailable},
		{grpcCodes.DeadlineExceeded, "DEADLINE_EXCEEDED", ErrDeadlineExceeded},
		{grpcCodes.ResourceExhausted, "RESOURCE_EXHAUSTED", ErrRateLimited},
		{grpcCodes.InvalidArgument, "INVALID_ARGUMENT", ErrTransport},
	}
	for _, tc := range cases {
		mock := NewMockPushServiceClient(gomock.NewController(t))
		mock.EXPECT().SendPush(gomock.Any(), gomock.Any()).Return(nil, status.Error(tc.code, "private upstream payload /secret?id=abc"))
		client := &Client{client: mock, timeout: time.Second, logger: logger, duration: h}
		err := client.RequestPosition(context.Background(), uuid.New(), uuid.New())
		if !errors.Is(err, tc.want) || status.Code(err) != tc.code || strings.Contains(err.Error(), "private") {
			t.Errorf("code %s: unexpected error %v", tc.code, err)
		}
	}
	if strings.Contains(logs.String(), "private") || !strings.Contains(logs.String(), `"rpc.grpc.status_code":"RESOURCE_EXHAUSTED"`) || !strings.Contains(logs.String(), `"rpc.grpc.status_code":"DEADLINE_EXCEEDED"`) {
		t.Errorf("logs must classify and redact upstream error text: %s", logs.String())
	}
	spans := traceExporter.GetSpans()
	if len(spans) != len(cases) {
		t.Fatalf("expected %d client spans, got %d", len(cases), len(spans))
	}
	for _, s := range spans {
		if s.SpanKind != trace.SpanKindClient || s.Status.Code != codes.Error {
			t.Errorf("expected errored client span: %+v", s)
		}
		for _, a := range s.Attributes {
			if strings.Contains(a.Value.Emit(), "private") {
				t.Errorf("upstream error leaked to span: %+v", a)
			}
		}
		for _, event := range s.Events {
			for _, a := range event.Attributes {
				if strings.Contains(a.Value.Emit(), "private") {
					t.Errorf("upstream error leaked to span event: %+v", a)
				}
			}
		}
	}
	assertRPCDurationStatuses(t, reader, []string{"UNAVAILABLE", "DEADLINE_EXCEEDED", "RESOURCE_EXHAUSTED", "INVALID_ARGUMENT"})
}

func assertRPCDurationStatuses(t *testing.T, reader *sdkmetric.ManualReader, expected []string) {
	t.Helper()
	var data metricdata.ResourceMetrics
	if err := reader.Collect(context.Background(), &data); err != nil {
		t.Fatal(err)
	}
	observed := make(map[string]bool)
	for _, scope := range data.ScopeMetrics {
		for _, entry := range scope.Metrics {
			if entry.Name != "rpc.client.duration" || entry.Unit != "s" {
				continue
			}
			histogram, ok := entry.Data.(metricdata.Histogram[float64])
			if !ok {
				t.Fatalf("wrong duration metric type: %T", entry.Data)
			}
			for _, point := range histogram.DataPoints {
				if point.Count != 1 || point.Attributes.Len() != 2 || point.Sum < 0 {
					t.Errorf("invalid RPC duration point %+v", point)
				}
				if value, ok := point.Attributes.Value(attribute.Key("rpc.method")); !ok || value.AsString() != pushv1.PushService_SendPush_FullMethodName {
					t.Errorf("missing constant RPC method label: %+v", point.Attributes)
				}
				if value, ok := point.Attributes.Value(attribute.Key("rpc.grpc.status_code")); ok {
					observed[value.AsString()] = true
				}
			}
		}
	}
	for _, name := range expected {
		if !observed[name] {
			t.Errorf("missing histogram status code %s: %v", name, observed)
		}
	}
}

func TestRequestPositionRespectsTimeoutAndCallerCancellation(t *testing.T) {
	mock := NewMockPushServiceClient(gomock.NewController(t))
	mock.EXPECT().SendPush(gomock.Any(), gomock.Any()).DoAndReturn(func(ctx context.Context, _ *pushv1.SendPushRequest, _ ...grpc.CallOption) (*pushv1.SendPushResponse, error) {
		<-ctx.Done()
		return nil, ctx.Err()
	}).Times(2)
	client := &Client{client: mock, timeout: 15 * time.Millisecond, duration: testHistogram(t)}
	started := time.Now()
	err := client.RequestPosition(context.Background(), uuid.New(), uuid.New())
	if !errors.Is(err, ErrDeadlineExceeded) || !errors.Is(err, context.DeadlineExceeded) || time.Since(started) > time.Second {
		t.Fatalf("expected bounded deadline error, got %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	err = client.RequestPosition(ctx, uuid.New(), uuid.New())
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("expected caller cancellation, got %v", err)
	}
}

func TestRequestPositionBufconnReusesConnectionAndPropagatesTrace(t *testing.T) {
	listener := bufconn.Listen(1 << 20)
	server := grpc.NewServer()
	service := NewMockPushServiceServer(gomock.NewController(t))
	var observed struct {
		sync.Mutex
		requests []*pushv1.SendPushRequest
		parents  []string
	}
	service.EXPECT().SendPush(gomock.Any(), gomock.Any()).DoAndReturn(func(ctx context.Context, req *pushv1.SendPushRequest) (*pushv1.SendPushResponse, error) {
		incoming, _ := metadata.FromIncomingContext(ctx)
		observed.Lock()
		observed.requests = append(observed.requests, req)
		observed.parents = append(observed.parents, incoming.Get("traceparent")...)
		observed.Unlock()
		return &pushv1.SendPushResponse{MessageId: "message-id"}, nil
	}).Times(2)
	// The generated server interface requires a package-private embed method.
	// Use its test-only unsafe embed; GoMock supplies the actual RPC implementation.
	pushv1.RegisterPushServiceServer(server, &struct {
		pushv1.UnsafePushServiceServer
		*MockPushServiceServer
	}{MockPushServiceServer: service})
	serverDone := make(chan struct{})
	go func() { defer close(serverDone); _ = server.Serve(listener) }()
	t.Cleanup(func() { server.Stop(); _ = listener.Close(); <-serverDone })

	reader := sdkmetric.NewManualReader()
	meterProvider := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	previousMeter := otel.GetMeterProvider()
	otel.SetMeterProvider(meterProvider)
	traceExporter := tracetest.NewInMemoryExporter()
	traceProvider := sdktrace.NewTracerProvider(sdktrace.WithSyncer(traceExporter))
	previousTracer := otel.GetTracerProvider()
	otel.SetTracerProvider(traceProvider)
	t.Cleanup(func() {
		otel.SetMeterProvider(previousMeter)
		otel.SetTracerProvider(previousTracer)
		_ = meterProvider.Shutdown(context.Background())
		_ = traceProvider.Shutdown(context.Background())
	})

	var dials atomic.Int32
	client, err := New("passthrough:///bufnet", time.Second, grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) {
		dials.Add(1)
		return listener.DialContext(ctx)
	}))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = client.Close() }()
	spanContext := trace.NewSpanContext(trace.SpanContextConfig{
		TraceID: trace.TraceID{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16},
		SpanID:  trace.SpanID{1, 2, 3, 4, 5, 6, 7, 8}, TraceFlags: trace.FlagsSampled,
	})
	ctx := trace.ContextWithSpanContext(context.Background(), spanContext)
	tripID, driverID := uuid.New(), uuid.New()
	for range 2 {
		if err := client.RequestPosition(ctx, tripID, driverID); err != nil {
			t.Fatal(err)
		}
	}
	observed.Lock()
	requests := append([]*pushv1.SendPushRequest(nil), observed.requests...)
	parents := append([]string(nil), observed.parents...)
	observed.Unlock()
	if len(requests) != 2 || dials.Load() != 1 {
		t.Fatalf("want 2 calls on one connection: calls=%d dials=%d", len(requests), dials.Load())
	}
	for _, request := range requests {
		if request.GetRecipientId() != driverID.String() || request.GetData()["trip_id"] != tripID.String() || request.GetKind() != pushv1.PushKind_PUSH_KIND_REQUEST_POSITION {
			t.Errorf("wrong gRPC payload: %+v", request)
		}
	}
	if len(parents) != 2 {
		t.Fatalf("expected two propagated traceparents: %+v", parents)
	}
	spans := traceExporter.GetSpans()
	if len(spans) != 2 {
		t.Fatalf("expected two outgoing client spans, got %d", len(spans))
	}
	for i, parent := range parents {
		if !strings.Contains(parent, fmt.Sprintf("-%s-%s-", spanContext.TraceID(), spans[i].SpanContext.SpanID())) ||
			spans[i].Parent.SpanID() != spanContext.SpanID() || spans[i].SpanKind != trace.SpanKindClient {
			t.Errorf("traceparent %q does not carry outgoing client span %+v", parent, spans[i])
		}
	}
	var data metricdata.ResourceMetrics
	if err := reader.Collect(context.Background(), &data); err != nil {
		t.Fatal(err)
	}
	foundOK := false
	for _, scope := range data.ScopeMetrics {
		for _, entry := range scope.Metrics {
			if entry.Name == "rpc.client.duration" {
				if histogram, ok := entry.Data.(metricdata.Histogram[float64]); ok {
					for _, point := range histogram.DataPoints {
						value, ok := point.Attributes.Value(attribute.Key("rpc.grpc.status_code"))
						foundOK = foundOK || ok && value.AsString() == "OK" && point.Count == 2
					}
				}
			}
		}
	}
	if !foundOK {
		t.Errorf("two successful RPCs must produce rpc.client.duration{rpc.grpc.status_code=OK}: %+v", data)
	}
}

func TestNewValidatesInputs(t *testing.T) {
	if _, err := New("", time.Second); err == nil {
		t.Error("accepted empty gRPC address")
	}
	if _, err := New("localhost:9090", 0); err == nil {
		t.Error("accepted zero timeout")
	}
	if _, err := New("localhost:9090", -time.Second); err == nil {
		t.Error("accepted negative timeout")
	}
}
