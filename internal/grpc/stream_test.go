package grpcapi

import (
	"bytes"
	"context"
	"errors"
	"io"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"
	"go.uber.org/goleak"
	"go.uber.org/mock/gomock"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	healthv1 "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	"github.com/UnusualNick/template/internal/domain"
	tripv1 "github.com/UnusualNick/template/internal/generated/trip/v1"
	trip "github.com/UnusualNick/template/internal/grpc/trip"
	positionstream "github.com/UnusualNick/template/internal/stream/positions"
)

func streamHub(t *testing.T, size int) *positionstream.Hub {
	t.Helper()
	hub, err := positionstream.New(size)
	if err != nil {
		t.Fatal(err)
	}
	return hub
}

func streamMocks(t *testing.T) (*MockCreateTrip, *MockGetTrip, *MockFinishTrip, *MockSavePosition, *MockListPositions) {
	t.Helper()
	ctrl := gomock.NewController(t)
	return NewMockCreateTrip(ctrl), NewMockGetTrip(ctrl), NewMockFinishTrip(ctrl), NewMockSavePosition(ctrl), NewMockListPositions(ctrl)
}

func TestWatchTripPositionsBroadcastFinishAndHealth(t *testing.T) {
	t.Cleanup(func() { goleak.VerifyNone(t) })
	create, get, finish, save, list := streamMocks(t)
	id := uuid.New()
	hub := streamHub(t, 8)
	entered := make(chan struct{}, 2)
	get.EXPECT().Execute(gomock.Any(), id).Times(2).DoAndReturn(func(context.Context, uuid.UUID) (domain.Trip, error) {
		entered <- struct{}{}
		return domain.Trip{ID: id, Status: domain.TripStatusActive}, nil
	})
	conn, client := testClientWithHub(t, create, get, finish, save, list, nil, hub)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	first, err := client.WatchTripPositions(ctx, &tripv1.WatchTripPositionsRequest{TripId: id.String()})
	if err != nil {
		t.Fatal(err)
	}
	second, err := client.WatchTripPositions(ctx, &tripv1.WatchTripPositionsRequest{TripId: id.String()})
	if err != nil {
		t.Fatal(err)
	}
	// The server has subscribed before calling GetTrip for both clients.
	<-entered
	<-entered
	point := domain.TripPosition{ID: 73, TripID: id, Coordinates: domain.Coordinates{Latitude: 30, Longitude: 40}, RecordedAt: time.Now()}
	hub.Publish(id, point)
	for _, stream := range []tripv1.TripService_WatchTripPositionsClient{first, second} {
		got, recvErr := stream.Recv()
		if recvErr != nil || got.GetId() != point.ID || got.GetTripId() != id.String() || got.GetCoordinates().GetLatitude() != 30 {
			t.Fatalf("broadcast: position=%v error=%v", got, recvErr)
		}
	}
	if _, err := healthv1.NewHealthClient(conn).Check(ctx, &healthv1.HealthCheckRequest{Service: tripv1.TripService_ServiceDesc.ServiceName}); err != nil {
		t.Fatalf("health during active streams: %v", err)
	}
	hub.Finish(id)
	for _, stream := range []tripv1.TripService_WatchTripPositionsClient{first, second} {
		if _, err := stream.Recv(); !errors.Is(err, io.EOF) {
			t.Fatalf("finished stream: %v", err)
		}
	}
}

func TestWatchTripPositionsFinishDuringLookup(t *testing.T) {
	t.Cleanup(func() { goleak.VerifyNone(t) })
	create, get, finish, save, list := streamMocks(t)
	id := uuid.New()
	hub := streamHub(t, 1)
	entered, release := make(chan struct{}), make(chan struct{})
	get.EXPECT().Execute(gomock.Any(), id).DoAndReturn(func(context.Context, uuid.UUID) (domain.Trip, error) {
		close(entered)
		<-release
		return domain.Trip{ID: id, Status: domain.TripStatusActive}, nil
	})
	_, client := testClientWithHub(t, create, get, finish, save, list, nil, hub)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	stream, err := client.WatchTripPositions(ctx, &tripv1.WatchTripPositionsRequest{TripId: id.String()})
	if err != nil {
		t.Fatal(err)
	}
	<-entered
	hub.Publish(id, domain.TripPosition{ID: 1, TripID: id})
	hub.Finish(id)
	close(release)
	if point, err := stream.Recv(); err != nil || point.GetId() != 1 {
		t.Fatalf("queued point before finish: point=%v error=%v", point, err)
	}
	if _, err := stream.Recv(); !errors.Is(err, io.EOF) {
		t.Fatalf("finish during lookup: %v", err)
	}
}

func TestWatchTripPositionsSlowSubscriber(t *testing.T) {
	t.Cleanup(func() { goleak.VerifyNone(t) })
	create, get, finish, save, list := streamMocks(t)
	id := uuid.New()
	hub := streamHub(t, 1)
	entered, release := make(chan struct{}), make(chan struct{})
	get.EXPECT().Execute(gomock.Any(), id).DoAndReturn(func(context.Context, uuid.UUID) (domain.Trip, error) {
		close(entered)
		<-release
		return domain.Trip{ID: id, Status: domain.TripStatusActive}, nil
	})
	_, client := testClientWithHub(t, create, get, finish, save, list, nil, hub)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	stream, err := client.WatchTripPositions(ctx, &tripv1.WatchTripPositionsRequest{TripId: id.String()})
	if err != nil {
		t.Fatal(err)
	}
	<-entered
	hub.Publish(id, domain.TripPosition{ID: 1, TripID: id})
	hub.Publish(id, domain.TripPosition{ID: 2, TripID: id})
	close(release)
	if _, err := stream.Recv(); status.Code(err) != codes.ResourceExhausted {
		t.Fatalf("slow subscriber: %v", err)
	}
}

func TestWatchTripPositionsCancelAndShutdown(t *testing.T) {
	t.Cleanup(func() { goleak.VerifyNone(t) })
	create, get, finish, save, list := streamMocks(t)
	id := uuid.New()
	hub := streamHub(t, 2)
	entered := make(chan struct{}, 2)
	get.EXPECT().Execute(gomock.Any(), id).Times(2).DoAndReturn(func(context.Context, uuid.UUID) (domain.Trip, error) {
		entered <- struct{}{}
		return domain.Trip{ID: id, Status: domain.TripStatusActive}, nil
	})
	_, client := testClientWithHub(t, create, get, finish, save, list, nil, hub)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	first, err := client.WatchTripPositions(ctx, &tripv1.WatchTripPositionsRequest{TripId: id.String()})
	if err != nil {
		t.Fatal(err)
	}
	<-entered
	cancel()
	if _, err := first.Recv(); status.Code(err) != codes.Canceled {
		t.Fatalf("client cancel: %v", err)
	}
	ctx2, cancel2 := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel2()
	second, err := client.WatchTripPositions(ctx2, &tripv1.WatchTripPositionsRequest{TripId: id.String()})
	if err != nil {
		t.Fatal(err)
	}
	<-entered
	hub.Close()
	if _, err := second.Recv(); !errors.Is(err, io.EOF) {
		t.Fatalf("shutdown: %v", err)
	}
}

func TestWatchTripPositionsValidation(t *testing.T) {
	for _, tc := range []struct {
		name   string
		trip   domain.Trip
		getErr error
		want   codes.Code
	}{
		{name: "completed", trip: domain.Trip{Status: domain.TripStatusCompleted}, want: codes.FailedPrecondition},
		{name: "not found", getErr: domain.ErrTripNotFound, want: codes.NotFound},
	} {
		t.Run(tc.name, func(t *testing.T) {
			create, get, finish, save, list := streamMocks(t)
			id := uuid.New()
			get.EXPECT().Execute(gomock.Any(), id).Return(tc.trip, tc.getErr)
			_, client := testClientWithHub(t, create, get, finish, save, list, nil, streamHub(t, 1))
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			stream, err := client.WatchTripPositions(ctx, &tripv1.WatchTripPositionsRequest{TripId: id.String()})
			if err != nil {
				t.Fatal(err)
			}
			if _, err := stream.Recv(); status.Code(err) != tc.want {
				t.Fatalf("status: %v", err)
			}
		})
	}
	create, get, finish, save, list := streamMocks(t)
	_, client := testClientWithHub(t, create, get, finish, save, list, nil, streamHub(t, 1))
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	for _, id := range []string{"", "not-a-uuid", uuid.Nil.String()} {
		stream, err := client.WatchTripPositions(ctx, &tripv1.WatchTripPositionsRequest{TripId: id})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := stream.Recv(); status.Code(err) != codes.InvalidArgument {
			t.Fatalf("invalid ID %q: %v", id, err)
		}
	}
}

func TestWatchTripPositionsExtractsTraceparent(t *testing.T) {
	previous := otel.GetTextMapPropagator()
	otel.SetTextMapPropagator(propagation.TraceContext{})
	defer otel.SetTextMapPropagator(previous)
	create, get, finish, save, list := streamMocks(t)
	id := uuid.New()
	hub := streamHub(t, 1)
	const traceID = "c1c2c3c4c5c6c7c8c9cacbcccdcecfd0"
	observed := make(chan trace.SpanContext, 1)
	get.EXPECT().Execute(gomock.Any(), id).DoAndReturn(func(ctx context.Context, _ uuid.UUID) (domain.Trip, error) {
		observed <- trace.SpanContextFromContext(ctx)
		return domain.Trip{ID: id, Status: domain.TripStatusActive}, nil
	})
	_, client := testClientWithHub(t, create, get, finish, save, list, nil, hub)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	ctx = metadata.AppendToOutgoingContext(ctx, "traceparent", "00-"+traceID+"-a1a2a3a4a5a6a7a8-01")
	stream, err := client.WatchTripPositions(ctx, &tripv1.WatchTripPositionsRequest{TripId: id.String()})
	if err != nil {
		t.Fatal(err)
	}
	select {
	case sc := <-observed:
		if !sc.IsValid() || sc.TraceID().String() != traceID {
			t.Fatalf("stream lost incoming traceparent: %v", sc)
		}
	case <-ctx.Done():
		t.Fatal("stream lookup never received traced context")
	}
	hub.Finish(id)
	if _, err := stream.Recv(); !errors.Is(err, io.EOF) {
		t.Fatalf("finished stream: %v", err)
	}
}

func TestWatchTripPositionsStreamRecoveryLogsOnce(t *testing.T) {
	create, get, finish, save, list := streamMocks(t)
	id := uuid.New()
	get.EXPECT().Execute(gomock.Any(), id).DoAndReturn(func(context.Context, uuid.UUID) (domain.Trip, error) {
		panic("private stream token")
	})
	var logs bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&logs, nil))
	_, client := testClientWithHub(t, create, get, finish, save, list, logger, streamHub(t, 1))
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	stream, err := client.WatchTripPositions(ctx, &tripv1.WatchTripPositionsRequest{TripId: id.String()})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := stream.Recv(); status.Code(err) != codes.Internal || status.Convert(err).Message() != grpcInternalErrorText {
		t.Fatalf("stream recovery: %v", err)
	}
	if text := logs.String(); strings.Contains(text, "private stream token") || strings.Count(text, `"level":"ERROR"`) != 1 || strings.Count(text, `"error.type":"panic"`) != 1 || !strings.Contains(text, `"panic.value":"[redacted]"`) {
		t.Fatalf("unsafe or duplicate panic logs: %s", text)
	}
}

// mockWatchStream uses the generated gRPC stream mock to model one in-flight
// transport Send. A nil release keeps Send blocked until the context is canceled.
func mockWatchStream(t *testing.T, ctx context.Context, enteredSend, sendExited chan struct{}, releaseSend <-chan struct{}, panicOnRelease bool) *MockTripService_WatchTripPositionsServer {
	t.Helper()
	stream := NewMockTripService_WatchTripPositionsServer(gomock.NewController(t))
	stream.EXPECT().Context().Return(ctx).AnyTimes()
	stream.EXPECT().Send(gomock.Any()).DoAndReturn(func(*tripv1.Position) error {
		close(enteredSend)
		defer close(sendExited)
		select {
		case <-releaseSend:
			if panicOnRelease {
				panic("private sender token")
			}
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	})
	return stream
}

func TestWatchTripPositionsBlockedSendPanicReturnsInternalOnce(t *testing.T) {
	t.Cleanup(func() { goleak.VerifyNone(t) })
	_, get, _, _, _ := streamMocks(t)
	hub := streamHub(t, 1)
	defer hub.Close()
	id := uuid.New()
	enteredLookup := make(chan struct{})
	get.EXPECT().Execute(gomock.Any(), id).DoAndReturn(func(context.Context, uuid.UUID) (domain.Trip, error) {
		close(enteredLookup)
		return domain.Trip{ID: id, Status: domain.TripStatusActive}, nil
	})
	var logs bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&logs, nil))
	service := trip.New(nil, get, nil, nil, nil, hub, logger)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	const traceID = "c1c2c3c4c5c6c7c8c9cacbcccdcecfd0"
	ctx = trace.ContextWithSpanContext(ctx, trace.NewSpanContext(trace.SpanContextConfig{
		TraceID:    trace.TraceID{0xc1, 0xc2, 0xc3, 0xc4, 0xc5, 0xc6, 0xc7, 0xc8, 0xc9, 0xca, 0xcb, 0xcc, 0xcd, 0xce, 0xcf, 0xd0},
		SpanID:     trace.SpanID{0xa1, 0xa2, 0xa3, 0xa4, 0xa5, 0xa6, 0xa7, 0xa8},
		TraceFlags: trace.FlagsSampled,
	}))
	enteredSend, releaseSend, sendExited := make(chan struct{}), make(chan struct{}), make(chan struct{})
	stream := mockWatchStream(t, ctx, enteredSend, sendExited, releaseSend, true)
	result := make(chan error, 1)
	go func() {
		result <- loggingStream(logger)(nil, stream, &grpc.StreamServerInfo{FullMethod: tripv1.TripService_WatchTripPositions_FullMethodName}, func(_ any, _ grpc.ServerStream) error {
			return service.WatchTripPositions(&tripv1.WatchTripPositionsRequest{TripId: id.String()}, stream)
		})
	}()
	select {
	case <-enteredLookup:
	case <-time.After(5 * time.Second):
		t.Fatal("lookup did not start")
	}
	hub.Publish(id, domain.TripPosition{ID: 1, TripID: id})
	select {
	case <-enteredSend:
	case <-time.After(5 * time.Second):
		t.Fatal("Send did not block")
	}
	close(releaseSend)
	select {
	case err := <-result:
		if status.Code(err) != codes.Internal || status.Convert(err).Message() != grpcInternalErrorText {
			t.Fatalf("sender panic did not return safe Internal: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("sender panic did not reach relay")
	}
	select {
	case <-sendExited:
	case <-time.After(5 * time.Second):
		t.Fatal("sender goroutine leaked")
	}
	text := logs.String()
	if strings.Contains(text, "private sender token") || strings.Count(text, `"level":"ERROR"`) != 1 || strings.Count(text, `"error.type":"panic"`) != 1 || !strings.Contains(text, `"panic.value":"[redacted]"`) || !strings.Contains(text, `"trace_id":"`+traceID+`"`) || !strings.Contains(text, `"stack":`) {
		t.Fatalf("unsafe, duplicate or untraced sender panic log: %s", text)
	}
}

func TestWatchTripPositionsSenderPanicAfterSlowReturnDoesNotLeak(t *testing.T) {
	t.Cleanup(func() { goleak.VerifyNone(t) })
	_, get, _, _, _ := streamMocks(t)
	hub := streamHub(t, 1)
	defer hub.Close()
	id := uuid.New()
	lookup := make(chan struct{})
	get.EXPECT().Execute(gomock.Any(), id).DoAndReturn(func(context.Context, uuid.UUID) (domain.Trip, error) {
		close(lookup)
		return domain.Trip{ID: id, Status: domain.TripStatusActive}, nil
	})
	service := trip.New(nil, get, nil, nil, nil, hub, slog.New(slog.NewTextHandler(io.Discard, nil)))
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	enteredSend, releaseSend, sendExited := make(chan struct{}), make(chan struct{}), make(chan struct{})
	stream := mockWatchStream(t, ctx, enteredSend, sendExited, releaseSend, true)
	result := make(chan error, 1)
	go func() {
		result <- service.WatchTripPositions(&tripv1.WatchTripPositionsRequest{TripId: id.String()}, stream)
	}()
	select {
	case <-lookup:
	case <-time.After(5 * time.Second):
		t.Fatal("lookup did not start")
	}
	hub.Publish(id, domain.TripPosition{ID: 1, TripID: id})
	select {
	case <-enteredSend:
	case <-time.After(5 * time.Second):
		t.Fatal("Send did not block")
	}
	hub.Publish(id, domain.TripPosition{ID: 2, TripID: id})
	hub.Publish(id, domain.TripPosition{ID: 3, TripID: id})
	select {
	case err := <-result:
		if status.Code(err) != codes.ResourceExhausted {
			t.Fatalf("slow client should retain bounded status: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("slow subscriber remained blocked")
	}
	close(releaseSend) // Send panics after the RPC has already returned.
	select {
	case <-sendExited:
	case <-time.After(5 * time.Second):
		t.Fatal("sender goroutine leaked without transport cancellation")
	}
}

func TestSlowSubscriberClosesWhileTransportSendIsBlocked(t *testing.T) {
	t.Cleanup(func() { goleak.VerifyNone(t) })
	_, get, _, _, _ := streamMocks(t)
	hub := streamHub(t, 1)
	defer hub.Close()
	id := uuid.New()
	lookup := make(chan struct{})
	get.EXPECT().Execute(gomock.Any(), id).DoAndReturn(func(_ context.Context, _ uuid.UUID) (domain.Trip, error) {
		close(lookup)
		return domain.Trip{ID: id, Status: domain.TripStatusActive}, nil
	})
	service := trip.New(nil, get, nil, nil, nil, hub)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	enteredSend, sendExited := make(chan struct{}), make(chan struct{})
	stream := mockWatchStream(t, ctx, enteredSend, sendExited, nil, false)
	result := make(chan error, 1)
	go func() {
		result <- service.WatchTripPositions(&tripv1.WatchTripPositionsRequest{TripId: id.String()}, stream)
	}()
	select {
	case <-lookup:
	case <-time.After(5 * time.Second):
		t.Fatal("lookup did not start")
	}
	hub.Publish(id, domain.TripPosition{ID: 1, TripID: id})
	select {
	case <-enteredSend:
	case <-time.After(5 * time.Second):
		t.Fatal("Send did not block")
	}
	hub.Publish(id, domain.TripPosition{ID: 2, TripID: id}) // fills the per-subscriber queue
	hub.Publish(id, domain.TripPosition{ID: 3, TripID: id}) // closes the slow subscriber
	select {
	case err := <-result:
		if status.Code(err) != codes.ResourceExhausted {
			t.Fatalf("blocked sender should not block overflow status: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("RPC remained blocked behind Send")
	}
	cancel() // Equivalent to server transport context cancellation on RPC return.
	select {
	case <-sendExited:
	case <-time.After(5 * time.Second):
		t.Fatal("sender goroutine leaked after transport cancellation")
	}
}

func TestFinishBoundsBlockedTransportDrain(t *testing.T) {
	t.Cleanup(func() { goleak.VerifyNone(t) })
	_, get, _, _, _ := streamMocks(t)
	hub := streamHub(t, 1)
	defer hub.Close()
	id := uuid.New()
	lookup := make(chan struct{})
	get.EXPECT().Execute(gomock.Any(), id).DoAndReturn(func(_ context.Context, _ uuid.UUID) (domain.Trip, error) {
		close(lookup)
		return domain.Trip{ID: id, Status: domain.TripStatusActive}, nil
	})
	service := trip.New(nil, get, nil, nil, nil, hub)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	enteredSend, sendExited := make(chan struct{}), make(chan struct{})
	stream := mockWatchStream(t, ctx, enteredSend, sendExited, nil, false)
	result := make(chan error, 1)
	go func() {
		result <- service.WatchTripPositions(&tripv1.WatchTripPositionsRequest{TripId: id.String()}, stream)
	}()
	select {
	case <-lookup:
	case <-time.After(5 * time.Second):
		t.Fatal("lookup did not start")
	}
	hub.Publish(id, domain.TripPosition{ID: 1, TripID: id})
	select {
	case <-enteredSend:
	case <-time.After(5 * time.Second):
		t.Fatal("Send did not block")
	}
	hub.Publish(id, domain.TripPosition{ID: 2, TripID: id})
	hub.Finish(id)
	select {
	case err := <-result:
		if status.Code(err) != codes.DeadlineExceeded || status.Convert(err).Message() != "position stream drain timed out" {
			t.Fatalf("blocked Finish should report truncated stream: %v", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("Finish waited indefinitely behind blocked Send")
	}
	cancel()
	select {
	case <-sendExited:
	case <-time.After(5 * time.Second):
		t.Fatal("sender goroutine leaked after bounded Finish")
	}
}

func TestFinishDrainTimeoutRejectsLateSend(t *testing.T) {
	t.Cleanup(func() { goleak.VerifyNone(t) })
	_, get, _, _, _ := streamMocks(t)
	hub := streamHub(t, 2)
	defer hub.Close()
	id := uuid.New()
	lookup := make(chan struct{})
	get.EXPECT().Execute(gomock.Any(), id).DoAndReturn(func(_ context.Context, _ uuid.UUID) (domain.Trip, error) {
		close(lookup)
		return domain.Trip{ID: id, Status: domain.TripStatusActive}, nil
	})
	service := trip.New(nil, get, nil, nil, nil, hub)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	release := make(chan struct{})
	enteredSend, sendExited := make(chan struct{}), make(chan struct{})
	stream := mockWatchStream(t, ctx, enteredSend, sendExited, release, false)
	result := make(chan error, 1)
	go func() {
		result <- service.WatchTripPositions(&tripv1.WatchTripPositionsRequest{TripId: id.String()}, stream)
	}()
	select {
	case <-lookup:
	case <-time.After(5 * time.Second):
		t.Fatal("lookup did not start")
	}
	hub.Publish(id, domain.TripPosition{ID: 1, TripID: id})
	select {
	case <-enteredSend:
	case <-time.After(5 * time.Second):
		t.Fatal("Send did not start")
	}
	hub.Finish(id)
	late := time.NewTimer(1500 * time.Millisecond)
	defer late.Stop()
	select {
	case err := <-result:
		if status.Code(err) != codes.DeadlineExceeded {
			t.Fatalf("late-but-responsive client received false success: %v", err)
		}
	case <-late.C:
		t.Fatal("stream did not fail before delayed Send completed")
	}
	<-late.C
	close(release) // Network becomes writable only after drain deadline.
	cancel()
	select {
	case <-sendExited:
	case <-time.After(5 * time.Second):
		t.Fatal("late sender did not exit")
	}
}

func TestNewServerRequiresHub(t *testing.T) {
	defer func() {
		if recovered := recover(); recovered == nil {
			t.Fatal("nil hub must be rejected during server construction")
		}
	}()
	NewServer(nil, nil, nil, nil, nil, nil, nil)
}
