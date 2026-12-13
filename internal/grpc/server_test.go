package grpcapi

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/propagation"
	"go.uber.org/mock/gomock"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	healthv1 "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/metadata"
	reflectionv1 "google.golang.org/grpc/reflection/grpc_reflection_v1"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/UnusualNick/template/internal/domain"
	tripv1 "github.com/UnusualNick/template/internal/generated/trip/v1"
	trip "github.com/UnusualNick/template/internal/grpc/trip"
	positionstream "github.com/UnusualNick/template/internal/stream/positions"
)

const grpcInternalErrorText = "internal error"

func testClient(t *testing.T, create trip.CreateTrip, get trip.GetTrip, finish trip.FinishTrip, save trip.SavePosition, list trip.ListPositions, logger *slog.Logger) (*grpc.ClientConn, tripv1.TripServiceClient) {
	t.Helper()
	hub, err := positionstream.New(64)
	if err != nil {
		t.Fatal(err)
	}
	return testClientWithHub(t, create, get, finish, save, list, logger, hub)
}

func testClientWithHub(t *testing.T, create trip.CreateTrip, get trip.GetTrip, finish trip.FinishTrip, save trip.SavePosition, list trip.ListPositions, logger *slog.Logger, hub *positionstream.Hub) (*grpc.ClientConn, tripv1.TripServiceClient) {
	t.Helper()
	listener := bufconn.Listen(1 << 20)
	if logger == nil {
		logger = slog.New(slog.NewTextHandler(io.Discard, nil))
	}
	server := NewServer(create, get, finish, save, list, logger, hub)
	done := make(chan struct{})
	go func() { defer close(done); _ = server.Serve(listener) }()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	conn, err := grpc.NewClient("passthrough:///bufconn", grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithContextDialer(func(context.Context, string) (net.Conn, error) { return listener.Dial() }))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = conn.Close()
		hub.Close()
		server.GracefulStop()
		_ = listener.Close()
		select {
		case <-done:
		case <-time.After(5 * time.Second):
			t.Error("server did not stop")
		}
	})
	if _, err := healthv1.NewHealthClient(conn).Check(ctx, &healthv1.HealthCheckRequest{Service: tripv1.TripService_ServiceDesc.ServiceName}); err != nil {
		t.Fatalf("health: %v", err)
	}
	return conn, tripv1.NewTripServiceClient(conn)
}

func TestGRPCMethodsSuccess(t *testing.T) {
	ctrl := gomock.NewController(t)
	create, get, finish, save, list := NewMockCreateTrip(ctrl), NewMockGetTrip(ctrl), NewMockFinishTrip(ctrl), NewMockSavePosition(ctrl), NewMockListPositions(ctrl)
	ctx := context.Background()
	id, user, driver := uuid.New(), uuid.New(), uuid.New()
	when := time.Date(2026, 12, 2, 10, 0, 0, 0, time.UTC)
	sample := domain.Trip{ID: id, UserID: user, DriverID: driver, StartPoint: domain.Coordinates{Latitude: 1, Longitude: 2}, EndPoint: domain.Coordinates{Latitude: 3, Longitude: 4}, Price: 500, Status: domain.TripStatusActive, StartedAt: when}
	position := domain.TripPosition{ID: 42, TripID: id, Coordinates: domain.Coordinates{Latitude: 1, Longitude: 2}, RecordedAt: when}
	create.EXPECT().Execute(gomock.Any(), domain.CreateTrip{UserID: user, DriverID: driver, StartPoint: sample.StartPoint, EndPoint: sample.EndPoint, Price: 500}).Return(sample, nil)
	get.EXPECT().Execute(gomock.Any(), id).Return(sample, nil)
	completed := sample
	completed.Status = domain.TripStatusCompleted
	completed.FinishedAt = &when
	finish.EXPECT().Execute(gomock.Any(), id).Return(completed, nil)
	save.EXPECT().Execute(gomock.Any(), id, domain.CreatePosition{Coordinates: position.Coordinates, RecordedAt: when}).Return(position, nil)
	list.EXPECT().ExecuteFiltered(gomock.Any(), id, gomock.Any()).DoAndReturn(func(_ context.Context, _ uuid.UUID, filter domain.PositionFilter) ([]domain.TripPosition, error) {
		if filter.From == nil || !filter.From.Equal(when) || filter.To == nil || !filter.To.Equal(when) || filter.Limit != 1 {
			t.Errorf("unexpected position filter: %+v", filter)
		}
		return []domain.TripPosition{position}, nil
	})
	_, client := testClient(t, create, get, finish, save, list, nil)
	created, err := client.CreateTrip(ctx, &tripv1.CreateTripRequest{UserId: user.String(), DriverId: driver.String(), StartPoint: &tripv1.Coordinates{Latitude: 1, Longitude: 2}, EndPoint: &tripv1.Coordinates{Latitude: 3, Longitude: 4}, Price: 500})
	if err != nil || created.GetId() != id.String() || created.GetStatus() != tripv1.TripStatus_TRIP_STATUS_ACTIVE || created.GetStartedAt() == nil {
		t.Fatalf("create = %v, %v", created, err)
	}
	got, err := client.GetTrip(ctx, &tripv1.GetTripRequest{TripId: id.String()})
	if err != nil || got.GetId() != id.String() {
		t.Fatalf("get = %v, %v", got, err)
	}
	finished, err := client.FinishTrip(ctx, &tripv1.FinishTripRequest{TripId: id.String()})
	if err != nil || finished.GetStatus() != tripv1.TripStatus_TRIP_STATUS_COMPLETED || finished.GetFinishedAt() == nil {
		t.Fatalf("finish = %v, %v", finished, err)
	}
	saved, err := client.AddPosition(ctx, &tripv1.AddPositionRequest{TripId: id.String(), Coordinates: &tripv1.Coordinates{Latitude: 1, Longitude: 2}, RecordedAt: timestamppb.New(when)})
	if err != nil || saved.GetId() != 42 {
		t.Fatalf("save = %v, %v", saved, err)
	}
	listed, err := client.ListPositions(ctx, &tripv1.ListPositionsRequest{TripId: id.String(), From: timestamppb.New(when), To: timestamppb.New(when), Limit: 1})
	if err != nil || len(listed.GetPositions()) != 1 || listed.GetPositions()[0].GetId() != 42 {
		t.Fatalf("list = %v, %v", listed, err)
	}
}

func TestEveryMethodMapsDomainErrors(t *testing.T) {
	id := uuid.New().String()
	for _, tc := range []struct {
		name    string
		failure error
		want    codes.Code
	}{
		{"invalid", &domain.FieldError{Field: "price", Reason: "invalid"}, codes.InvalidArgument},
		{"not_found", domain.ErrTripNotFound, codes.NotFound},
		{"completed", domain.ErrTripCompleted, codes.FailedPrecondition},
		{"busy", domain.ErrDriverBusy, codes.AlreadyExists},
		{"internal", errors.New("private database password"), codes.Internal},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctrl := gomock.NewController(t)
			create, get, finish, save, list := NewMockCreateTrip(ctrl), NewMockGetTrip(ctrl), NewMockFinishTrip(ctrl), NewMockSavePosition(ctrl), NewMockListPositions(ctrl)
			create.EXPECT().Execute(gomock.Any(), gomock.Any()).Return(domain.Trip{}, tc.failure)
			get.EXPECT().Execute(gomock.Any(), gomock.Any()).Return(domain.Trip{}, tc.failure)
			finish.EXPECT().Execute(gomock.Any(), gomock.Any()).Return(domain.Trip{}, tc.failure)
			save.EXPECT().Execute(gomock.Any(), gomock.Any(), gomock.Any()).Return(domain.TripPosition{}, tc.failure)
			list.EXPECT().ExecuteFiltered(gomock.Any(), gomock.Any(), domain.PositionFilter{}).Return(nil, tc.failure)
			var logbuf bytes.Buffer
			_, client := testClient(t, create, get, finish, save, list, slog.New(slog.NewJSONHandler(&logbuf, nil)))
			calls := map[string]func() error{
				"create": func() error {
					_, err := client.CreateTrip(context.Background(), &tripv1.CreateTripRequest{UserId: id, DriverId: id, StartPoint: &tripv1.Coordinates{}, EndPoint: &tripv1.Coordinates{}})
					return err
				},
				"get": func() error {
					_, err := client.GetTrip(context.Background(), &tripv1.GetTripRequest{TripId: id})
					return err
				},
				"finish": func() error {
					_, err := client.FinishTrip(context.Background(), &tripv1.FinishTripRequest{TripId: id})
					return err
				},
				"position": func() error {
					_, err := client.AddPosition(context.Background(), &tripv1.AddPositionRequest{TripId: id, Coordinates: &tripv1.Coordinates{}, RecordedAt: timestamppb.Now()})
					return err
				},
				"list": func() error {
					_, err := client.ListPositions(context.Background(), &tripv1.ListPositionsRequest{TripId: id})
					return err
				},
			}
			for name, call := range calls {
				err := call()
				if status.Code(err) != tc.want {
					t.Errorf("%s: %v, want %s", name, err, tc.want)
				}
				if tc.want == codes.Internal && status.Convert(err).Message() != grpcInternalErrorText {
					t.Errorf("leaked internal error: %v", err)
				}
			}
			if tc.want == codes.Internal {
				logs := logbuf.String()
				if strings.Contains(logs, "private database password") || strings.Count(logs, "\"level\":\"ERROR\"") != 5 || strings.Count(logs, "\"error.type\":\"internal_error\"") != 5 {
					t.Fatalf("unsafe or duplicate internal logs: %s", logs)
				}
			}
		})
	}
}

type privateFailure struct{ private string }

func (e *privateFailure) Error() string { return e.private }

func TestUnknownInternalErrorLogsSafeCauseTypeAndTraceOnce(t *testing.T) {
	previous := otel.GetTextMapPropagator()
	otel.SetTextMapPropagator(propagation.TraceContext{})
	defer otel.SetTextMapPropagator(previous)
	ctrl := gomock.NewController(t)
	get := NewMockGetTrip(ctrl)
	id := uuid.New()
	get.EXPECT().Execute(gomock.Any(), id).Return(domain.Trip{}, fmt.Errorf("private database password: %w", &privateFailure{private: "private request token"}))
	var logs bytes.Buffer
	_, client := testClient(t, nil, get, nil, nil, nil, slog.New(slog.NewJSONHandler(&logs, nil)))
	const traceID = "c1c2c3c4c5c6c7c8c9cacbcccdcecfd0"
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	ctx = metadata.AppendToOutgoingContext(ctx, "traceparent", "00-"+traceID+"-a1a2a3a4a5a6a7a8-01")
	if _, err := client.GetTrip(ctx, &tripv1.GetTripRequest{TripId: id.String()}); status.Code(err) != codes.Internal || status.Convert(err).Message() != grpcInternalErrorText || strings.Contains(err.Error(), "private") {
		t.Fatalf("unsafe client Internal response: %v", err)
	}
	text := logs.String()
	if strings.Contains(text, "private database password") || strings.Contains(text, "private request token") || strings.Count(text, `"level":"ERROR"`) != 1 || strings.Count(text, `"error.cause_type":"*grpcapi.privateFailure"`) != 1 || !strings.Contains(text, `"trace_id":"`+traceID+`"`) {
		t.Fatalf("missing cause/trace or leaked sensitive error: %s", text)
	}
}

func TestInvalidRequestsRecoveryAndDiscovery(t *testing.T) {
	ctrl := gomock.NewController(t)
	create, get, finish, save, list := NewMockCreateTrip(ctrl), NewMockGetTrip(ctrl), NewMockFinishTrip(ctrl), NewMockSavePosition(ctrl), NewMockListPositions(ctrl)
	id := uuid.New().String()
	get.EXPECT().Execute(gomock.Any(), gomock.Any()).DoAndReturn(func(context.Context, uuid.UUID) (domain.Trip, error) { panic("private panic password") })
	var logbuf bytes.Buffer
	conn, client := testClient(t, create, get, finish, save, list, slog.New(slog.NewJSONHandler(&logbuf, nil)))
	ctx := context.Background()
	requests := []func() error{
		func() error { _, err := client.CreateTrip(ctx, &tripv1.CreateTripRequest{}); return err },
		func() error { _, err := client.GetTrip(ctx, &tripv1.GetTripRequest{TripId: "bad"}); return err },
		func() error { _, err := client.FinishTrip(ctx, &tripv1.FinishTripRequest{}); return err },
		func() error { _, err := client.AddPosition(ctx, &tripv1.AddPositionRequest{TripId: id}); return err },
		func() error {
			_, err := client.ListPositions(ctx, &tripv1.ListPositionsRequest{TripId: id, Limit: -1})
			return err
		},
	}
	for n, call := range requests {
		if err := call(); status.Code(err) != codes.InvalidArgument {
			t.Errorf("request %d = %v", n, err)
		}
	}
	if _, err := client.GetTrip(ctx, &tripv1.GetTripRequest{TripId: id}); status.Code(err) != codes.Internal || status.Convert(err).Message() != grpcInternalErrorText {
		t.Fatalf("panic = %v", err)
	}
	logs := logbuf.String()
	if strings.Contains(logs, "private panic password") || strings.Count(logs, "\"level\":\"ERROR\"") != 1 || strings.Count(logs, "\"error.type\":\"panic\"") != 1 || !strings.Contains(logs, `"panic.value":"[redacted]"`) {
		t.Fatalf("unsafe or duplicate recovery logs: %s", logs)
	}
	stream, err := reflectionv1.NewServerReflectionClient(conn).ServerReflectionInfo(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if err := stream.Send(&reflectionv1.ServerReflectionRequest{MessageRequest: &reflectionv1.ServerReflectionRequest_ListServices{ListServices: ""}}); err != nil {
		t.Fatal(err)
	}
	response, err := stream.Recv()
	if err != nil {
		t.Fatal(err)
	}
	found := false
	for _, service := range response.GetListServicesResponse().GetService() {
		if service.GetName() == tripv1.TripService_ServiceDesc.ServiceName {
			found = true
		}
	}
	if !found {
		t.Fatal("trip service missing in reflection")
	}
}
