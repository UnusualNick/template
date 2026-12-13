// Package grpcapi configures the public gRPC transport, telemetry and discovery.
package grpcapi

import (
	"log/slog"

	"google.golang.org/grpc"
	"google.golang.org/grpc/health"
	healthv1 "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/reflection"

	tripv1 "github.com/UnusualNick/template/internal/generated/trip/v1"
	trip "github.com/UnusualNick/template/internal/grpc/trip"
	positionstream "github.com/UnusualNick/template/internal/stream/positions"
)

//go:generate go run go.uber.org/mock/mockgen -source=trip/service.go -destination=mocks_test.go -package=grpcapi

// NewServer installs the trip RPCs, health checks and reflection.
// Its returned server participates in caller's shutdown via GracefulStop.
func NewServer(create trip.CreateTrip, get trip.GetTrip, finish trip.FinishTrip, save trip.SavePosition, list trip.ListPositions, logger *slog.Logger, hub *positionstream.Hub) *grpc.Server {
	if hub == nil {
		panic("grpcapi: position stream hub is required")
	}
	if logger == nil {
		logger = slog.Default()
	}
	server := grpc.NewServer(
		grpc.ChainUnaryInterceptor(tracingUnary(), loggingUnary(logger), metricsUnary(logger), recoveryUnary(logger)),
		grpc.ChainStreamInterceptor(tracingStream(), loggingStream(logger), metricsStream(logger), recoveryStream(logger)),
	)
	tripv1.RegisterTripServiceServer(server, trip.New(create, get, finish, save, list, hub, logger))
	checker := health.NewServer()
	checker.SetServingStatus(tripv1.TripService_ServiceDesc.ServiceName, healthv1.HealthCheckResponse_SERVING)
	healthv1.RegisterHealthServer(server, checker)
	reflection.Register(server)
	return server
}
