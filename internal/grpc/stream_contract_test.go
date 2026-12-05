package grpcapi

// Mock the generated gRPC stream interface with the go.uber.org/mock version pinned in go.mod.
//go:generate go run go.uber.org/mock/mockgen -destination=stream_mocks_test.go -package=grpcapi github.com/UnusualNick/template/internal/generated/trip/v1 TripService_WatchTripPositionsServer
