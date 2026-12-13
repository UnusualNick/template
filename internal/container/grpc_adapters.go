package container

import (
	"context"

	"github.com/google/uuid"

	"github.com/UnusualNick/template/internal/domain"
)

// The finish usecase owns private repository and transaction interfaces.
// Generate test mocks from both its contracts and the publisher contract here.
//go:generate go run go.uber.org/mock/mockgen -source=../usecase/trip/finish/contract.go -destination=events_mocks_test.go -package=container -mock_names=tripRepository=MockTripRepository,txManager=MockTxManager
//go:generate go run go.uber.org/mock/mockgen -source=grpc_adapters.go -destination=events_publisher_mocks_test.go -package=container -mock_names=tripPublisher=MockTripPublisher

type tripPublisher interface {
	Publish(context.Context, domain.Trip) error
}

// Both public transports call the same actions. In particular, Finish must
// pass through tripActions so the post-commit event is not HTTP-only.
type grpcCreateAction struct{ actions tripActions }

func (a grpcCreateAction) Execute(ctx context.Context, input domain.CreateTrip) (domain.Trip, error) {
	return a.actions.Create(ctx, input)
}

type grpcFinishAction struct{ actions tripActions }

func (a grpcFinishAction) Execute(ctx context.Context, id uuid.UUID) (domain.Trip, error) {
	return a.actions.Finish(ctx, id)
}
