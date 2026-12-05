package container

import (
	"context"
	"sync"

	"github.com/google/uuid"

	"github.com/UnusualNick/template/internal/domain"
	positionstream "github.com/UnusualNick/template/internal/stream/positions"
)

// streamBoundary serializes a position's commit+fanout against a trip's
// finish+stream closure. PostgreSQL row locks order the transactions, but a
// callback can otherwise be delayed after commit and overtake the next one.
// A fixed number of shards avoids a mutex allocation per trip or a permanent
// map of trip IDs. Hash collisions only serialize unrelated trips briefly.
type streamBoundary struct {
	hub   *positionstream.Hub
	locks [64]sync.Mutex
}

func (s *streamBoundary) lock(id uuid.UUID) func() {
	shard := &s.locks[int(id[0])%len(s.locks)]
	shard.Lock()
	return shard.Unlock
}

//go:generate go run go.uber.org/mock/mockgen -source=position_streams.go -destination=position_streams_mocks_test.go -package=container -mock_names=positionExecutor=MockPositionExecutor

type positionExecutor interface {
	Execute(context.Context, uuid.UUID, domain.CreatePosition) (domain.TripPosition, error)
}

// positionAction runs only in the incoming-transport composition root: the
// usecase saves and commits first; both HTTP and gRPC then fan out the exact
// persisted timestamp and position ID to live gRPC subscribers.
type positionAction struct {
	save    positionExecutor
	streams *streamBoundary
}

func (a positionAction) Execute(ctx context.Context, id uuid.UUID, input domain.CreatePosition) (domain.TripPosition, error) {
	if a.streams == nil {
		return a.save.Execute(ctx, id, input)
	}
	unlock := a.streams.lock(id)
	defer unlock()
	position, err := a.save.Execute(ctx, id, input)
	if err == nil {
		a.streams.hub.Publish(id, position)
	}
	return position, err
}
