// Package createcommand handles broker commands with an atomic inbox and trip creation.
package createcommand

import (
	"context"
	"fmt"
	"time"

	"github.com/google/uuid"

	"github.com/UnusualNick/template/internal/domain"
)

type Command struct {
	ID         uuid.UUID
	UserID     uuid.UUID
	DriverID   uuid.UUID
	StartPoint domain.Coordinates
	EndPoint   domain.Coordinates
	Price      int64
	IssuedAt   time.Time
}

type Result struct {
	Trip      domain.Trip
	Duplicate bool
}

//go:generate go run go.uber.org/mock/mockgen -source=usecase.go -destination=mocks_test.go -package=createcommand

type TripCreator interface {
	Execute(context.Context, domain.CreateTrip) (domain.Trip, error)
}

type CommandStore interface {
	LockAndGet(context.Context, uuid.UUID) (uuid.UUID, bool, error)
	GetByID(context.Context, uuid.UUID) (domain.Trip, error)
	Record(context.Context, uuid.UUID, uuid.UUID) error
}

type TxManager interface {
	Do(context.Context, func(context.Context) error) error
}

type Usecase struct {
	creator   TripCreator
	store     CommandStore
	txManager TxManager
	onCreated func(context.Context)
}

// New accepts the existing create-trip usecase as creator. Pass a creator
// without its own success hook: its nested transaction returns before the
// command's outer transaction commits. The optional hook runs after that
// outer commit, and never for a duplicate.
func New(creator TripCreator, store CommandStore, txManager TxManager, onCreated ...func(context.Context)) *Usecase {
	u := &Usecase{creator: creator, store: store, txManager: txManager}
	if len(onCreated) != 0 {
		u.onCreated = onCreated[0]
	}
	return u
}

func (u *Usecase) Execute(ctx context.Context, command Command) (Result, error) {
	if command.ID == uuid.Nil {
		return Result{}, fmt.Errorf("create trip command: %w", &domain.FieldError{Field: "command_id", Reason: "must be a non-zero UUID"})
	}
	if command.IssuedAt.IsZero() {
		return Result{}, fmt.Errorf("create trip command: %w", &domain.FieldError{Field: "issued_at", Reason: "must not be zero"})
	}
	input := domain.CreateTrip{
		UserID: command.UserID, DriverID: command.DriverID,
		StartPoint: command.StartPoint, EndPoint: command.EndPoint, Price: command.Price,
	}
	// Validate before the inbox lookup as well as inside the shared creator:
	// malformed commands never become accepted just because their ID is known.
	if err := input.Validate(); err != nil {
		return Result{}, fmt.Errorf("create trip command: %w", err)
	}

	var result Result
	if err := u.txManager.Do(ctx, func(txCtx context.Context) error {
		tripID, found, err := u.store.LockAndGet(txCtx, command.ID)
		if err != nil {
			return err
		}
		if found {
			trip, err := u.store.GetByID(txCtx, tripID)
			if err != nil {
				return err
			}
			result = Result{Trip: trip, Duplicate: true}
			return nil
		}
		// The existing creator calls TxManager.Do, which joins this outer
		// transaction via its context. Trip, history and inbox commit together.
		trip, err := u.creator.Execute(txCtx, input)
		if err != nil {
			return err
		}
		if err := u.store.Record(txCtx, command.ID, trip.ID); err != nil {
			return err
		}
		result = Result{Trip: trip}
		return nil
	}); err != nil {
		return Result{}, fmt.Errorf("create trip command: %w", err)
	}
	if !result.Duplicate && u.onCreated != nil {
		u.onCreated(ctx)
	}
	return result, nil
}
