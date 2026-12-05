package createcommand

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/google/uuid"
	"go.uber.org/mock/gomock"

	"github.com/UnusualNick/template/internal/domain"
)

func validCommand() Command {
	return Command{
		ID: uuid.New(), UserID: uuid.New(), DriverID: uuid.New(),
		StartPoint: domain.Coordinates{Latitude: 30, Longitude: 40},
		EndPoint:   domain.Coordinates{Latitude: 31, Longitude: 41},
		Price:      500, IssuedAt: time.Now().UTC(),
	}
}

// The mock manager executes the callback and simulates a commit only after it
// returns successfully, matching the transaction boundary used by the usecase.
func expectTransaction(tx *MockTxManager, ctx context.Context, commitErr error, committed *bool) {
	tx.EXPECT().Do(ctx, gomock.Any()).DoAndReturn(func(txCtx context.Context, fn func(context.Context) error) error {
		if err := fn(txCtx); err != nil {
			return err
		}
		if commitErr != nil {
			return commitErr
		}
		if committed != nil {
			*committed = true
		}
		return nil
	})
}

func TestExecuteCreatesAndCallsHookAfterCommit(t *testing.T) {
	ctx := context.Background()
	command := validCommand()
	trip := domain.Trip{ID: uuid.New(), UserID: command.UserID, DriverID: command.DriverID}
	ctrl := gomock.NewController(t)
	creator := NewMockTripCreator(ctrl)
	store := NewMockCommandStore(ctrl)
	tx := NewMockTxManager(ctrl)

	committed := false
	expectTransaction(tx, ctx, nil, &committed)
	gomock.InOrder(
		store.EXPECT().LockAndGet(ctx, command.ID).Return(uuid.Nil, false, nil),
		creator.EXPECT().Execute(ctx, domain.CreateTrip{
			UserID: command.UserID, DriverID: command.DriverID,
			StartPoint: command.StartPoint, EndPoint: command.EndPoint, Price: command.Price,
		}).Return(trip, nil),
		store.EXPECT().Record(ctx, command.ID, trip.ID).Return(nil),
	)
	var hookCalls int
	u := New(creator, store, tx, func(context.Context) {
		if !committed {
			t.Error("hook ran before transaction committed")
		}
		hookCalls++
	})
	result, err := u.Execute(ctx, command)
	if err != nil || result.Duplicate || result.Trip != trip || hookCalls != 1 {
		t.Fatalf("result=%+v err=%v hook=%d", result, err, hookCalls)
	}
}

func TestExecuteDuplicateReturnsPersistedTripWithoutCreating(t *testing.T) {
	ctx := context.Background()
	command := validCommand()
	trip := domain.Trip{ID: uuid.New(), UserID: uuid.New(), Status: domain.TripStatusCompleted}
	ctrl := gomock.NewController(t)
	creator := NewMockTripCreator(ctrl)
	store := NewMockCommandStore(ctrl)
	tx := NewMockTxManager(ctrl)
	expectTransaction(tx, ctx, nil, nil)
	gomock.InOrder(
		store.EXPECT().LockAndGet(ctx, command.ID).Return(trip.ID, true, nil),
		store.EXPECT().GetByID(ctx, trip.ID).Return(trip, nil),
	)
	hookCalls := 0
	u := New(creator, store, tx, func(context.Context) { hookCalls++ })
	result, err := u.Execute(ctx, command)
	if err != nil || !result.Duplicate || result.Trip != trip || hookCalls != 0 {
		t.Fatalf("result=%+v err=%v hook=%d", result, err, hookCalls)
	}
	// No creator or Record expectations: GoMock fails on unexpected calls.
}

func TestExecuteDoesNotSwallowValidationOrStorageErrors(t *testing.T) {
	ctx := context.Background()
	command := validCommand()
	t.Run("driver busy", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		creator := NewMockTripCreator(ctrl)
		store := NewMockCommandStore(ctrl)
		tx := NewMockTxManager(ctrl)
		expectTransaction(tx, ctx, nil, nil)
		store.EXPECT().LockAndGet(ctx, command.ID).Return(uuid.Nil, false, nil)
		creator.EXPECT().Execute(ctx, gomock.Any()).Return(domain.Trip{}, domain.ErrDriverBusy)
		if _, err := New(creator, store, tx).Execute(ctx, command); !errors.Is(err, domain.ErrDriverBusy) {
			t.Fatalf("new command, busy driver: got %v", err)
		}
		// No Record expectation: a rejected trip must not enter the inbox.
	})

	for _, tc := range []struct {
		name string
		edit func(*Command)
	}{
		{"command_id", func(c *Command) { c.ID = uuid.Nil }},
		{"issued_at", func(c *Command) { c.IssuedAt = time.Time{} }},
		{"price", func(c *Command) { c.Price = -1 }},
		{"user_id", func(c *Command) { c.UserID = uuid.Nil }},
		{"start_point", func(c *Command) { c.StartPoint.Latitude = 91 }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := command
			tc.edit(&c)
			ctrl := gomock.NewController(t)
			creator := NewMockTripCreator(ctrl)
			store := NewMockCommandStore(ctrl)
			tx := NewMockTxManager(ctrl)
			_, err := New(creator, store, tx).Execute(ctx, c)
			if !errors.Is(err, domain.ErrInvalidInput) {
				t.Fatalf("validation err=%v", err)
			}
			// No mock expectations: invalid commands must not reach transaction.
		})
	}

	failure := errors.New("storage failed")
	for _, tc := range []struct {
		name      string
		configure func(context.Context, Command, *MockTripCreator, *MockCommandStore, *MockTxManager)
	}{
		{"lock", func(ctx context.Context, c Command, _ *MockTripCreator, store *MockCommandStore, tx *MockTxManager) {
			expectTransaction(tx, ctx, nil, nil)
			store.EXPECT().LockAndGet(ctx, c.ID).Return(uuid.Nil, false, failure)
		}},
		{"get duplicate", func(ctx context.Context, c Command, _ *MockTripCreator, store *MockCommandStore, tx *MockTxManager) {
			expectTransaction(tx, ctx, nil, nil)
			tripID := uuid.New()
			gomock.InOrder(
				store.EXPECT().LockAndGet(ctx, c.ID).Return(tripID, true, nil),
				store.EXPECT().GetByID(ctx, tripID).Return(domain.Trip{}, failure),
			)
		}},
		{"record", func(ctx context.Context, c Command, creator *MockTripCreator, store *MockCommandStore, tx *MockTxManager) {
			expectTransaction(tx, ctx, nil, nil)
			trip := domain.Trip{ID: uuid.New()}
			gomock.InOrder(
				store.EXPECT().LockAndGet(ctx, c.ID).Return(uuid.Nil, false, nil),
				creator.EXPECT().Execute(ctx, gomock.Any()).Return(trip, nil),
				store.EXPECT().Record(ctx, c.ID, trip.ID).Return(failure),
			)
		}},
		{"commit", func(ctx context.Context, c Command, creator *MockTripCreator, store *MockCommandStore, tx *MockTxManager) {
			expectTransaction(tx, ctx, failure, nil)
			trip := domain.Trip{ID: uuid.New()}
			gomock.InOrder(
				store.EXPECT().LockAndGet(ctx, c.ID).Return(uuid.Nil, false, nil),
				creator.EXPECT().Execute(ctx, gomock.Any()).Return(trip, nil),
				store.EXPECT().Record(ctx, c.ID, trip.ID).Return(nil),
			)
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctrl := gomock.NewController(t)
			creator := NewMockTripCreator(ctrl)
			store := NewMockCommandStore(ctrl)
			tx := NewMockTxManager(ctrl)
			tc.configure(ctx, command, creator, store, tx)
			called := false
			_, err := New(creator, store, tx, func(context.Context) { called = true }).Execute(ctx, command)
			if !errors.Is(err, failure) || called {
				t.Fatalf("err=%v hook=%t", err, called)
			}
		})
	}
}
