//go:build integration

package postgres_test

import (
	"context"
	"errors"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"go.uber.org/mock/gomock"

	"github.com/UnusualNick/template/internal/domain"
	"github.com/UnusualNick/template/internal/storage/postgres"
	"github.com/UnusualNick/template/internal/usecase/trip/create"
	"github.com/UnusualNick/template/internal/usecase/trip/createcommand"
)

func setupCommandTest(t *testing.T) (*pgxpool.Pool, *createcommand.Usecase, createcommand.Command) {
	t.Helper()
	url := os.Getenv("DATABASE_URL")
	if url == "" {
		t.Skip("DATABASE_URL is required for integration tests")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	pool, err := pgxpool.New(ctx, url)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	if err := pool.Ping(ctx); err != nil {
		t.Fatal(err)
	}
	manager := postgres.NewTxManager(pool)
	tripRepo := postgres.NewTripRepository(manager, 8*time.Second)
	commandRepo := postgres.NewProcessedCommandsRepository(manager, 8*time.Second)
	// The existing creator's hook must be nil: nested Do is not the final commit.
	creator := create.New(tripRepo, manager, nil, nil, nil)
	command := createcommand.Command{
		ID: uuid.New(), UserID: uuid.New(), DriverID: uuid.New(),
		StartPoint: domain.Coordinates{Latitude: 30, Longitude: 40},
		EndPoint:   domain.Coordinates{Latitude: 31, Longitude: 41},
		Price:      500, IssuedAt: time.Now().UTC(),
	}
	t.Cleanup(func() {
		cleanupCtx, cleanupCancel := context.WithTimeout(context.Background(), 8*time.Second)
		defer cleanupCancel()
		// The driver UUID is generated for this test alone; cascade deletes its
		// associated command and history rows without affecting other tests.
		if _, err := pool.Exec(cleanupCtx, "DELETE FROM trips WHERE driver_id = $1", command.DriverID); err != nil {
			t.Errorf("clean up test trips: %v", err)
		}
	})
	return pool, createcommand.New(creator, commandRepo, manager), command
}

func TestCommandRepeatAndDistinctDriverBusy(t *testing.T) {
	pool, usecase, command := setupCommandTest(t)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	first, err := usecase.Execute(ctx, command)
	if err != nil || first.Duplicate {
		t.Fatalf("first create = %+v, %v", first, err)
	}
	second, err := usecase.Execute(ctx, command)
	if err != nil || !second.Duplicate || second.Trip.ID != first.Trip.ID || second.Trip.Status != first.Trip.Status {
		t.Fatalf("duplicate = %+v, %v; first = %+v", second, err, first)
	}
	different := command
	different.ID = uuid.New()
	if _, err := usecase.Execute(ctx, different); !errors.Is(err, domain.ErrDriverBusy) {
		t.Fatalf("different command for busy driver: got %v, want driver_busy", err)
	}
	var trips, processed int
	if err := pool.QueryRow(ctx, "SELECT count(*) FROM trips WHERE driver_id = $1", command.DriverID).Scan(&trips); err != nil {
		t.Fatal(err)
	}
	if err := pool.QueryRow(ctx, "SELECT count(*) FROM processed_commands WHERE command_id IN ($1, $2)", command.ID, different.ID).Scan(&processed); err != nil {
		t.Fatal(err)
	}
	if trips != 1 || processed != 1 {
		t.Fatalf("trips=%d processed=%d, want 1 each", trips, processed)
	}
}

func TestConcurrentDuplicateCommand(t *testing.T) {
	pool, usecase, command := setupCommandTest(t)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	var results [2]createcommand.Result
	var errs [2]error
	var ready sync.WaitGroup
	ready.Add(2)
	start := make(chan struct{})
	var finished sync.WaitGroup
	finished.Add(2)
	for i := range results {
		go func(i int) {
			defer finished.Done()
			ready.Done()
			<-start
			results[i], errs[i] = usecase.Execute(ctx, command)
		}(i)
	}
	ready.Wait()
	close(start)
	finished.Wait()
	if errs[0] != nil || errs[1] != nil {
		t.Fatalf("concurrent errors: %v, %v", errs[0], errs[1])
	}
	if results[0].Trip.ID != results[1].Trip.ID || results[0].Trip.ID == uuid.Nil || results[0].Duplicate == results[1].Duplicate {
		t.Fatalf("expected one created and one duplicate with same trip: %+v, %+v", results[0], results[1])
	}
	var count int
	if err := pool.QueryRow(ctx, "SELECT count(*) FROM trips WHERE driver_id = $1", command.DriverID).Scan(&count); err != nil {
		t.Fatal(err)
	}
	if count != 1 {
		t.Fatalf("trip count=%d, want 1", count)
	}
}

func TestConcurrentRecordWithoutLockAndGet(t *testing.T) {
	pool, usecase, command := setupCommandTest(t)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	created, err := usecase.Execute(ctx, command)
	if err != nil {
		t.Fatal(err)
	}
	manager := postgres.NewTxManager(pool)
	repo := postgres.NewProcessedCommandsRepository(manager, 8*time.Second)
	id := uuid.New()
	var errs [2]error
	var workers sync.WaitGroup
	workers.Add(len(errs))
	start := make(chan struct{})
	for i := range errs {
		go func(i int) {
			defer workers.Done()
			<-start
			errs[i] = manager.Do(ctx, func(txCtx context.Context) error {
				return repo.Record(txCtx, id, created.Trip.ID)
			})
		}(i)
	}
	close(start)
	workers.Wait()
	if (errs[0] == nil) == (errs[1] == nil) {
		t.Fatalf("expected one insert and one unique-key failure, got %v and %v", errs[0], errs[1])
	}
	failure := errs[0]
	if failure == nil {
		failure = errs[1]
	}
	var pgErr *pgconn.PgError
	if !errors.As(failure, &pgErr) || pgErr.Code != "23505" {
		t.Fatalf("duplicate insert = %v, want unique violation", failure)
	}
	var count int
	if err := pool.QueryRow(ctx, "SELECT count(*) FROM processed_commands WHERE command_id = $1", id).Scan(&count); err != nil {
		t.Fatal(err)
	}
	if count != 1 {
		t.Fatalf("recorded command %d times, want 1", count)
	}
}

func TestCommandInboxFailureRollsBackTripAndHistory(t *testing.T) {
	pool, _, command := setupCommandTest(t)
	manager := postgres.NewTxManager(pool)
	repo := postgres.NewTripRepository(manager, 8*time.Second)
	realStore := postgres.NewProcessedCommandsRepository(manager, 8*time.Second)
	store := NewMockCommandStore(gomock.NewController(t))
	store.EXPECT().LockAndGet(gomock.Any(), command.ID).DoAndReturn(
		func(ctx context.Context, id uuid.UUID) (uuid.UUID, bool, error) {
			return realStore.LockAndGet(ctx, id)
		},
	).Times(1)
	// The failure path must not fetch a duplicate, but delegate any lookup to
	// the real repository so the mock cannot manufacture a successful result.
	getByIDCalls := 0
	store.EXPECT().GetByID(gomock.Any(), gomock.Any()).DoAndReturn(
		func(ctx context.Context, id uuid.UUID) (domain.Trip, error) {
			getByIDCalls++
			return realStore.GetByID(ctx, id)
		},
	).AnyTimes()
	inboxFailure := errors.New("inbox insert failed")
	createdTripID := uuid.Nil
	store.EXPECT().Record(gomock.Any(), command.ID, gomock.Any()).DoAndReturn(
		func(_ context.Context, _, tripID uuid.UUID) error {
			createdTripID = tripID
			return inboxFailure
		},
	).Times(1)
	usecase := createcommand.New(create.New(repo, manager, nil, nil, nil), store, manager)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	if _, err := usecase.Execute(ctx, command); !errors.Is(err, inboxFailure) {
		t.Fatalf("create command error = %v, want inbox insert failure", err)
	}
	if getByIDCalls != 0 || createdTripID == uuid.Nil {
		t.Fatalf("unexpected calls or trip ID: GetByID=%d tripID=%s", getByIDCalls, createdTripID)
	}
	var trips, history int
	if err := pool.QueryRow(ctx, "SELECT count(*) FROM trips WHERE driver_id = $1", command.DriverID).Scan(&trips); err != nil {
		t.Fatal(err)
	}
	if err := pool.QueryRow(ctx, "SELECT count(*) FROM trip_status_history WHERE trip_id = $1", createdTripID).Scan(&history); err != nil {
		t.Fatal(err)
	}
	if trips != 0 || history != 0 {
		t.Fatalf("after rollback trips=%d history=%d", trips, history)
	}
}
