package container

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"go.uber.org/mock/gomock"

	"github.com/UnusualNick/template/internal/domain"
	tripfinish "github.com/UnusualNick/template/internal/usecase/trip/finish"
)

var _ tripPublisher = (*MockTripPublisher)(nil)

// The transaction mock executes the usecase callback, then optionally simulates
// a client disconnect after commit and before the completion event is published.
func finishEventMocks(t *testing.T, initial domain.Trip, cancel context.CancelFunc) (*tripfinish.UseCase, domain.Trip, *MockTripPublisher, *gomock.Call) {
	t.Helper()
	ctrl := gomock.NewController(t)
	repo := NewMockTripRepository(ctrl)
	tx := NewMockTxManager(ctrl)
	publisher := NewMockTripPublisher(ctrl)
	finishedAt := time.Now().UTC()
	finished := initial
	finished.Status = domain.TripStatusCompleted
	finished.FinishedAt = &finishedAt

	tx.EXPECT().Do(gomock.Any(), gomock.Any()).DoAndReturn(func(ctx context.Context, fn func(context.Context) error) error {
		if err := fn(ctx); err != nil {
			return err
		}
		if cancel != nil {
			cancel()
		}
		return nil
	})
	repo.EXPECT().GetByID(gomock.Any(), initial.ID).Return(initial, nil)
	repo.EXPECT().Finish(gomock.Any(), initial.ID, gomock.Any()).Return(finished, nil)
	active := domain.TripStatusActive
	committed := repo.EXPECT().InsertStatusHistory(gomock.Any(), initial.ID, &active, domain.TripStatusCompleted, "trip finished").Return(nil)
	return tripfinish.New(repo, tx), finished, publisher, committed
}

func publishContextIsLive(value any) bool {
	ctx, ok := value.(context.Context)
	if !ok {
		return false
	}
	_, hasDeadline := ctx.Deadline()
	return hasDeadline && ctx.Err() == nil
}

func TestFinishStillAttemptsPublishAfterClientDisconnectAtCommit(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	id := uuid.New()
	finish, completed, publisher, committed := finishEventMocks(t, domain.Trip{ID: id, Status: domain.TripStatusActive}, cancel)
	publisher.EXPECT().Publish(gomock.Cond(publishContextIsLive), completed).
		Return(errors.New("private broker error details")).After(committed)
	actions := tripActions{
		finish: finish, publisher: publisher, publishTimeout: time.Second,
		logger: slog.New(slog.NewTextHandler(&bytes.Buffer{}, nil)),
	}
	trip, err := actions.Finish(ctx, id)
	if err != nil || trip.Status != domain.TripStatusCompleted {
		t.Fatalf("committed finish returned trip=%+v error=%v", trip, err)
	}
	if ctx.Err() != context.Canceled {
		t.Fatalf("client context must be canceled at commit, got %v", ctx.Err())
	}
}

func TestFinishPublishesAfterCommitWithoutChangingResponse(t *testing.T) {
	for _, tc := range []struct {
		name string
		grpc bool
	}{
		{name: "HTTP", grpc: false},
		{name: "gRPC", grpc: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var logs bytes.Buffer
			logger := slog.New(slog.NewJSONHandler(&logs, nil))
			initial := domain.Trip{
				ID: uuid.New(), UserID: uuid.New(), DriverID: uuid.New(),
				Status: domain.TripStatusActive, StartedAt: time.Now().Add(-time.Minute),
			}
			finish, completed, publisher, committed := finishEventMocks(t, initial, nil)
			publisher.EXPECT().Publish(gomock.Cond(publishContextIsLive), completed).
				Return(errors.New("private broker error details")).After(committed)
			actions := tripActions{
				finish: finish, publisher: publisher, publishTimeout: time.Second, logger: logger,
			}
			var got domain.Trip
			var err error
			if tc.grpc {
				got, err = (grpcFinishAction{actions}).Execute(context.Background(), initial.ID)
			} else {
				got, err = actions.Finish(context.Background(), initial.ID)
			}
			if err != nil || got.Status != domain.TripStatusCompleted || got.FinishedAt == nil {
				t.Fatalf("Finish returned trip=%+v, error=%v", got, err)
			}
			if got.ID != completed.ID || !got.FinishedAt.Equal(*completed.FinishedAt) {
				t.Fatalf("Finish returned trip=%+v, want %+v", got, completed)
			}
			if !strings.Contains(logs.String(), "broker_publish_failed") || strings.Contains(logs.String(), "private broker error details") {
				t.Fatalf("publish failure must be logged without leaking broker details: %s", logs.String())
			}
		})
	}
}
