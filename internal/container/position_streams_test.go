package container

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"testing"
	"time"

	"github.com/google/uuid"
	"go.uber.org/mock/gomock"

	"github.com/UnusualNick/template/internal/domain"
	positionstream "github.com/UnusualNick/template/internal/stream/positions"
	tripfinish "github.com/UnusualNick/template/internal/usecase/trip/finish"
)

func TestPositionActionPublishesPersistedPositionOnlyAfterSuccess(t *testing.T) {
	hub, err := positionstream.New(2)
	if err != nil {
		t.Fatal(err)
	}
	defer hub.Close()
	tripID := uuid.New()
	sub := hub.Subscribe(tripID)
	defer sub.Close()
	input := domain.CreatePosition{Coordinates: domain.Coordinates{Latitude: 1, Longitude: 2}, RecordedAt: time.Now().UTC()}
	persisted := domain.TripPosition{ID: 47, TripID: tripID, Coordinates: input.Coordinates, RecordedAt: input.RecordedAt.Truncate(time.Microsecond)}
	saver := NewMockPositionExecutor(gomock.NewController(t))
	saver.EXPECT().Execute(gomock.Any(), tripID, input).Return(persisted, nil)
	saver.EXPECT().Execute(gomock.Any(), tripID, input).Return(domain.TripPosition{}, domain.ErrTripCompleted)
	action := positionAction{save: saver, streams: &streamBoundary{hub: hub}}
	got, err := action.Execute(context.Background(), tripID, input)
	if err != nil || got != persisted {
		t.Fatalf("save returned %+v, %v; want persisted %+v", got, err, persisted)
	}
	select {
	case received := <-sub.Positions():
		if received != persisted {
			t.Fatalf("stream received %+v, want %+v", received, persisted)
		}
	default:
		t.Fatal("post-commit position not delivered")
	}
	if _, err := action.Execute(context.Background(), tripID, input); !errors.Is(err, domain.ErrTripCompleted) {
		t.Fatalf("failed save returned %v", err)
	}
	select {
	case received := <-sub.Positions():
		t.Fatalf("failed save leaked a position: %+v", received)
	default:
	}
}

func TestPositionAndFinishNotificationsStayOrdered(t *testing.T) {
	hub, err := positionstream.New(2)
	if err != nil {
		t.Fatal(err)
	}
	defer hub.Close()
	id := uuid.New()
	sub := hub.Subscribe(id)
	defer sub.Close()
	boundary := &streamBoundary{hub: hub}
	saver := NewMockPositionExecutor(gomock.NewController(t))
	entered, release := make(chan struct{}), make(chan struct{})
	position := domain.TripPosition{ID: 17, TripID: id, RecordedAt: time.Now().UTC()}
	saver.EXPECT().Execute(gomock.Any(), id, gomock.Any()).DoAndReturn(func(context.Context, uuid.UUID, domain.CreatePosition) (domain.TripPosition, error) {
		close(entered)
		<-release
		return position, nil
	})
	saveDone := make(chan error, 1)
	go func() {
		_, saveErr := (positionAction{save: saver, streams: boundary}).Execute(context.Background(), id, domain.CreatePosition{})
		saveDone <- saveErr
	}()
	<-entered

	ctrl := gomock.NewController(t)
	repo := NewMockTripRepository(ctrl)
	tx := NewMockTxManager(ctrl)
	repo.EXPECT().GetByID(gomock.Any(), id).Return(domain.Trip{ID: id, Status: domain.TripStatusActive}, nil)
	finishedAt := time.Now().UTC()
	repo.EXPECT().Finish(gomock.Any(), id, gomock.Any()).Return(domain.Trip{ID: id, Status: domain.TripStatusCompleted, FinishedAt: &finishedAt}, nil)
	repo.EXPECT().InsertStatusHistory(gomock.Any(), id, gomock.Any(), domain.TripStatusCompleted, "trip finished").Return(nil)
	tx.EXPECT().Do(gomock.Any(), gomock.Any()).DoAndReturn(func(ctx context.Context, fn func(context.Context) error) error {
		return fn(ctx)
	})
	actions := tripActions{finish: tripfinish.New(repo, tx), streams: boundary, logger: slog.New(slog.NewTextHandler(io.Discard, nil))}
	finishDone := make(chan error, 1)
	go func() { _, finishErr := actions.Finish(context.Background(), id); finishDone <- finishErr }()
	close(release)
	if err := <-saveDone; err != nil {
		t.Fatal(err)
	}
	if err := <-finishDone; err != nil {
		t.Fatal(err)
	}
	select {
	case got := <-sub.Positions():
		if got != position {
			t.Fatalf("last committed point %+v, want %+v", got, position)
		}
	default:
		t.Fatal("finish closed stream before committed point delivery")
	}
	select {
	case <-sub.Done():
	case <-time.After(time.Second):
		t.Fatal("finish did not close the stream")
	}
}

func TestBeginShutdownClosesPositionStreams(t *testing.T) {
	hub, err := positionstream.New(1)
	if err != nil {
		t.Fatal(err)
	}
	sub := hub.Subscribe(uuid.New())
	app := &App{positionHub: hub}
	app.BeginShutdown()
	app.BeginShutdown()
	select {
	case <-sub.Done():
	case <-time.After(time.Second):
		t.Fatal("shutdown did not close subscription")
	}
	if !errors.Is(sub.Err(), positionstream.ErrHubClosed) {
		t.Fatalf("closed stream reason=%v", sub.Err())
	}
}
