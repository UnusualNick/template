package kafka

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/google/uuid"
	"go.uber.org/mock/gomock"

	"github.com/UnusualNick/template/internal/domain"
)

func completedTrip() domain.Trip {
	finished := time.Date(2026, 8, 24, 15, 18, 0, 0, time.FixedZone("local", 3*3600))
	return domain.Trip{
		ID:       uuid.MustParse("1f0a9c62-4a1c-4f2e-9d33-2a4bb0f0b111"),
		UserID:   uuid.MustParse("5cb72c04-7650-45c9-a79b-bcdba0631e0c"),
		DriverID: uuid.MustParse("8860b315-ec86-42eb-a17c-7c163d721ff5"),
		Price:    1450, Status: domain.TripStatusCompleted,
		StartedAt: finished.Add(-18 * time.Minute), FinishedAt: &finished,
	}
}

func TestProducerTripCompletedEvent(t *testing.T) {
	publisher := NewMockPublisher(gomock.NewController(t))
	var got Record
	publisher.EXPECT().PublishRecord(gomock.Any(), gomock.Any()).DoAndReturn(func(_ context.Context, record Record) error { got = record; return nil })
	producer := NewProducerWithPublisher(publisher, "", nil, nil)
	producer.now = func() time.Time { return time.Date(2026, 8, 24, 16, 0, 0, 0, time.FixedZone("local", 3*3600)) }
	producer.newID = func() uuid.UUID { return uuid.MustParse("9f1d2c8e-4b3a-4c1f-8e2d-77c0b5a1e934") }
	trip := completedTrip()
	if err := producer.Publish(context.Background(), trip); err != nil {
		t.Fatal(err)
	}
	if got.Topic != EventsTopic || string(got.Key) != trip.ID.String() {
		t.Fatalf("unexpected published envelope: %+v", got)
	}
	var event TripCompletedEvent
	if err := json.Unmarshal(got.Value, &event); err != nil {
		t.Fatal(err)
	}
	if event.EventID != producer.newID() || event.EventType != "trip.completed" || event.TripID != trip.ID || event.UserID != trip.UserID || event.DriverID != trip.DriverID || event.Price != trip.Price {
		t.Fatalf("unexpected event: %+v", event)
	}
	if event.StartedAt.Location() != time.UTC || event.FinishedAt.Location() != time.UTC || event.OccurredAt.Location() != time.UTC || event.OccurredAt.Format(time.RFC3339) != "2026-08-24T13:00:00Z" {
		t.Fatalf("not UTC: %+v", event)
	}
	headers := make(map[string]string)
	for _, h := range got.Headers {
		headers[h.Key] = string(h.Value)
	}
	for k, want := range map[string]string{"event_id": event.EventID.String(), "event_type": "trip.completed", "content-type": "application/json"} {
		if headers[k] != want {
			t.Errorf("header %q = %q, want %q", k, headers[k], want)
		}
	}
}

func TestProducerErrors(t *testing.T) {
	publisher := NewMockPublisher(gomock.NewController(t))
	publisher.EXPECT().PublishRecord(gomock.Any(), gomock.Any()).Return(errors.New("broker unavailable"))
	producer := NewProducerWithPublisher(publisher, "", nil, nil)
	if err := producer.Publish(context.Background(), completedTrip()); err == nil {
		t.Fatal("expected broker error")
	}
	trip := completedTrip()
	trip.FinishedAt = nil
	if err := producer.Publish(context.Background(), trip); err == nil {
		t.Fatal("expected invalid trip error")
	}
}
