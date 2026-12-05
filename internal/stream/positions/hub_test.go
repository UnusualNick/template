package positions

import (
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"go.uber.org/goleak"

	"github.com/UnusualNick/template/internal/domain"
)

func TestMain(m *testing.M) { goleak.VerifyTestMain(m) }

func newHub(t *testing.T, capacity int) *Hub {
	t.Helper()
	hub, err := New(capacity)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(hub.Close)
	return hub
}

func assertPosition(t *testing.T, sub *Subscription, want domain.TripPosition) {
	t.Helper()
	select {
	case got, ok := <-sub.Positions():
		if !ok || got != want {
			t.Fatalf("position = (%+v, %v), want (%+v, true)", got, ok, want)
		}
	default:
		t.Fatal("expected position to be available")
	}
}

func assertClosed(t *testing.T, sub *Subscription, reason error) {
	t.Helper()
	select {
	case <-sub.Done():
	default:
		t.Fatal("subscription not closed")
	}
	if !errors.Is(sub.Err(), reason) {
		t.Fatalf("terminal error = %v, want %v", sub.Err(), reason)
	}
	for range sub.Positions() { // Buffered positions are still readable after closure.
	}
}

func TestNewRejectsNonPositiveBuffer(t *testing.T) {
	for _, size := range []int{0, -1} {
		hub, err := New(size)
		if err == nil || hub != nil {
			t.Fatalf("New(%d) = (%v, %v), expected an error", size, hub, err)
		}
	}
}

func TestPublishMulticastsOnlyToMatchingTrip(t *testing.T) {
	defer goleak.VerifyNone(t)
	hub := newHub(t, 2)
	tripID, otherID := uuid.New(), uuid.New()
	a, b := hub.Subscribe(tripID), hub.Subscribe(tripID)
	other := hub.Subscribe(otherID)
	defer a.Close()
	defer b.Close()
	defer other.Close()

	first := domain.TripPosition{ID: 1, TripID: tripID}
	second := domain.TripPosition{ID: 2, TripID: tripID}
	hub.Publish(tripID, first)
	hub.Publish(tripID, second)
	for _, sub := range []*Subscription{a, b} {
		assertPosition(t, sub, first)
		assertPosition(t, sub, second)
		select {
		case <-sub.Done():
			t.Fatal("subscriber unexpectedly closed")
		default:
		}
	}
	select {
	case got := <-other.Positions():
		t.Fatalf("other trip received %+v", got)
	default:
	}
}

func TestSlowSubscriberOverflowDoesNotAffectOthers(t *testing.T) {
	defer goleak.VerifyNone(t)
	hub := newHub(t, 1)
	tripID := uuid.New()
	slow, fast := hub.Subscribe(tripID), hub.Subscribe(tripID)
	defer slow.Close()
	defer fast.Close()

	first := domain.TripPosition{ID: 1}
	second := domain.TripPosition{ID: 2}
	hub.Publish(tripID, first)
	assertPosition(t, fast, first)
	hub.Publish(tripID, second)
	assertClosed(t, slow, ErrSlowSubscriber)
	assertPosition(t, fast, second)
	if fast.Err() != nil {
		t.Fatalf("fast subscriber error: %v", fast.Err())
	}
	if len(hub.subscribers[tripID]) != 1 {
		t.Fatal("slow subscriber was not removed")
	}
}

func TestFinishClosesAllAndDoesNotKeepCompletedIDs(t *testing.T) {
	defer goleak.VerifyNone(t)
	hub := newHub(t, 1)
	tripID := uuid.New()
	a, b := hub.Subscribe(tripID), hub.Subscribe(tripID)
	hub.Publish(tripID, domain.TripPosition{ID: 1})
	hub.Finish(tripID)
	hub.Finish(tripID)
	assertClosed(t, a, nil)
	assertClosed(t, b, nil)
	if len(hub.subscribers) != 0 {
		t.Fatalf("retained subscriber sets: %v", hub.subscribers)
	}
	// The caller subscribes before consulting the trip's persisted status.
	later := hub.Subscribe(tripID)
	defer later.Close()
	if later.Err() != nil {
		t.Fatalf("new subscription after Finish: %v", later.Err())
	}
	hub.Finish(tripID)
	assertClosed(t, later, nil)
}

func TestUnsubscribeIsIdempotentAndDoesNotClosePeers(t *testing.T) {
	defer goleak.VerifyNone(t)
	hub := newHub(t, 1)
	tripID := uuid.New()
	canceled, peer := hub.Subscribe(tripID), hub.Subscribe(tripID)
	defer peer.Close()
	canceled.Close()
	canceled.Close()
	assertClosed(t, canceled, nil)
	hub.Publish(tripID, domain.TripPosition{ID: 5})
	assertPosition(t, peer, domain.TripPosition{ID: 5})
	if len(hub.subscribers[tripID]) != 1 {
		t.Fatal("canceled subscriber still registered")
	}
}

func TestShutdownClosesAllAndRejectsFutureSubscriptions(t *testing.T) {
	defer goleak.VerifyNone(t)
	hub := newHub(t, 1)
	first := hub.Subscribe(uuid.New())
	second := hub.Subscribe(uuid.New())
	hub.Close()
	hub.Close()
	assertClosed(t, first, ErrHubClosed)
	assertClosed(t, second, ErrHubClosed)
	assertClosed(t, hub.Subscribe(uuid.New()), ErrHubClosed)
	hub.Publish(uuid.New(), domain.TripPosition{})
	hub.Finish(uuid.New())
	if len(hub.subscribers) != 0 {
		t.Fatal("hub retained subscribers after shutdown")
	}
}

func TestConcurrentPublishFinishSubscribeAndClose(t *testing.T) {
	defer goleak.VerifyNone(t)
	hub := newHub(t, 2)
	tripID := uuid.New()
	const workers, operations = 12, 300
	var group sync.WaitGroup
	for worker := 0; worker < workers; worker++ {
		group.Add(1)
		go func(worker int) {
			defer group.Done()
			for i := 0; i < operations; i++ {
				switch (worker + i) % 4 {
				case 0:
					sub := hub.Subscribe(tripID)
					select {
					case <-sub.Done():
					case <-sub.Positions():
					default:
					}
					_ = sub.Err()
					sub.Close()
				case 1:
					hub.Publish(tripID, domain.TripPosition{ID: int64(i)})
				case 2:
					hub.Finish(tripID)
				case 3:
					if i == operations-1 {
						hub.Close()
					}
				}
			}
		}(worker)
	}
	group.Wait()
	hub.Close()
	if len(hub.subscribers) != 0 {
		t.Fatal("hub retained subscribers after concurrent shutdown")
	}
	select {
	case <-hub.Subscribe(tripID).Done():
	case <-time.After(time.Second):
		t.Fatal("subscription did not close on shutdown")
	}
}
