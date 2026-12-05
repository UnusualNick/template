// Package positions broadcasts saved trip positions to bounded, independent subscribers.
package positions

import (
	"errors"
	"fmt"
	"sync"

	"github.com/google/uuid"

	"github.com/UnusualNick/template/internal/domain"
)

var (
	// ErrSlowSubscriber means a subscriber did not drain its bounded queue.
	ErrSlowSubscriber = errors.New("position subscriber queue is full")
	// ErrHubClosed means the service is shutting down (or has shut down).
	ErrHubClosed = errors.New("position subscription hub is closed")
)

// Hub maintains the current subscribers for each trip. It does not retain
// completed trip IDs: callers must subscribe before reading the trip's status.
type Hub struct {
	mu          sync.Mutex
	subscribers map[uuid.UUID]map[*Subscription]struct{}
	closed      bool
	bufferSize  int
}

// New creates a hub whose subscribers each have a separate, bounded queue.
func New(bufferSize int) (*Hub, error) {
	if bufferSize <= 0 {
		return nil, fmt.Errorf("position subscriber buffer size must be positive: %d", bufferSize)
	}
	return &Hub{
		bufferSize:  bufferSize,
		subscribers: make(map[uuid.UUID]map[*Subscription]struct{}),
	}, nil
}

// Subscription owns its queue until Close, Finish, overflow or hub shutdown.
// A closed Positions channel may still contain previously queued positions;
// Done closes immediately when the subscription is removed.
type Subscription struct {
	hub       *Hub
	tripID    uuid.UUID
	positions chan domain.TripPosition
	done      chan struct{}
	err       error // guarded by hub.mu; immutable once done is closed
}

// Subscribe registers a new independent listener. When the hub is already
// closed, the returned subscription is closed with ErrHubClosed.
func (h *Hub) Subscribe(tripID uuid.UUID) *Subscription {
	h.mu.Lock()
	defer h.mu.Unlock()

	sub := &Subscription{
		hub:       h,
		tripID:    tripID,
		positions: make(chan domain.TripPosition, h.bufferSize),
		done:      make(chan struct{}),
	}
	if h.closed {
		h.closeLocked(sub, ErrHubClosed)
		return sub
	}
	if h.subscribers[tripID] == nil {
		h.subscribers[tripID] = make(map[*Subscription]struct{})
	}
	h.subscribers[tripID][sub] = struct{}{}
	return sub
}

// Publish enqueues a saved position for every current subscriber without
// waiting for any consumer. Only subscribers with full queues are removed.
func (h *Hub) Publish(tripID uuid.UUID, pos domain.TripPosition) {
	h.mu.Lock()
	defer h.mu.Unlock()

	for sub := range h.subscribers[tripID] {
		select {
		case sub.positions <- pos:
		default:
			h.removeLocked(sub, ErrSlowSubscriber)
		}
	}
}

// Finish ends all current streams for a trip and releases its subscriber set.
func (h *Hub) Finish(tripID uuid.UUID) {
	h.mu.Lock()
	defer h.mu.Unlock()

	for sub := range h.subscribers[tripID] {
		h.removeLocked(sub, nil)
	}
}

// Close ends every stream and prevents new subscriptions. It is idempotent.
func (h *Hub) Close() {
	h.mu.Lock()
	defer h.mu.Unlock()

	if h.closed {
		return
	}
	h.closed = true
	for _, subs := range h.subscribers {
		for sub := range subs {
			h.removeLocked(sub, ErrHubClosed)
		}
	}
}

// Positions receives positions published while this subscription is active.
func (s *Subscription) Positions() <-chan domain.TripPosition { return s.positions }

// Done closes as soon as the subscription ends, even if Positions has data.
func (s *Subscription) Done() <-chan struct{} { return s.done }

// Err returns the terminal reason, or nil for Finish, explicit Close, or an
// active subscription. It is safe to call concurrently with the hub methods.
func (s *Subscription) Err() error {
	s.hub.mu.Lock()
	defer s.hub.mu.Unlock()
	return s.err
}

// Close unsubscribes this listener on client disconnect. It is idempotent.
func (s *Subscription) Close() {
	h := s.hub
	h.mu.Lock()
	defer h.mu.Unlock()
	h.removeLocked(s, nil)
}

// The hub lock guards the subscriber map, channel sends, channel closure and
// terminal reason; no subscriber goroutines or additional locks are needed.
func (h *Hub) removeLocked(sub *Subscription, reason error) {
	select {
	case <-sub.done:
		return
	default:
	}
	delete(h.subscribers[sub.tripID], sub)
	if len(h.subscribers[sub.tripID]) == 0 {
		delete(h.subscribers, sub.tripID)
	}
	h.closeLocked(sub, reason)
}

func (h *Hub) closeLocked(sub *Subscription, reason error) {
	sub.err = reason
	close(sub.positions)
	close(sub.done)
}
