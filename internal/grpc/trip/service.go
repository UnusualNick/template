// Package trip adapts the existing trip usecases to the protobuf transport.
package trip

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"runtime/debug"
	"time"

	"github.com/google/uuid"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/UnusualNick/template/internal/domain"
	tripv1 "github.com/UnusualNick/template/internal/generated/trip/v1"
	"github.com/UnusualNick/template/internal/observability"
	positionstream "github.com/UnusualNick/template/internal/stream/positions"
)

// The usecase interfaces belong to this incoming transport, not to the domain.
type CreateTrip interface {
	Execute(context.Context, domain.CreateTrip) (domain.Trip, error)
}
type GetTrip interface {
	Execute(context.Context, uuid.UUID) (domain.Trip, error)
}
type FinishTrip interface {
	Execute(context.Context, uuid.UUID) (domain.Trip, error)
}
type SavePosition interface {
	Execute(context.Context, uuid.UUID, domain.CreatePosition) (domain.TripPosition, error)
}
type ListPositions interface {
	Execute(context.Context, uuid.UUID) ([]domain.TripPosition, error)
}

type Service struct {
	tripv1.UnimplementedTripServiceServer
	create CreateTrip
	get    GetTrip
	finish FinishTrip
	save   SavePosition
	list   ListPositions
	hub    *positionstream.Hub
	logger *slog.Logger
}

func New(create CreateTrip, get GetTrip, finish FinishTrip, save SavePosition, list ListPositions, hub *positionstream.Hub, loggers ...*slog.Logger) *Service {
	if hub == nil {
		panic("trip grpc: position stream hub is required")
	}
	logger := slog.Default()
	if len(loggers) > 0 && loggers[0] != nil {
		logger = loggers[0]
	}
	return &Service{create: create, get: get, finish: finish, save: save, list: list, hub: hub, logger: logger}
}

func (s *Service) CreateTrip(ctx context.Context, req *tripv1.CreateTripRequest) (*tripv1.Trip, error) {
	input, err := createFromProto(req)
	if err != nil {
		return nil, toStatus(err)
	}
	result, err := s.create.Execute(ctx, input)
	if err != nil {
		return nil, toStatus(err)
	}
	return tripToProto(result), nil
}

func (s *Service) GetTrip(ctx context.Context, req *tripv1.GetTripRequest) (*tripv1.Trip, error) {
	if req == nil {
		return nil, toStatus(invalid("trip_id", "is required"))
	}
	id, err := parseID(req.GetTripId(), "trip_id")
	if err != nil {
		return nil, toStatus(err)
	}
	result, err := s.get.Execute(ctx, id)
	if err != nil {
		return nil, toStatus(err)
	}
	return tripToProto(result), nil
}

func (s *Service) FinishTrip(ctx context.Context, req *tripv1.FinishTripRequest) (*tripv1.Trip, error) {
	if req == nil {
		return nil, toStatus(invalid("trip_id", "is required"))
	}
	id, err := parseID(req.GetTripId(), "trip_id")
	if err != nil {
		return nil, toStatus(err)
	}
	result, err := s.finish.Execute(ctx, id)
	if err != nil {
		return nil, toStatus(err)
	}
	return tripToProto(result), nil
}

func (s *Service) AddPosition(ctx context.Context, req *tripv1.AddPositionRequest) (*tripv1.Position, error) {
	id, input, err := positionFromProto(req)
	if err != nil {
		return nil, toStatus(err)
	}
	result, err := s.save.Execute(ctx, id, input)
	if err != nil {
		return nil, toStatus(err)
	}
	return positionToProto(result), nil
}

func (s *Service) ListPositions(ctx context.Context, req *tripv1.ListPositionsRequest) (*tripv1.ListPositionsResponse, error) {
	if req == nil {
		return nil, toStatus(invalid("trip_id", "is required"))
	}
	id, err := parseID(req.GetTripId(), "trip_id")
	if err != nil {
		return nil, toStatus(err)
	}
	if req.GetLimit() < 0 {
		return nil, toStatus(invalid("limit", "must not be negative"))
	}
	from, err := optionalTime(req.GetFrom(), "from")
	if err != nil {
		return nil, toStatus(err)
	}
	to, err := optionalTime(req.GetTo(), "to")
	if err != nil {
		return nil, toStatus(err)
	}
	if req.GetFrom() != nil && req.GetTo() != nil && from.After(to) {
		return nil, toStatus(invalid("from", "must not be later than to"))
	}
	positions, err := s.list.Execute(ctx, id)
	if err != nil {
		return nil, toStatus(err)
	}
	result := &tripv1.ListPositionsResponse{Positions: make([]*tripv1.Position, 0, len(positions))}
	for _, position := range positions {
		if req.GetFrom() != nil && position.RecordedAt.Before(from) || req.GetTo() != nil && position.RecordedAt.After(to) {
			continue
		}
		result.Positions = append(result.Positions, positionToProto(position))
		if req.GetLimit() > 0 && len(result.Positions) >= int(req.GetLimit()) {
			break
		}
	}
	return result, nil
}

// WatchTripPositions subscribes before looking up the trip: if it finishes during
// the lookup, the subscriber still observes Finish rather than waiting forever.
func (s *Service) WatchTripPositions(req *tripv1.WatchTripPositionsRequest, stream tripv1.TripService_WatchTripPositionsServer) error {
	if req == nil {
		return toStatus(invalid("trip_id", "is required"))
	}
	id, err := parseID(req.GetTripId(), "trip_id")
	if err != nil {
		return toStatus(err)
	}
	ctx := stream.Context()
	sub := s.hub.Subscribe(id)
	defer sub.Close()
	trip, err := s.get.Execute(ctx, id)
	if err != nil {
		return toStatus(err)
	}
	if trip.Status != domain.TripStatusActive {
		return toStatus(domain.ErrTripCompleted)
	}
	return relayPositions(ctx, sub, stream, s.logger)
}

const finishDrainTimeout = time.Second

// A sender panic is logged at its origin, so the request logging interceptor
// must not emit a second Internal log for the same failure.
var recoveredSendPanic = status.Error(codes.Internal, "internal error")

// IsRecoveredSendPanic lets the outer request logger avoid duplicating the
// sender's recovery log while the telemetry interceptors still see Internal.
func IsRecoveredSendPanic(err error) bool { return err == recoveredSendPanic }

func finishDrainTimedOut() error {
	return status.Error(codes.DeadlineExceeded, "position stream drain timed out")
}

func relayPositions(ctx context.Context, sub *positionstream.Subscription, stream tripv1.TripService_WatchTripPositionsServer, logger *slog.Logger) error {
	// gRPC Send may block behind HTTP/2 flow control if a client stops reading.
	// Keep the handler free to observe a full hub buffer and return a terminal
	// status; returning from the RPC cancels the transport context and unblocks
	// the one sender goroutine owned by this active stream.
	outgoing := make(chan domain.TripPosition)
	// One in-flight Send can always report completion even when the relay has
	// already returned a slow-subscriber or Finish status.
	sendResult := make(chan error, 1)
	go sendStreamPositions(ctx, outgoing, sendResult, stream, logger)
	defer close(outgoing)

	// A normal Finish closes Positions after its queued points. Disable the
	// Done case on Finish so those points are sent before the final EOF.
	done := sub.Done()
	var drainTimer *time.Timer
	var drainDeadline <-chan struct{}
	defer func() {
		if drainTimer != nil {
			drainTimer.Stop()
		}
	}()
	finished := func() error {
		if err := sub.Err(); err != nil {
			return subscriptionStatus(err)
		}
		// A stopped reader cannot hold a finished trip open indefinitely.
		expired := make(chan struct{})
		drainTimer = time.AfterFunc(finishDrainTimeout, func() { close(expired) })
		drainDeadline = expired
		done = nil
		return nil
	}
	send := func(position domain.TripPosition) error {
		if err := sub.Err(); err != nil {
			return subscriptionStatus(err)
		}
		for {
			select {
			case <-ctx.Done():
				return toStatus(ctx.Err())
			case <-drainDeadline:
				return finishDrainTimedOut()
			case <-done:
				if err := finished(); err != nil {
					return err
				}
			case outgoing <- position:
				goto awaitSend
			}
		}
	awaitSend:
		for {
			select {
			case <-ctx.Done():
				return toStatus(ctx.Err())
			case <-drainDeadline:
				return finishDrainTimedOut()
			case <-done:
				if err := finished(); err != nil {
					return err
				}
			case err := <-sendResult:
				if IsRecoveredSendPanic(err) {
					return err
				}
				if err != nil {
					return toStatus(err)
				}
				return nil
			}
		}
	}
	for {
		select {
		case <-ctx.Done():
			return toStatus(ctx.Err())
		case <-drainDeadline:
			// With no send awaiting acknowledgment, an empty closed queue was
			// fully delivered even if the timer races the final EOF select.
			if len(sub.Positions()) == 0 {
				return nil
			}
			return finishDrainTimedOut()
		case <-done:
			if err := finished(); err != nil {
				return err
			}
		case position, ok := <-sub.Positions():
			if !ok {
				return subscriptionStatus(sub.Err())
			}
			if err := send(position); err != nil {
				return err
			}
		}
	}
}

func sendStreamPositions(ctx context.Context, outgoing <-chan domain.TripPosition, sendResult chan<- error, stream tripv1.TripService_WatchTripPositionsServer, logger *slog.Logger) {
	// Recovery in an interceptor cannot catch panics from this independent
	// goroutine. Report its sanitized failure to the relay without blocking
	// forever if the RPC has already ended and canceled the transport context.
	defer func() {
		if recovered := recover(); recovered != nil {
			attrs := []any{"rpc.method", tripv1.TripService_WatchTripPositions_FullMethodName, "error.type", "panic", "panic.type", fmt.Sprintf("%T", recovered), "panic.value", observability.SafePanicValue(recovered), "stack", string(debug.Stack())}
			if sc := trace.SpanFromContext(ctx).SpanContext(); sc.IsValid() {
				attrs = append(attrs, "trace_id", sc.TraceID().String(), "span_id", sc.SpanID().String())
			}
			logger.ErrorContext(ctx, "gRPC stream sender panic", attrs...)
			select {
			case sendResult <- recoveredSendPanic:
			case <-ctx.Done():
			}
		}
	}()
	for {
		select {
		case <-ctx.Done():
			return
		case position, ok := <-outgoing:
			if !ok {
				return
			}
			err := stream.Send(positionToProto(position))
			select {
			case sendResult <- err:
			case <-ctx.Done():
				return
			}
			if err != nil {
				return
			}
		}
	}
}

func subscriptionStatus(err error) error {
	switch {
	case err == nil, errors.Is(err, positionstream.ErrHubClosed):
		return nil
	case errors.Is(err, positionstream.ErrSlowSubscriber):
		return status.Error(codes.ResourceExhausted, "position stream buffer full")
	default:
		return toStatus(err)
	}
}

// internalRPCError preserves unknown causes for local classification without
// exposing their potentially sensitive text to the client or request logs.
type internalRPCError struct{ cause error }

func (e *internalRPCError) Error() string { return "internal error" }
func (e *internalRPCError) GRPCStatus() *status.Status {
	return status.New(codes.Internal, "internal error")
}

// InternalCauseType returns the unwrapped concrete error type, never Error()
// text, which may contain request input, credentials or driver diagnostics.
func InternalCauseType(err error) (string, bool) {
	var internal *internalRPCError
	if !errors.As(err, &internal) {
		return "", false
	}
	cause := internal.cause
	for depth := 0; depth < 16; depth++ {
		next := errors.Unwrap(cause)
		if next == nil {
			break
		}
		cause = next
	}
	return fmt.Sprintf("%T", cause), true
}

// toStatus is the sole domain-to-gRPC error classification point. Unknown error
// details never leave the server, but their type remains available to logging.
func toStatus(err error) error {
	switch {
	case errors.Is(err, domain.ErrInvalidInput):
		return status.Error(codes.InvalidArgument, err.Error())
	case errors.Is(err, domain.ErrTripNotFound):
		return status.Error(codes.NotFound, "trip not found")
	case errors.Is(err, domain.ErrTripCompleted):
		return status.Error(codes.FailedPrecondition, "trip already completed")
	case errors.Is(err, domain.ErrDriverBusy):
		return status.Error(codes.AlreadyExists, "driver already has an active trip")
	case errors.Is(err, context.Canceled):
		return status.Error(codes.Canceled, "request canceled")
	case errors.Is(err, context.DeadlineExceeded):
		return status.Error(codes.DeadlineExceeded, "deadline exceeded")
	default:
		return &internalRPCError{cause: err}
	}
}

func invalid(field, reason string) error { return &domain.FieldError{Field: field, Reason: reason} }
func parseID(value, field string) (uuid.UUID, error) {
	id, err := uuid.Parse(value)
	if err != nil || id == uuid.Nil {
		return uuid.Nil, invalid(field, "must be a non-zero UUID")
	}
	return id, nil
}

func optionalTime(value *timestamppb.Timestamp, field string) (time.Time, error) {
	if value == nil {
		return time.Time{}, nil
	}
	if err := value.CheckValid(); err != nil {
		return time.Time{}, invalid(field, "must be a valid timestamp")
	}
	return value.AsTime(), nil
}
