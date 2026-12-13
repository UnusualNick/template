package trip

import (
	"time"

	"github.com/google/uuid"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/UnusualNick/template/internal/domain"
	tripv1 "github.com/UnusualNick/template/internal/generated/trip/v1"
)

func createFromProto(req *tripv1.CreateTripRequest) (domain.CreateTrip, error) {
	if req == nil {
		return domain.CreateTrip{}, invalid("request", "is required")
	}
	user, err := parseID(req.GetUserId(), "user_id")
	if err != nil {
		return domain.CreateTrip{}, err
	}
	driver, err := parseID(req.GetDriverId(), "driver_id")
	if err != nil {
		return domain.CreateTrip{}, err
	}
	if req.GetStartPoint() == nil {
		return domain.CreateTrip{}, invalid("start_point", "is required")
	}
	if req.GetEndPoint() == nil {
		return domain.CreateTrip{}, invalid("end_point", "is required")
	}
	return domain.CreateTrip{UserID: user, DriverID: driver, StartPoint: coordinatesFromProto(req.GetStartPoint()), EndPoint: coordinatesFromProto(req.GetEndPoint()), Price: req.GetPrice()}, nil
}

func positionFromProto(req *tripv1.AddPositionRequest) (uuid.UUID, domain.CreatePosition, error) {
	if req == nil {
		return uuid.Nil, domain.CreatePosition{}, invalid("request", "is required")
	}
	id, err := parseID(req.GetTripId(), "trip_id")
	if err != nil {
		return uuid.Nil, domain.CreatePosition{}, err
	}
	if req.GetCoordinates() == nil {
		return uuid.Nil, domain.CreatePosition{}, invalid("coordinates", "is required")
	}
	if req.GetRecordedAt() == nil {
		return uuid.Nil, domain.CreatePosition{}, invalid("recorded_at", "must be provided")
	}
	at, err := optionalTime(req.GetRecordedAt(), "recorded_at")
	if err != nil {
		return uuid.Nil, domain.CreatePosition{}, err
	}
	return id, domain.CreatePosition{Coordinates: coordinatesFromProto(req.GetCoordinates()), RecordedAt: at}, nil
}

func coordinatesFromProto(point *tripv1.Coordinates) domain.Coordinates {
	if point == nil {
		return domain.Coordinates{}
	}
	return domain.Coordinates{Latitude: point.GetLatitude(), Longitude: point.GetLongitude()}
}

func coordinatesToProto(point domain.Coordinates) *tripv1.Coordinates {
	return &tripv1.Coordinates{Latitude: point.Latitude, Longitude: point.Longitude}
}

func timestamp(value time.Time) *timestamppb.Timestamp {
	if value.IsZero() {
		return nil
	}
	return timestamppb.New(value)
}

func timestampPointer(value *time.Time) *timestamppb.Timestamp {
	if value == nil {
		return nil
	}
	return timestamp(*value)
}

func statusToProto(value domain.TripStatus) tripv1.TripStatus {
	switch value {
	case domain.TripStatusActive:
		return tripv1.TripStatus_TRIP_STATUS_ACTIVE
	case domain.TripStatusCompleted:
		return tripv1.TripStatus_TRIP_STATUS_COMPLETED
	default:
		return tripv1.TripStatus_TRIP_STATUS_UNSPECIFIED
	}
}

func statusFromProto(value tripv1.TripStatus) domain.TripStatus {
	switch value {
	case tripv1.TripStatus_TRIP_STATUS_ACTIVE:
		return domain.TripStatusActive
	case tripv1.TripStatus_TRIP_STATUS_COMPLETED:
		return domain.TripStatusCompleted
	default:
		return ""
	}
}

func tripToProto(trip domain.Trip) *tripv1.Trip {
	return &tripv1.Trip{Id: trip.ID.String(), UserId: trip.UserID.String(), DriverId: trip.DriverID.String(), StartPoint: coordinatesToProto(trip.StartPoint), EndPoint: coordinatesToProto(trip.EndPoint), Price: trip.Price, Status: statusToProto(trip.Status), StartedAt: timestamp(trip.StartedAt), FinishedAt: timestampPointer(trip.FinishedAt), LastPositionAt: timestampPointer(trip.LastPositionAt)}
}

func positionToProto(position domain.TripPosition) *tripv1.Position {
	return &tripv1.Position{Id: position.ID, TripId: position.TripID.String(), Coordinates: coordinatesToProto(position.Coordinates), RecordedAt: timestamp(position.RecordedAt)}
}
