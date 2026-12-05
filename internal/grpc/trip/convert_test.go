package trip

import (
	"testing"
	"time"

	"github.com/google/uuid"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/UnusualNick/template/internal/domain"
	tripv1 "github.com/UnusualNick/template/internal/generated/trip/v1"
)

func TestConversionFromProtoAndToProto(t *testing.T) {
	user, driver, id := uuid.New(), uuid.New(), uuid.New()
	when := time.Date(2026, 1, 2, 3, 4, 5, 6000, time.UTC)
	request := &tripv1.CreateTripRequest{UserId: user.String(), DriverId: driver.String(), StartPoint: &tripv1.Coordinates{Latitude: -90, Longitude: 180}, EndPoint: &tripv1.Coordinates{Latitude: 80, Longitude: -170}, Price: 123456}
	created, err := createFromProto(request)
	if err != nil || created.UserID != user || created.DriverID != driver || created.StartPoint.Latitude != -90 || created.EndPoint.Longitude != -170 || created.Price != 123456 {
		t.Fatalf("create proto -> domain: %+v, %v", created, err)
	}
	inputID, position, err := positionFromProto(&tripv1.AddPositionRequest{TripId: id.String(), Coordinates: &tripv1.Coordinates{Latitude: 40, Longitude: 50}, RecordedAt: timestamppb.New(when)})
	if err != nil || inputID != id || position.Coordinates.Latitude != 40 || !position.RecordedAt.Equal(when) {
		t.Fatalf("position proto -> domain: %v %+v, %v", inputID, position, err)
	}
	trip := domain.Trip{ID: id, UserID: user, DriverID: driver, StartPoint: created.StartPoint, EndPoint: created.EndPoint, Price: created.Price, Status: domain.TripStatusCompleted, StartedAt: when, FinishedAt: &when, LastPositionAt: &when}
	wire := tripToProto(trip)
	if wire.GetId() != id.String() || wire.GetStatus() != tripv1.TripStatus_TRIP_STATUS_COMPLETED || !wire.GetStartedAt().AsTime().Equal(when) || !wire.GetFinishedAt().AsTime().Equal(when) || !wire.GetLastPositionAt().AsTime().Equal(when) || wire.GetStartPoint().GetLatitude() != -90 {
		t.Fatalf("trip domain -> proto: %+v", wire)
	}
	saved := positionToProto(domain.TripPosition{ID: 42, TripID: id, Coordinates: position.Coordinates, RecordedAt: when})
	if saved.GetId() != 42 || saved.GetTripId() != id.String() || !saved.GetRecordedAt().AsTime().Equal(when) || saved.GetCoordinates().GetLongitude() != 50 {
		t.Fatalf("position domain -> proto: %+v", saved)
	}
	for _, pair := range []struct {
		wire   tripv1.TripStatus
		domain domain.TripStatus
	}{{tripv1.TripStatus_TRIP_STATUS_ACTIVE, domain.TripStatusActive}, {tripv1.TripStatus_TRIP_STATUS_COMPLETED, domain.TripStatusCompleted}, {tripv1.TripStatus_TRIP_STATUS_UNSPECIFIED, ""}} {
		if statusFromProto(pair.wire) != pair.domain || statusToProto(pair.domain) != pair.wire {
			t.Errorf("status: %v -> %q", pair.wire, pair.domain)
		}
	}
}

func TestConversionNilAndZeroTimes(t *testing.T) {
	if timestamp(time.Time{}) != nil || timestampPointer(nil) != nil {
		t.Fatal("zero times must be absent")
	}
	zero := time.Time{}
	if timestampPointer(&zero) != nil {
		t.Fatal("pointer to zero time must be absent")
	}
	if got, err := optionalTime(nil, "from"); err != nil || !got.IsZero() {
		t.Fatalf("nil timestamp: %v %v", got, err)
	}
	if got := tripToProto(domain.Trip{}); got.GetStartedAt() != nil || got.GetFinishedAt() != nil || got.GetLastPositionAt() != nil || got.GetStatus() != tripv1.TripStatus_TRIP_STATUS_UNSPECIFIED {
		t.Fatalf("zero trip: %+v", got)
	}
	if got := positionToProto(domain.TripPosition{}); got.GetRecordedAt() != nil {
		t.Fatalf("zero position: %+v", got)
	}
	for _, req := range []*tripv1.CreateTripRequest{nil, {}, {UserId: uuid.New().String(), DriverId: uuid.New().String()}} {
		if _, err := createFromProto(req); err == nil {
			t.Errorf("accepted malformed create request: %+v", req)
		}
	}
	for _, req := range []*tripv1.AddPositionRequest{nil, {}, {TripId: uuid.New().String()}, {TripId: uuid.New().String(), Coordinates: &tripv1.Coordinates{}}} {
		if _, _, err := positionFromProto(req); err == nil {
			t.Errorf("accepted malformed position request: %+v", req)
		}
	}
	bad := &timestamppb.Timestamp{Seconds: 253402300800}
	if _, err := optionalTime(bad, "from"); err == nil {
		t.Fatal("accepted out-of-range timestamp")
	}
}
