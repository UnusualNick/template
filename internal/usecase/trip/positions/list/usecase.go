package list

import (
	"context"
	"fmt"

	"github.com/google/uuid"

	"github.com/UnusualNick/template/internal/domain"
)

type UseCase struct {
	repository positionRepository
}

func New(repository positionRepository) *UseCase {
	return &UseCase{repository: repository}
}

// Execute returns the full route, including for finished trips.
func (u *UseCase) Execute(ctx context.Context, tripID uuid.UUID) ([]domain.TripPosition, error) {
	return u.ExecuteFiltered(ctx, tripID, domain.PositionFilter{})
}

// ExecuteFiltered also distinguishes an absent trip from an empty matching route.
func (u *UseCase) ExecuteFiltered(ctx context.Context, tripID uuid.UUID, filter domain.PositionFilter) ([]domain.TripPosition, error) {
	if tripID == uuid.Nil {
		return nil, fmt.Errorf("list trip positions: %w", &domain.FieldError{Field: "trip_id", Reason: "must be a non-zero UUID"})
	}
	if filter.Limit < 0 {
		return nil, fmt.Errorf("list trip positions: %w", &domain.FieldError{Field: "limit", Reason: "must not be negative"})
	}
	if filter.From != nil && filter.To != nil && filter.From.After(*filter.To) {
		return nil, fmt.Errorf("list trip positions: %w", &domain.FieldError{Field: "from", Reason: "must not be later than to"})
	}
	if _, err := u.repository.GetByID(ctx, tripID); err != nil {
		return nil, fmt.Errorf("list trip positions: %w", err)
	}
	positions, err := u.repository.ListPositions(ctx, tripID, filter)
	if err != nil {
		return nil, fmt.Errorf("list trip positions: %w", err)
	}
	if positions == nil {
		return []domain.TripPosition{}, nil
	}
	return positions, nil
}
