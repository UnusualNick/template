package postgres

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"github.com/UnusualNick/template/internal/domain"
)

// ProcessedCommandsRepository stores command IDs in the same transaction as their trips.
type ProcessedCommandsRepository struct {
	manager      *TxManager
	queryTimeout time.Duration
}

func NewProcessedCommandsRepository(manager *TxManager, queryTimeout time.Duration) *ProcessedCommandsRepository {
	return &ProcessedCommandsRepository{manager: manager, queryTimeout: queryTimeout}
}

// LockAndGet serializes attempts for the same command ID across concurrent
// transactions. The transaction-scoped lock is held until commit or rollback;
// a waiter then sees the committed row at READ COMMITTED isolation.
func (r *ProcessedCommandsRepository) LockAndGet(ctx context.Context, commandID uuid.UUID) (uuid.UUID, bool, error) {
	if _, ok := txFromContext(ctx); !ok {
		return uuid.Nil, false, errors.New("lock processed command: transaction required")
	}

	queryCtx, cancel := context.WithTimeout(ctx, r.queryTimeout)
	defer cancel()
	if err := r.lockCommand(queryCtx, ctx, commandID); err != nil {
		return uuid.Nil, false, fmt.Errorf("lock processed command: %w", err)
	}

	var tripID uuid.UUID
	err := r.manager.Executor(ctx).QueryRow(queryCtx,
		"SELECT trip_id FROM processed_commands WHERE command_id = $1", commandID,
	).Scan(&tripID)
	if errors.Is(err, pgx.ErrNoRows) {
		return uuid.Nil, false, nil
	}
	if err != nil {
		return uuid.Nil, false, fmt.Errorf("get processed command: %w", err)
	}
	return tripID, true, nil
}

// Record must run inside the same outer transaction that created the trip.
func (r *ProcessedCommandsRepository) Record(ctx context.Context, commandID, tripID uuid.UUID) error {
	if _, ok := txFromContext(ctx); !ok {
		return errors.New("record processed command: transaction required")
	}
	queryCtx, cancel := context.WithTimeout(ctx, r.queryTimeout)
	defer cancel()
	// Record can be called without LockAndGet. Serialize writers here too;
	// the primary key remains the final guard against duplicate command IDs.
	if err := r.lockCommand(queryCtx, ctx, commandID); err != nil {
		return fmt.Errorf("record processed command: %w", err)
	}
	if _, err := r.manager.Executor(ctx).Exec(queryCtx,
		"INSERT INTO processed_commands (command_id, trip_id) VALUES ($1, $2)", commandID, tripID,
	); err != nil {
		return fmt.Errorf("record processed command: %w", err)
	}
	return nil
}

func (r *ProcessedCommandsRepository) lockCommand(queryCtx, txCtx context.Context, commandID uuid.UUID) error {
	// Collisions may delay unrelated commands but cannot confuse their UUIDs.
	_, err := r.manager.Executor(txCtx).Exec(queryCtx,
		"SELECT pg_advisory_xact_lock(hashtextextended($1::text, 0))", commandID,
	)
	return err
}

// GetByID fetches the complete persisted trip when an earlier command is
// delivered again. It runs under the same transaction as LockAndGet.
func (r *ProcessedCommandsRepository) GetByID(ctx context.Context, tripID uuid.UUID) (domain.Trip, error) {
	queryCtx, cancel := context.WithTimeout(ctx, r.queryTimeout)
	defer cancel()
	trip, err := scanTrip(r.manager.Executor(ctx).QueryRow(queryCtx,
		"SELECT "+tripColumns+" FROM trips WHERE id = $1", tripID,
	))
	if errors.Is(err, pgx.ErrNoRows) {
		return domain.Trip{}, domain.ErrTripNotFound
	}
	if err != nil {
		return domain.Trip{}, fmt.Errorf("get processed command trip: %w", err)
	}
	return trip, nil
}
