package postgres

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"go.uber.org/mock/gomock"

	"github.com/UnusualNick/template/internal/domain"
)

type emptyPositionRows struct{ pgx.Rows }

func (emptyPositionRows) Next() bool { return false }
func (emptyPositionRows) Close()     {}
func (emptyPositionRows) Err() error { return nil }

func TestListPositionsPassesFilterToSQL(t *testing.T) {
	ctrl := gomock.NewController(t)
	pool := NewMockPool(ctrl)
	repo := NewTripRepository(NewTxManager(pool), time.Second)
	id := uuid.New()
	from := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	to := from.Add(time.Hour)
	filter := domain.PositionFilter{From: &from, To: &to, Limit: 2}
	pool.EXPECT().Query(gomock.Any(), gomock.Any(), id, &from, &to, int32(2)).DoAndReturn(
		func(_ context.Context, sql string, _ ...any) (pgx.Rows, error) {
			for _, part := range []string{"recorded_at >= $2", "recorded_at <= $3", "ORDER BY recorded_at, id", "LIMIT NULLIF($4::integer, 0)"} {
				if !strings.Contains(sql, part) {
					t.Errorf("missing SQL filter %q: %s", part, sql)
				}
			}
			return emptyPositionRows{}, nil
		})
	got, err := repo.ListPositions(context.Background(), id, filter)
	if err != nil || len(got) != 0 {
		t.Fatalf("filtered positions = %v, %v", got, err)
	}
}
