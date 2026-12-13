package postgres

import (
	"context"
	"strings"
	"testing"

	"github.com/google/uuid"
)

func TestProcessedCommandsRequireTransaction(t *testing.T) {
	repo := &ProcessedCommandsRepository{}
	if _, _, err := repo.LockAndGet(context.Background(), uuid.New()); err == nil || !strings.Contains(err.Error(), "transaction required") {
		t.Fatalf("LockAndGet outside transaction = %v", err)
	}
	if err := repo.Record(context.Background(), uuid.New(), uuid.New()); err == nil || !strings.Contains(err.Error(), "transaction required") {
		t.Fatalf("Record outside transaction = %v", err)
	}
}
