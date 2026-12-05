package tripcommands

import (
	"context"
	"sync"
	"testing"
	"time"

	"go.uber.org/mock/gomock"

	"github.com/UnusualNick/template/internal/infra/kafka"
	"github.com/UnusualNick/template/internal/usecase/trip/createcommand"
)

func TestPartitionsParallelAndWithinPartitionOrdered(t *testing.T) {
	source, _, handler, c := mocks(t)
	c.workers = 2
	first := msg(0, validBody)
	second := msg(1, validBody)
	other := msg(0, `{"command_id":"3a7c1e55-2f90-4b6d-9a11-6d4e0f2b8c74","user_id":"5cb72c04-7650-45c9-a79b-bcdba0631e0c","driver_id":"12345678-1234-4234-8234-123456789abc","start_point":{"latitude":0,"longitude":0},"end_point":{"latitude":0,"longitude":0},"price":0,"issued_at":"2026-08-24T12:00:00Z"}`)
	other.Partition = 3
	other.Key = []byte("12345678-1234-4234-8234-123456789abc")
	started := make(chan string, 3)
	unblock := make(chan struct{}, 3)
	var mu sync.Mutex
	active := map[string]int{}
	maxActive := 0
	handler.EXPECT().Execute(gomock.Any(), gomock.Any()).Times(3).DoAndReturn(func(_ context.Context, command createcommand.Command) (createcommand.Result, error) {
		key := command.DriverID.String()
		mu.Lock()
		active[key]++
		if active[key] != 1 {
			t.Error("same driver executed concurrently")
		}
		count := 0
		for _, n := range active {
			count += n
		}
		if count > maxActive {
			maxActive = count
		}
		mu.Unlock()
		started <- key
		<-unblock
		mu.Lock()
		active[key]--
		mu.Unlock()
		return createcommand.Result{}, nil
	})
	source.EXPECT().Commit(gomock.Any(), gomock.Any()).Times(3).Return(nil)
	done := make(chan error, 1)
	go func() { done <- c.processBatch(context.Background(), []kafka.Record{first, second, other}) }()
	for i := 0; i < 2; i++ {
		select {
		case <-started:
		case <-time.After(2 * time.Second):
			t.Fatal("second partition did not start concurrently")
		}
	}
	select {
	case <-started:
		t.Fatal("same partition advanced while first command active")
	default:
	}
	unblock <- struct{}{}
	unblock <- struct{}{}
	select {
	case <-started:
	case <-time.After(2 * time.Second):
		t.Fatal("second command in partition was not processed")
	}
	unblock <- struct{}{}
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("consumer did not drain batch")
	}
	mu.Lock()
	defer mu.Unlock()
	if maxActive != 2 {
		t.Fatalf("max concurrency = %d", maxActive)
	}
}
