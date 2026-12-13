package tripcommands

import (
	"context"
	"testing"
	"time"

	"go.uber.org/goleak"
	"go.uber.org/mock/gomock"

	"github.com/UnusualNick/template/internal/infra/kafka"
	"github.com/UnusualNick/template/internal/usecase/trip/createcommand"
)

func TestCloseDrainsCurrentRecordBeforeClosingReader(t *testing.T) {
	source, writer, handler, consumer := mocks(t)
	started := make(chan struct{})
	continueProcessing := make(chan struct{})
	closed := make(chan struct{})
	source.EXPECT().Poll(gomock.Any()).Return([]kafka.Record{msg(0, validBody)}, nil)
	handler.EXPECT().Execute(gomock.Any(), gomock.Any()).DoAndReturn(func(_ context.Context, _ createcommand.Command) (createcommand.Result, error) {
		close(started)
		<-continueProcessing
		return createcommand.Result{}, nil
	})
	source.EXPECT().Commit(gomock.Any(), msg(0, validBody)).Return(nil)
	source.EXPECT().Release()
	source.EXPECT().Close().Do(func() { close(closed) })
	_ = writer
	done := make(chan error, 1)
	go func() { done <- consumer.Run(context.Background()) }()
	select {
	case <-started:
	case <-time.After(2 * time.Second):
		t.Fatal("handler did not start")
	}
	consumer.Close()
	select {
	case <-closed:
		t.Fatal("reader closed before in-flight command completed")
	default:
	}
	close(continueProcessing)
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("consumer did not stop")
	}
	select {
	case <-closed:
	default:
		t.Fatal("reader not closed after processing")
	}
	consumer.Close()
}

func TestCloseBeforeRunClosesReader(t *testing.T) {
	source, _, _, consumer := mocks(t)
	source.EXPECT().Close()
	consumer.Close()
	if err := consumer.Run(context.Background()); err != nil {
		t.Fatal(err)
	}
}

func awaitRun(t *testing.T, done <-chan error) error {
	t.Helper()
	select {
	case err := <-done:
		return err
	case <-time.After(2 * time.Second):
		t.Fatal("consumer did not stop")
		return nil
	}
}

func TestShutdownAllowsBatchDuringGraceAndCancelsAtExpiry(t *testing.T) {
	defer goleak.VerifyNone(t)
	source, _, handler, consumer := mocks(t)
	started := make(chan struct{})
	canceled := make(chan struct{})
	closed := make(chan struct{})
	grace, expire := context.WithCancel(context.Background())
	defer expire()
	source.EXPECT().Poll(gomock.Any()).Return([]kafka.Record{msg(0, validBody)}, nil)
	handler.EXPECT().Execute(gomock.Any(), gomock.Any()).DoAndReturn(func(ctx context.Context, _ createcommand.Command) (createcommand.Result, error) {
		close(started)
		<-ctx.Done()
		close(canceled)
		return createcommand.Result{}, ctx.Err()
	})
	// No Commit or DLQ expectation: cancellation of a failed handler must not
	// acknowledge the record or poison-message it.
	source.EXPECT().Release()
	source.EXPECT().Close().Do(func() { close(closed) })
	done := make(chan error, 1)
	go func() { done <- consumer.Run(context.Background()) }()
	select {
	case <-started:
	case <-time.After(2 * time.Second):
		t.Fatal("handler did not start")
	}
	consumer.Shutdown(grace)
	select {
	case <-canceled:
		t.Fatal("batch canceled before shutdown grace expired")
	default:
	}
	select {
	case <-closed:
		t.Fatal("reader closed before batch completed")
	default:
	}
	expire()
	select {
	case <-canceled:
	case <-time.After(2 * time.Second):
		t.Fatal("batch did not observe shutdown expiry")
	}
	if err := awaitRun(t, done); err == nil {
		t.Fatal("canceled batch must report failure")
	}
	select {
	case <-closed:
	default:
		t.Fatal("reader left open after batch ended")
	}
	consumer.stateMu.Lock()
	watch := consumer.stopShutdownWatch
	active := consumer.batchCancel
	consumer.stateMu.Unlock()
	if watch != nil || active != nil {
		t.Fatal("shutdown callback or batch cancellation retained after Run")
	}
}

func TestShutdownExpiryBeforeFetchedBatchRegistration(t *testing.T) {
	source, _, _, consumer := mocks(t)
	pollStarted := make(chan struct{})
	pollCanceled := make(chan struct{})
	releasePoll := make(chan struct{})
	grace, expire := context.WithCancel(context.Background())
	defer expire()
	source.EXPECT().Poll(gomock.Any()).DoAndReturn(func(ctx context.Context) ([]kafka.Record, error) {
		close(pollStarted)
		<-ctx.Done()
		close(pollCanceled)
		<-releasePoll
		return []kafka.Record{msg(0, validBody)}, ctx.Err()
	})
	source.EXPECT().Release()
	source.EXPECT().Close()
	done := make(chan error, 1)
	go func() { done <- consumer.Run(context.Background()) }()
	select {
	case <-pollStarted:
	case <-time.After(2 * time.Second):
		t.Fatal("poll did not start")
	}
	consumer.Shutdown(grace)
	select {
	case <-pollCanceled:
	case <-time.After(2 * time.Second):
		t.Fatal("shutdown did not stop polling")
	}
	expire() // Poll returns a fetched batch only after grace has expired.
	close(releasePoll)
	if err := awaitRun(t, done); err == nil {
		t.Fatal("fetched batch should fail on expired grace")
	}
	// A handler, DLQ publish, or commit would be an unexpected gomock call.
}

func TestShutdownDoesNotCommitWhenHandlerIgnoresCancellation(t *testing.T) {
	source, _, handler, consumer := mocks(t)
	started := make(chan struct{})
	grace, expire := context.WithCancel(context.Background())
	defer expire()
	source.EXPECT().Poll(gomock.Any()).Return([]kafka.Record{msg(0, validBody)}, nil)
	handler.EXPECT().Execute(gomock.Any(), gomock.Any()).DoAndReturn(func(ctx context.Context, _ createcommand.Command) (createcommand.Result, error) {
		close(started)
		<-ctx.Done()
		return createcommand.Result{}, nil // a faulty handler ignores ctx cancellation
	})
	source.EXPECT().Release()
	source.EXPECT().Close()
	done := make(chan error, 1)
	go func() { done <- consumer.Run(context.Background()) }()
	select {
	case <-started:
	case <-time.After(2 * time.Second):
		t.Fatal("handler did not start")
	}
	consumer.Shutdown(grace)
	expire()
	if err := awaitRun(t, done); err == nil {
		t.Fatal("canceled operation must not commit even when handler returns nil")
	}
	// No Commit or PublishRecord mock expectations: neither call is allowed.
}

func TestShutdownDrainsBatchBeforeGraceExpires(t *testing.T) {
	source, _, handler, consumer := mocks(t)
	started := make(chan struct{})
	finish := make(chan struct{})
	grace, expire := context.WithCancel(context.Background())
	defer expire()
	record := msg(0, validBody)
	source.EXPECT().Poll(gomock.Any()).Return([]kafka.Record{record}, nil)
	handler.EXPECT().Execute(gomock.Any(), gomock.Any()).DoAndReturn(func(ctx context.Context, _ createcommand.Command) (createcommand.Result, error) {
		close(started)
		<-finish
		return createcommand.Result{}, ctx.Err()
	})
	source.EXPECT().Commit(gomock.Any(), record).DoAndReturn(func(ctx context.Context, _ kafka.Record) error {
		if err := ctx.Err(); err != nil {
			t.Errorf("commit canceled while grace still active: %v", err)
		}
		return nil
	})
	source.EXPECT().Release()
	source.EXPECT().Close()
	done := make(chan error, 1)
	go func() { done <- consumer.Run(context.Background()) }()
	select {
	case <-started:
	case <-time.After(2 * time.Second):
		t.Fatal("handler did not start")
	}
	consumer.Shutdown(grace)
	close(finish)
	if err := awaitRun(t, done); err != nil {
		t.Fatal(err)
	}
	expire() // Completed Run must have detached the AfterFunc callback.
	consumer.stateMu.Lock()
	watch := consumer.stopShutdownWatch
	consumer.stateMu.Unlock()
	if watch != nil {
		t.Fatal("shutdown callback retained after normal drain")
	}
}
