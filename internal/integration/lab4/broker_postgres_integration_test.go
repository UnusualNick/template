//go:build integration

// Package lab4 verifies the real LR4 command path against disposable dependencies.
package lab4

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"

	"github.com/UnusualNick/template/internal/consumer/tripcommands"
	"github.com/UnusualNick/template/internal/infra/kafka"
	"github.com/UnusualNick/template/internal/storage/postgres"
	"github.com/UnusualNick/template/internal/usecase/trip/create"
	"github.com/UnusualNick/template/internal/usecase/trip/createcommand"
)

// Run only with a disposable, already migrated PostgreSQL database and isolated
// broker: LAB4_TEST_DATABASE_URL and LAB4_TEST_BROKER_BROKERS. Never use the
// course environment's DATABASE_URL or BROKER_BROKERS. The test only deletes
// its own generated rows and topics; migrations/00001 through 00005 must have
// been applied to the disposable database before running.
func TestBrokerCommandCreatesTripInPostgres(t *testing.T) {
	databaseURL, brokers := os.Getenv("LAB4_TEST_DATABASE_URL"), os.Getenv("LAB4_TEST_BROKER_BROKERS")
	if databaseURL == "" || brokers == "" {
		t.Skip("requires disposable LAB4_TEST_DATABASE_URL and LAB4_TEST_BROKER_BROKERS")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()
	pool, err := pgxpool.New(ctx, databaseURL)
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	if err := pool.Ping(ctx); err != nil {
		t.Fatalf("connect disposable PostgreSQL: %v", err)
	}
	var table string
	if err := pool.QueryRow(ctx, "SELECT COALESCE(to_regclass('processed_commands')::text, '')").Scan(&table); err != nil || table == "" {
		t.Fatalf("apply migrations/00001 through 00005 to disposable database first: table=%q, err=%v", table, err)
	}

	addresses := strings.Split(brokers, ",")
	admin, err := kafka.NewClient(addresses)
	if err != nil {
		t.Fatal(err)
	}
	defer admin.Close()
	suffix := strings.ReplaceAll(uuid.NewString(), "-", "")
	commandTopic, dlqTopic, group := "lab4.commands."+suffix, "lab4.dlq."+suffix, "lab4.group."+suffix
	createTopics(t, ctx, admin, commandTopic, dlqTopic)
	defer func() {
		cleanupCtx, cleanupCancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cleanupCancel()
		request := kmsg.NewPtrDeleteTopicsRequest()
		request.TopicNames = []string{commandTopic, dlqTopic}
		if _, cleanupErr := admin.Request(cleanupCtx, request); cleanupErr != nil {
			t.Errorf("delete generated topics: %v", cleanupErr)
		}
	}()

	firstDriver, nextDriver := uuid.New(), uuid.New()
	defer func() {
		cleanupCtx, cleanupCancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cleanupCancel()
		for _, driver := range []uuid.UUID{firstDriver, nextDriver} {
			if _, cleanupErr := pool.Exec(cleanupCtx, "DELETE FROM trips WHERE driver_id = $1", driver); cleanupErr != nil {
				t.Errorf("delete generated trip and cascade inbox/history: %v", cleanupErr)
			}
		}
	}()

	writerClient, err := kafka.NewClient(addresses)
	if err != nil {
		t.Fatal(err)
	}
	defer writerClient.Close()
	writer := &kafka.Writer{Client: writerClient}
	reader, err := kafka.NewReader(addresses, commandTopic, group, kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()))
	if err != nil {
		t.Fatal(err)
	}
	manager := postgres.NewTxManager(pool)
	tripRepo := postgres.NewTripRepository(manager, 5*time.Second)
	inbox := postgres.NewProcessedCommandsRepository(manager, 5*time.Second)
	handler := createcommand.New(create.New(tripRepo, manager, nil, nil, nil), inbox, manager)
	consumer := tripcommands.New(reader, writer, handler, nil, slog.New(slog.NewTextHandler(&bytes.Buffer{}, nil)),
		tripcommands.WithDLQTopic(dlqTopic), tripcommands.WithWorkers(1))
	runCtx, stop := context.WithCancel(ctx)
	finished := make(chan error, 1)
	go func() { finished <- consumer.Run(runCtx) }()
	defer func() {
		stop()
		consumer.Close()
		select {
		case runErr := <-finished:
			if runErr != nil {
				t.Errorf("consumer run: %v", runErr)
			}
		case <-time.After(5 * time.Second):
			t.Error("consumer did not stop after cancellation")
		}
	}()

	commandID := uuid.New()
	valid := commandValue(t, commandID, uuid.New(), firstDriver)
	publish(t, ctx, writer, commandTopic, firstDriver.String(), valid)
	waitForOffset(t, ctx, admin, group, commandTopic, 1)
	assertRows(t, ctx, pool, firstDriver, commandID)

	// A second delivery of exactly the same ID commits but creates no new trip.
	publish(t, ctx, writer, commandTopic, firstDriver.String(), valid)
	waitForOffset(t, ctx, admin, group, commandTopic, 2)
	assertRows(t, ctx, pool, firstDriver, commandID)

	bad := []byte(`{"command_id":`)
	publish(t, ctx, writer, commandTopic, firstDriver.String(), bad)
	waitForOffset(t, ctx, admin, group, commandTopic, 3)
	assertDLQ(t, ctx, addresses, dlqTopic, commandTopic, firstDriver.String(), bad)
	assertRows(t, ctx, pool, firstDriver, commandID)

	// A malformed record must not block the next offset in the same partition.
	nextCommand := uuid.New()
	publish(t, ctx, writer, commandTopic, nextDriver.String(), commandValue(t, nextCommand, uuid.New(), nextDriver))
	waitForOffset(t, ctx, admin, group, commandTopic, 4)
	assertRows(t, ctx, pool, nextDriver, nextCommand)
	t.Log("real Kafka fetch/produce, manually committed offsets 1..4, PostgreSQL inbox and trips, DLQ verified")
}

func createTopics(t *testing.T, ctx context.Context, admin *kgo.Client, names ...string) {
	t.Helper()
	request := kmsg.NewPtrCreateTopicsRequest()
	for _, name := range names {
		request.Topics = append(request.Topics, kmsg.CreateTopicsRequestTopic{Topic: name, NumPartitions: 1, ReplicationFactor: 1})
	}
	response, err := admin.Request(ctx, request)
	if err != nil {
		t.Fatalf("create dedicated test topics: %v", err)
	}
	for _, topic := range response.(*kmsg.CreateTopicsResponse).Topics {
		if topic.ErrorCode != 0 {
			t.Fatalf("create topic %s: broker error %d", topic.Topic, topic.ErrorCode)
		}
	}
}

func commandValue(t *testing.T, commandID, userID, driverID uuid.UUID) []byte {
	t.Helper()
	value, err := json.Marshal(map[string]any{
		"command_id": commandID, "user_id": userID, "driver_id": driverID,
		"start_point": map[string]float64{"latitude": 59.9398, "longitude": 30.3146},
		"end_point":   map[string]float64{"latitude": 59.929, "longitude": 30.3626},
		"price":       1450, "issued_at": time.Now().UTC().Format(time.RFC3339),
	})
	if err != nil {
		t.Fatal(err)
	}
	return value
}

func publish(t *testing.T, ctx context.Context, writer *kafka.Writer, topic, key string, value []byte) {
	t.Helper()
	if err := writer.PublishRecord(ctx, kafka.Record{
		Topic: topic, Key: []byte(key), Value: value,
		Headers: []kafka.Header{{Key: "content-type", Value: []byte("application/json")}},
	}); err != nil {
		t.Fatalf("publish command: %v", err)
	}
}

func waitForOffset(t *testing.T, ctx context.Context, admin *kgo.Client, group, topic string, want int64) {
	t.Helper()
	for ctx.Err() == nil {
		request := kmsg.NewPtrOffsetFetchRequest()
		request.Group = group
		request.Topics = []kmsg.OffsetFetchRequestTopic{{Topic: topic, Partitions: []int32{0}}}
		response, err := admin.Request(ctx, request)
		if err != nil {
			t.Fatalf("fetch committed group offset: %v", err)
		}
		fetch := response.(*kmsg.OffsetFetchResponse)
		if fetch.ErrorCode != 0 {
			t.Fatalf("fetch group offset: broker error %d", fetch.ErrorCode)
		}
		for _, entry := range fetch.Topics {
			for _, partition := range entry.Partitions {
				if partition.ErrorCode != 0 {
					t.Fatalf("fetch committed offset: broker error %d", partition.ErrorCode)
				}
				if partition.Offset == want {
					return
				}
				if partition.Offset > want {
					t.Fatalf("committed offset %d passed expected offset %d", partition.Offset, want)
				}
			}
		}
		select {
		case <-ctx.Done():
		case <-time.After(50 * time.Millisecond):
		}
	}
	t.Fatalf("committed offset %d not observed before deadline: %v", want, ctx.Err())
}

func assertRows(t *testing.T, ctx context.Context, pool *pgxpool.Pool, driver, command uuid.UUID) {
	t.Helper()
	var trips, inbox int
	if err := pool.QueryRow(ctx, "SELECT count(*) FROM trips WHERE driver_id = $1", driver).Scan(&trips); err != nil {
		t.Fatal(err)
	}
	if err := pool.QueryRow(ctx, "SELECT count(*) FROM processed_commands WHERE command_id = $1", command).Scan(&inbox); err != nil {
		t.Fatal(err)
	}
	if trips != 1 || inbox != 1 {
		t.Fatalf("driver trips=%d, command inbox=%d; want one each", trips, inbox)
	}
	var linkedDriver uuid.UUID
	if err := pool.QueryRow(ctx, "SELECT driver_id FROM trips WHERE id = (SELECT trip_id FROM processed_commands WHERE command_id = $1)", command).Scan(&linkedDriver); err != nil || linkedDriver != driver {
		t.Fatalf("inbox points to trip for driver %s (want %s): %v", linkedDriver, driver, err)
	}
}

func assertDLQ(t *testing.T, ctx context.Context, addresses []string, dlqTopic, originalTopic, key string, bad []byte) {
	t.Helper()
	client, err := kafka.NewClient(addresses, kgo.ConsumeTopics(dlqTopic), kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()))
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	for ctx.Err() == nil {
		fetches := client.PollFetches(ctx)
		for _, fetchErr := range fetches.Errors() {
			if !errors.Is(fetchErr.Err, context.DeadlineExceeded) {
				t.Fatalf("fetch DLQ: %v", fetchErr.Err)
			}
		}
		for _, record := range fetches.Records() {
			if string(record.Key) != key || !bytes.Equal(record.Value, bad) {
				t.Fatalf("DLQ changed original key/payload: key=%q, payload=%q", record.Key, record.Value)
			}
			headers := make(map[string]string, len(record.Headers))
			for _, header := range record.Headers {
				headers[header.Key] = string(header.Value)
			}
			for label, expected := range map[string]string{
				"content-type": "application/json", "dlq.reason": "malformed_json",
				"dlq.error": "invalid JSON command", "dlq.original_topic": originalTopic,
				"dlq.original_partition": "0", "dlq.original_offset": "2",
			} {
				if headers[label] != expected {
					t.Errorf("DLQ header %s=%q, want %q", label, headers[label], expected)
				}
			}
			if _, parseErr := time.Parse(time.RFC3339Nano, headers["dlq.occurred_at"]); parseErr != nil {
				t.Errorf("DLQ occurred_at: %v", parseErr)
			}
			return
		}
	}
	t.Fatal(fmt.Errorf("DLQ message not observed: %w", ctx.Err()))
}
