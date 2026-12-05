package tripcommands

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"go.uber.org/mock/gomock"

	"github.com/UnusualNick/template/internal/domain"
	"github.com/UnusualNick/template/internal/infra/kafka"
	"github.com/UnusualNick/template/internal/usecase/trip/createcommand"
)

const (
	dlqReasonHeader = "dlq.reason"
	validBody       = `{"command_id":"3a7c1e55-2f90-4b6d-9a11-6d4e0f2b8c73","user_id":"5cb72c04-7650-45c9-a79b-bcdba0631e0c","driver_id":"8860b315-ec86-42eb-a17c-7c163d721ff5","start_point":{"latitude":59.9398,"longitude":30.3146},"end_point":{"latitude":59.929,"longitude":30.3626},"price":1450,"issued_at":"2026-08-24T12:00:00Z","future_field":"ignored"}`
	driverKey       = "8860b315-ec86-42eb-a17c-7c163d721ff5"
)

func msg(offset int64, value string) kafka.Record {
	return kafka.Record{Topic: kafka.CommandsTopic, Partition: 2, Offset: offset, HighWatermark: offset + 1, Key: []byte(driverKey), Value: []byte(value), Headers: []kafka.Header{{Key: "content-type", Value: []byte("application/json")}}}
}

func mocks(t *testing.T) (*MockSource, *MockPublisher, *MockCommandHandler, *Consumer) {
	t.Helper()
	ctrl := gomock.NewController(t)
	source := NewMockSource(ctrl)
	writer := NewMockPublisher(ctrl)
	handler := NewMockCommandHandler(ctrl)
	return source, writer, handler, New(source, writer, handler, nil, nil)
}

func TestValidDuplicateMalformedAndNextRecord(t *testing.T) {
	source, writer, handler, c := mocks(t)
	c.now = func() time.Time { return time.Date(2026, 8, 24, 12, 30, 0, 0, time.UTC) }
	bad := msg(2, `{"command_id":`)
	valid := []kafka.Record{msg(0, validBody), msg(1, validBody), bad, msg(3, validBody)}
	var dlq kafka.Record
	handler.EXPECT().Execute(gomock.Any(), gomock.Any()).Return(createcommand.Result{}, nil)
	handler.EXPECT().Execute(gomock.Any(), gomock.Any()).Return(createcommand.Result{Duplicate: true}, nil)
	writer.EXPECT().PublishRecord(gomock.Any(), gomock.Any()).DoAndReturn(func(_ context.Context, r kafka.Record) error { dlq = r; return nil })
	handler.EXPECT().Execute(gomock.Any(), gomock.Any()).Return(createcommand.Result{Duplicate: true}, nil)
	for _, r := range valid {
		source.EXPECT().Commit(gomock.Any(), r).Return(nil)
		if err := c.Process(context.Background(), r); err != nil {
			t.Fatal(err)
		}
	}
	if dlq.Topic != kafka.DLQTopic || string(dlq.Key) != string(bad.Key) || string(dlq.Value) != string(bad.Value) {
		t.Fatal("DLQ did not preserve original bytes")
	}
	headers := map[string]string{}
	for _, header := range dlq.Headers {
		headers[header.Key] = string(header.Value)
	}
	for k, want := range map[string]string{"content-type": "application/json", dlqReasonHeader: malformedJSONReason, "dlq.error": "invalid JSON command", "dlq.original_topic": kafka.CommandsTopic, "dlq.original_partition": "2", "dlq.original_offset": "2", "dlq.occurred_at": "2026-08-24T12:30:00Z"} {
		if headers[k] != want {
			t.Errorf("header %q = %q, want %q", k, headers[k], want)
		}
	}
}

func TestInvalidFieldsAndHandlerFailureToDLQ(t *testing.T) {
	cases := []struct{ name, body, key, reason string }{
		{"uuid", `{"command_id":"oops"}`, driverKey, invalidCommandReason},
		{"coordinates", `{"command_id":"3a7c1e55-2f90-4b6d-9a11-6d4e0f2b8c73","user_id":"5cb72c04-7650-45c9-a79b-bcdba0631e0c","driver_id":"8860b315-ec86-42eb-a17c-7c163d721ff5","start_point":{"latitude":91},"end_point":{"longitude":0},"issued_at":"2026-08-24T12:00:00Z"}`, driverKey, invalidCommandReason},
		{"wrong key", validBody, "wrong-key", invalidCommandReason},
		{"wrong price type", strings.Replace(validBody, `"price":1450`, `"price":"1450"`, 1), driverKey, malformedJSONReason},
		{"wrong coordinate type", strings.Replace(validBody, `"longitude":30.3146`, `"longitude":"30.3146"`, 1), driverKey, malformedJSONReason},
		{"wrong point type", strings.Replace(validBody, `"start_point":{"latitude":59.9398,"longitude":30.3146}`, `"start_point":[]`, 1), driverKey, malformedJSONReason},
		{"handler", validBody, driverKey, "handler_error"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			source, writer, handler, c := mocks(t)
			r := msg(17, tc.body)
			r.Key = []byte(tc.key)
			if tc.name == "handler" {
				handler.EXPECT().Execute(gomock.Any(), gomock.Any()).Return(createcommand.Result{}, errors.New("private identity data"))
			}
			writer.EXPECT().PublishRecord(gomock.Any(), gomock.Any()).DoAndReturn(func(_ context.Context, dlq kafka.Record) error {
				if dlq.Topic != kafka.DLQTopic || string(dlq.Key) != tc.key || string(dlq.Value) != tc.body {
					t.Error("DLQ did not preserve original record")
				}
				reason := ""
				for _, header := range dlq.Headers {
					if header.Key == dlqReasonHeader {
						reason = string(header.Value)
					}
					if header.Key == "dlq.error" && string(header.Value) == "private identity data" {
						t.Error("handler error leaked to DLQ")
					}
				}
				if reason != tc.reason {
					t.Errorf("reason = %q, want %q", reason, tc.reason)
				}
				return nil
			})
			source.EXPECT().Commit(gomock.Any(), r).Return(nil)
			if err := c.Process(context.Background(), r); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestMissingAndNullRequiredNumbersGoToDLQThenProcessNext(t *testing.T) {
	cases := []struct {
		name, before, after string
	}{
		{"missing price", `,"price":1450`, ""},
		{"null price", `"price":1450`, `"price":null`},
		{"missing start latitude", `"latitude":59.9398,`, ""},
		{"null start latitude", `"latitude":59.9398`, `"latitude":null`},
		{"missing start longitude", `,"longitude":30.3146`, ""},
		{"null start longitude", `"longitude":30.3146`, `"longitude":null`},
		{"missing end latitude", `"latitude":59.929,`, ""},
		{"null end latitude", `"latitude":59.929`, `"latitude":null`},
		{"missing end longitude", `,"longitude":30.3626`, ""},
		{"null end longitude", `"longitude":30.3626`, `"longitude":null`},
		{"null start point", `"start_point":{"latitude":59.9398,"longitude":30.3146}`, `"start_point":null`},
		{"null end point", `"end_point":{"latitude":59.929,"longitude":30.3626}`, `"end_point":null`},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			body := strings.Replace(validBody, tc.before, tc.after, 1)
			if body == validBody {
				t.Fatal("test did not change command body")
			}
			bad, next := msg(20, body), msg(21, validBody)
			source, writer, handler, consumer := mocks(t)
			gomock.InOrder(
				writer.EXPECT().PublishRecord(gomock.Any(), gomock.Any()).DoAndReturn(func(_ context.Context, dlq kafka.Record) error {
					if dlq.Topic != kafka.DLQTopic || string(dlq.Value) != body || string(dlq.Key) != driverKey {
						t.Errorf("DLQ record = %+v", dlq)
					}
					var reason string
					for _, header := range dlq.Headers {
						if header.Key == dlqReasonHeader {
							reason = string(header.Value)
						}
					}
					if reason != invalidCommandReason {
						t.Errorf("DLQ reason = %q, want %q", reason, invalidCommandReason)
					}
					return nil
				}),
				source.EXPECT().Commit(gomock.Any(), bad).Return(nil),
				handler.EXPECT().Execute(gomock.Any(), gomock.Any()).Return(createcommand.Result{}, nil),
				source.EXPECT().Commit(gomock.Any(), next).Return(nil),
			)
			for _, record := range []kafka.Record{bad, next} {
				if err := consumer.Process(context.Background(), record); err != nil {
					t.Fatal(err)
				}
			}
		})
	}
}

func TestExplicitZeroNumbersAndOptionalFields(t *testing.T) {
	body := strings.ReplaceAll(validBody, `"latitude":59.9398,"longitude":30.3146`, `"latitude":0,"longitude":0,"altitude":null`)
	body = strings.ReplaceAll(body, `"latitude":59.929,"longitude":30.3626`, `"latitude":0,"longitude":0,"altitude":123`)
	body = strings.Replace(body, `"price":1450`, `"price":0`, 1)
	body = strings.Replace(body, `"issued_at":"2026-08-24T12:00:00Z"`, `"issued_at":"2026-08-24T12:00:00+00:00"`, 1)
	for _, id := range []string{"3a7c1e55-2f90-4b6d-9a11-6d4e0f2b8c73", "5cb72c04-7650-45c9-a79b-bcdba0631e0c", driverKey} {
		body = strings.Replace(body, id, strings.ToUpper(id), 1)
	}
	record := msg(22, body)
	record.Key = []byte(strings.ToUpper(driverKey))
	source, _, handler, consumer := mocks(t)
	handler.EXPECT().Execute(gomock.Any(), gomock.Any()).DoAndReturn(func(_ context.Context, command createcommand.Command) (createcommand.Result, error) {
		if command.Price != 0 || command.StartPoint != (domain.Coordinates{}) || command.EndPoint != (domain.Coordinates{}) || command.IssuedAt.Location() != time.UTC {
			t.Errorf("parsed zero-valued command = %+v", command)
		}
		return createcommand.Result{}, nil
	})
	source.EXPECT().Commit(gomock.Any(), record).Return(nil)
	if err := consumer.Process(context.Background(), record); err != nil {
		t.Fatal(err)
	}
}

func TestFailedDLQNeverCommits(t *testing.T) {
	source, writer, _, c := mocks(t)
	_ = source
	writer.EXPECT().PublishRecord(gomock.Any(), gomock.Any()).Return(errors.New("broker unavailable"))
	if err := c.Process(context.Background(), msg(0, "invalid")); err == nil {
		t.Fatal("expected DLQ error")
	}
}

func TestCommitFailureDoesNotSkipPartition(t *testing.T) {
	source, _, handler, c := mocks(t)
	handler.EXPECT().Execute(gomock.Any(), gomock.Any()).Return(createcommand.Result{}, nil)
	source.EXPECT().Commit(gomock.Any(), msg(0, validBody)).Return(errors.New("commit failed"))
	if err := c.processBatch(context.Background(), []kafka.Record{msg(0, validBody), msg(1, validBody)}); err == nil {
		t.Fatal("expected commit error")
	}
}

func TestValidationSameAsCreateTrip(t *testing.T) {
	command, reason, _ := parseCommand(msg(0, validBody))
	if reason != "" {
		t.Fatal(reason)
	}
	if err := (domain.CreateTrip{UserID: command.UserID, DriverID: command.DriverID, StartPoint: command.StartPoint, EndPoint: command.EndPoint, Price: command.Price}).Validate(); err != nil {
		t.Fatal(err)
	}
}
