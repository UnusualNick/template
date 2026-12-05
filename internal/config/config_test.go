package config

import (
	"testing"
	"time"
)

func TestLoad(t *testing.T) {
	setValidEnvironment(t)

	cfg, err := Load()
	if err != nil {
		t.Fatalf("Load() error = %v", err)
	}
	if cfg.HTTPAddr != ":8080" || cfg.GRPCAddr != ":9091" {
		t.Fatalf("server addresses = %q, %q", cfg.HTTPAddr, cfg.GRPCAddr)
	}
	if cfg.DatabaseMaxConns != 10 || cfg.DatabaseMinConns != 2 {
		t.Fatalf("pool size = %d/%d", cfg.DatabaseMinConns, cfg.DatabaseMaxConns)
	}
	if cfg.DatabaseQueryTimeout != 3*time.Second {
		t.Fatalf("DatabaseQueryTimeout = %s", cfg.DatabaseQueryTimeout)
	}
	if cfg.PositionCheckInterval != 30*time.Second || cfg.PositionStaleAfter != time.Minute || cfg.PositionWorkers != 4 || cfg.PositionQueueSize != 100 || cfg.PositionStreamBuffer != 64 {
		t.Fatalf("position settings = %#v", cfg)
	}
	if cfg.PushGRPCAddr != "localhost:9095" || cfg.PushRequestTimeout != time.Second {
		t.Fatalf("push settings = %#v", cfg)
	}
	if len(cfg.BrokerBrokers) != 2 || cfg.BrokerBrokers[0] != "localhost:19092" || cfg.BrokerBrokers[1] != "localhost:19093" || cfg.BrokerRequestTimeout != 5*time.Second {
		t.Fatalf("broker settings = %#v", cfg)
	}
	if cfg.TripEventsTopic != "trip.events.v1" || cfg.TripCommandsTopic != "trip.commands.v1" || cfg.TripCommandsDLQTopic != "trip.commands.v1.dlq" || cfg.ConsumerGroup != "trip-service" {
		t.Fatalf("messaging topics = %#v", cfg)
	}
}

func TestLoadRejectsMissingRequiredValue(t *testing.T) {
	setValidEnvironment(t)
	t.Setenv("DATABASE_URL", "")

	if _, err := Load(); err == nil {
		t.Fatal("Load() succeeded with empty DATABASE_URL")
	}
}

func TestLoadRejectsInvalidPoolRange(t *testing.T) {
	setValidEnvironment(t)
	t.Setenv("DATABASE_MIN_CONNS", "11")

	if _, err := Load(); err == nil {
		t.Fatal("Load() succeeded with min conns greater than max conns")
	}
}

func TestLoadRejectsInvalidPositionSettings(t *testing.T) {
	for _, tc := range []struct {
		name, value string
	}{
		{"POSITION_CHECK_INTERVAL", "0s"},
		{"POSITION_STALE_AFTER", "never"},
		{"POSITION_WORKERS", "0"},
		{"POSITION_QUEUE_SIZE", "-1"},
		{"POSITION_STREAM_BUFFER_SIZE", "0"},
		{"GRPC_ADDR", ""},
		{"PUSH_GRPC_ADDR", ""},
		{"PUSH_REQUEST_TIMEOUT", "0s"},
		{"BROKER_BROKERS", ",localhost:19092"},
		{"BROKER_REQUEST_TIMEOUT", "0s"},
		{"TRIP_EVENTS_TOPIC", ""},
		{"TRIP_COMMANDS_TOPIC", ""},
		{"TRIP_COMMANDS_DLQ_TOPIC", ""},
		{"CONSUMER_GROUP", ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			setValidEnvironment(t)
			t.Setenv(tc.name, tc.value)
			if _, err := Load(); err == nil {
				t.Fatalf("Load() succeeded with %s=%q", tc.name, tc.value)
			}
		})
	}
}

func setValidEnvironment(t *testing.T) {
	t.Helper()
	values := map[string]string{
		"GRPC_ADDR":                   ":9091",
		"HTTP_ADDR":                   ":8080",
		"HTTP_READ_TIMEOUT":           "10s",
		"HTTP_READ_HEADER_TIMEOUT":    "5s",
		"HTTP_WRITE_TIMEOUT":          "15s",
		"HTTP_IDLE_TIMEOUT":           "60s",
		"LOG_LEVEL":                   "info",
		"SHUTDOWN_TIMEOUT":            "10s",
		"DATABASE_URL":                "postgres://localhost/tripgo",
		"DATABASE_MAX_CONNS":          "10",
		"DATABASE_MIN_CONNS":          "2",
		"DATABASE_MAX_CONN_LIFETIME":  "30m",
		"DATABASE_CONNECT_TIMEOUT":    "5s",
		"DATABASE_QUERY_TIMEOUT":      "3s",
		"POSITION_CHECK_INTERVAL":     "30s",
		"POSITION_STALE_AFTER":        "60s",
		"POSITION_WORKERS":            "4",
		"POSITION_QUEUE_SIZE":         "100",
		"POSITION_STREAM_BUFFER_SIZE": "64",
		"PUSH_GRPC_ADDR":              "localhost:9095",
		"PUSH_REQUEST_TIMEOUT":        "1s",
		"BROKER_BROKERS":              "localhost:19092, localhost:19093",
		"BROKER_REQUEST_TIMEOUT":      "5s",
		"TRIP_EVENTS_TOPIC":           "trip.events.v1",
		"TRIP_COMMANDS_TOPIC":         "trip.commands.v1",
		"TRIP_COMMANDS_DLQ_TOPIC":     "trip.commands.v1.dlq",
		"CONSUMER_GROUP":              "trip-service",
	}
	for name, value := range values {
		t.Setenv(name, value)
	}
}
