package config

import (
	"fmt"
	"log/slog"
	"os"
	"strconv"
	"strings"
	"time"
)

type Config struct {
	GRPCAddr              string
	HTTPAddr              string
	HTTPReadTimeout       time.Duration
	HTTPReadHeaderTimeout time.Duration
	HTTPWriteTimeout      time.Duration
	HTTPIdleTimeout       time.Duration
	LogLevel              slog.Level
	ShutdownTimeout       time.Duration

	DatabaseURL             string
	DatabaseMaxConns        int32
	DatabaseMinConns        int32
	DatabaseMaxConnLifetime time.Duration
	DatabaseConnectTimeout  time.Duration
	DatabaseQueryTimeout    time.Duration

	PositionCheckInterval time.Duration
	PositionStaleAfter    time.Duration
	PositionWorkers       int
	PositionQueueSize     int
	PositionStreamBuffer  int
	PushGRPCAddr          string
	PushRequestTimeout    time.Duration

	BrokerBrokers        []string
	BrokerRequestTimeout time.Duration
	TripEventsTopic      string
	TripCommandsTopic    string
	TripCommandsDLQTopic string
	ConsumerGroup        string
}

func Load() (Config, error) {
	var cfg Config
	var err error

	if cfg.HTTPAddr, err = required("HTTP_ADDR"); err != nil {
		return Config{}, err
	}
	if cfg.GRPCAddr, err = required("GRPC_ADDR"); err != nil {
		return Config{}, err
	}
	if cfg.HTTPReadTimeout, err = duration("HTTP_READ_TIMEOUT"); err != nil {
		return Config{}, err
	}
	if cfg.HTTPReadHeaderTimeout, err = duration("HTTP_READ_HEADER_TIMEOUT"); err != nil {
		return Config{}, err
	}
	if cfg.HTTPWriteTimeout, err = duration("HTTP_WRITE_TIMEOUT"); err != nil {
		return Config{}, err
	}
	if cfg.HTTPIdleTimeout, err = duration("HTTP_IDLE_TIMEOUT"); err != nil {
		return Config{}, err
	}
	if cfg.LogLevel, err = logLevel("LOG_LEVEL"); err != nil {
		return Config{}, err
	}
	if cfg.ShutdownTimeout, err = duration("SHUTDOWN_TIMEOUT"); err != nil {
		return Config{}, err
	}
	if cfg.DatabaseURL, err = required("DATABASE_URL"); err != nil {
		return Config{}, err
	}
	if cfg.DatabaseMaxConns, err = positiveInt32("DATABASE_MAX_CONNS"); err != nil {
		return Config{}, err
	}
	if cfg.DatabaseMinConns, err = nonNegativeInt32("DATABASE_MIN_CONNS"); err != nil {
		return Config{}, err
	}
	if cfg.DatabaseMinConns > cfg.DatabaseMaxConns {
		return Config{}, fmt.Errorf("DATABASE_MIN_CONNS must not exceed DATABASE_MAX_CONNS")
	}
	if cfg.DatabaseMaxConnLifetime, err = duration("DATABASE_MAX_CONN_LIFETIME"); err != nil {
		return Config{}, err
	}
	if cfg.DatabaseConnectTimeout, err = duration("DATABASE_CONNECT_TIMEOUT"); err != nil {
		return Config{}, err
	}
	if cfg.DatabaseQueryTimeout, err = duration("DATABASE_QUERY_TIMEOUT"); err != nil {
		return Config{}, err
	}
	if cfg.PositionCheckInterval, err = duration("POSITION_CHECK_INTERVAL"); err != nil {
		return Config{}, err
	}
	if cfg.PositionStaleAfter, err = duration("POSITION_STALE_AFTER"); err != nil {
		return Config{}, err
	}
	var workers int32
	if workers, err = positiveInt32("POSITION_WORKERS"); err != nil {
		return Config{}, err
	}
	cfg.PositionWorkers = int(workers)
	var queueSize int32
	if queueSize, err = positiveInt32("POSITION_QUEUE_SIZE"); err != nil {
		return Config{}, err
	}
	cfg.PositionQueueSize = int(queueSize)
	var streamBuffer int32
	if streamBuffer, err = positiveInt32("POSITION_STREAM_BUFFER_SIZE"); err != nil {
		return Config{}, err
	}
	cfg.PositionStreamBuffer = int(streamBuffer)
	if cfg.PushGRPCAddr, err = required("PUSH_GRPC_ADDR"); err != nil {
		return Config{}, err
	}
	if cfg.PushRequestTimeout, err = duration("PUSH_REQUEST_TIMEOUT"); err != nil {
		return Config{}, err
	}
	if cfg.BrokerBrokers, err = brokers("BROKER_BROKERS"); err != nil {
		return Config{}, err
	}
	if cfg.BrokerRequestTimeout, err = duration("BROKER_REQUEST_TIMEOUT"); err != nil {
		return Config{}, err
	}
	if cfg.TripEventsTopic, err = required("TRIP_EVENTS_TOPIC"); err != nil {
		return Config{}, err
	}
	if cfg.TripCommandsTopic, err = required("TRIP_COMMANDS_TOPIC"); err != nil {
		return Config{}, err
	}
	if cfg.TripCommandsDLQTopic, err = required("TRIP_COMMANDS_DLQ_TOPIC"); err != nil {
		return Config{}, err
	}
	if cfg.ConsumerGroup, err = required("CONSUMER_GROUP"); err != nil {
		return Config{}, err
	}

	return cfg, nil
}

func required(name string) (string, error) {
	value, ok := os.LookupEnv(name)
	if !ok || value == "" {
		return "", fmt.Errorf("%s is required", name)
	}
	return value, nil
}

func brokers(name string) ([]string, error) {
	value, err := required(name)
	if err != nil {
		return nil, err
	}
	parts := strings.Split(value, ",")
	for i := range parts {
		parts[i] = strings.TrimSpace(parts[i])
		if parts[i] == "" {
			return nil, fmt.Errorf("%s must contain non-empty broker addresses", name)
		}
	}
	return parts, nil
}

func duration(name string) (time.Duration, error) {
	value, err := required(name)
	if err != nil {
		return 0, err
	}
	d, err := time.ParseDuration(value)
	if err != nil || d <= 0 {
		return 0, fmt.Errorf("%s must be a positive duration", name)
	}
	return d, nil
}

func positiveInt32(name string) (int32, error) {
	value, err := nonNegativeInt32(name)
	if err != nil {
		return 0, err
	}
	if value == 0 {
		return 0, fmt.Errorf("%s must be positive", name)
	}
	return value, nil
}

func nonNegativeInt32(name string) (int32, error) {
	value, err := required(name)
	if err != nil {
		return 0, err
	}
	n, err := strconv.ParseInt(value, 10, 32)
	if err != nil || n < 0 {
		return 0, fmt.Errorf("%s must be a non-negative integer", name)
	}
	return int32(n), nil
}

func logLevel(name string) (slog.Level, error) {
	value, err := required(name)
	if err != nil {
		return 0, err
	}
	var level slog.Level
	if err := level.UnmarshalText([]byte(value)); err != nil {
		return 0, fmt.Errorf("%s: %w", name, err)
	}
	return level, nil
}
