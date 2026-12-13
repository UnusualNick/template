package main

import (
	"context"
	"encoding/json"
	"log/slog"
	"os"
	"os/exec"
	"strings"
	"testing"
)

func TestServiceLoggerUsesConfiguredLevel(t *testing.T) {
	logger := newServiceLogger(slog.LevelDebug)
	if !logger.Enabled(context.Background(), slog.LevelDebug) {
		t.Fatal("configured debug level was not applied")
	}
	if newServiceLogger(slog.LevelWarn).Enabled(context.Background(), slog.LevelInfo) {
		t.Fatal("configured warning level was not applied")
	}
}

func TestStartupFailureHasStructuredServiceLog(t *testing.T) {
	if os.Getenv("TRIPGO_STARTUP_TEST") == "1" {
		main()
		return
	}

	for _, name := range []string{"trip-service", "journey-api"} {
		t.Run(name, func(t *testing.T) {
			cmd := exec.Command(os.Args[0], "-test.run=^TestStartupFailureHasStructuredServiceLog$") //nolint:gosec // Execute this test binary to inspect its startup log.
			cmd.Env = append(os.Environ(), "TRIPGO_STARTUP_TEST=1", "HTTP_ADDR=", "OTEL_SERVICE_NAME="+name)
			output, err := cmd.CombinedOutput()
			if err == nil {
				t.Fatalf("process unexpectedly succeeded: %s", output)
			}

			var event map[string]any
			if err := json.Unmarshal(output, &event); err != nil {
				t.Fatalf("startup log is not JSON: %q: %v", output, err)
			}
			errorMessage, ok := event["error"].(string)
			if event["service"] != name || event["msg"] != "trip-service exited" ||
				event["trace_id"] != "" || event["span_id"] != "" ||
				event["level"] != "ERROR" || event["time"] == nil ||
				!ok || !strings.Contains(errorMessage, "HTTP_ADDR is required") {
				t.Fatalf("unexpected startup log: %s", output)
			}
		})
	}
}
