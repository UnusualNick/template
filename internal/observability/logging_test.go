package observability

import (
	"bytes"
	"context"
	"encoding/json"
	"log/slog"
	"strings"
	"testing"

	"go.opentelemetry.io/otel/trace"
)

func TestJSONLogHandlerTraceFields(t *testing.T) {
	sc := trace.NewSpanContext(trace.SpanContextConfig{
		TraceID: trace.TraceID{1, 2, 3}, SpanID: trace.SpanID{4, 5, 6},
	})
	validCtx := trace.ContextWithSpanContext(context.Background(), sc)
	for _, tc := range []struct {
		name                string
		ctx                 context.Context
		attrs               []slog.Attr
		wantTrace, wantSpan string
	}{
		{name: "no span", ctx: context.Background()},
		{name: "invalid span", ctx: trace.ContextWithSpanContext(context.Background(), trace.SpanContext{})},
		{name: "valid span", ctx: validCtx, wantTrace: sc.TraceID().String(), wantSpan: sc.SpanID().String()},
		{name: "explicit IDs", ctx: validCtx, attrs: []slog.Attr{slog.String("trace_id", "outer-trace"), slog.String("span_id", "outer-span")}, wantTrace: "outer-trace", wantSpan: "outer-span"},
		{name: "partial explicit ID", ctx: validCtx, attrs: []slog.Attr{slog.String("trace_id", "outer-trace")}, wantTrace: "outer-trace", wantSpan: sc.SpanID().String()},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var output bytes.Buffer
			logger := slog.New(NewJSONLogHandler(&output, nil))
			logger.LogAttrs(tc.ctx, slog.LevelInfo, "event", tc.attrs...)
			event := parseLogEvent(t, output.Bytes())
			if event["trace_id"] != tc.wantTrace || event["span_id"] != tc.wantSpan || event["level"] != "INFO" || event["msg"] != "event" || event["time"] == nil {
				t.Fatalf("unexpected log: %s", output.String())
			}
			if strings.Count(output.String(), `"trace_id":`) != 1 || strings.Count(output.String(), `"span_id":`) != 1 {
				t.Fatalf("duplicate trace fields: %s", output.String())
			}
		})
	}
}

func TestJSONLogHandlerWithAttrsAndGroups(t *testing.T) {
	var output bytes.Buffer
	base := slog.New(NewJSONLogHandler(&output, nil)).With("service", ServiceName())
	logger := base.WithGroup("request").With("method", "example-method").With("path", "/trips").WithGroup("detail").With("status", 200)
	logger.InfoContext(context.Background(), "grouped", "trace_id", "nested", "count", 3)
	event := parseLogEvent(t, output.Bytes())
	if event["trace_id"] != "" || event["span_id"] != "" || event["service"] != ServiceName() {
		t.Fatalf("missing top-level fields: %s", output.String())
	}
	request, ok := event["request"].(map[string]any)
	if !ok || request["method"] != "example-method" || request["path"] != "/trips" {
		t.Fatalf("incorrect request group: %s", output.String())
	}
	detail, ok := request["detail"].(map[string]any)
	if !ok || detail["status"] != float64(200) || detail["trace_id"] != "nested" || detail["count"] != float64(3) {
		t.Fatalf("incorrect nested group: %s", output.String())
	}
	if strings.Count(output.String(), `"request":`) != 1 || strings.Count(output.String(), `"detail":`) != 1 || strings.Count(output.String(), `"span_id":`) != 1 {
		t.Fatalf("duplicate JSON keys: %s", output.String())
	}
}

func TestJSONLogHandlerExplicitBoundIDs(t *testing.T) {
	var output bytes.Buffer
	logger := slog.New(NewJSONLogHandler(&output, nil)).With("trace_id", "bound-trace", "span_id", "bound-span")
	logger.Info("event")
	event := parseLogEvent(t, output.Bytes())
	if event["trace_id"] != "bound-trace" || event["span_id"] != "bound-span" || strings.Count(output.String(), `"trace_id":`) != 1 || strings.Count(output.String(), `"span_id":`) != 1 {
		t.Fatalf("explicit bound fields lost or duplicated: %s", output.String())
	}
}

func parseLogEvent(t *testing.T, data []byte) map[string]any {
	t.Helper()
	var event map[string]any
	if err := json.Unmarshal(data, &event); err != nil {
		t.Fatalf("invalid JSON log %q: %v", data, err)
	}
	return event
}
