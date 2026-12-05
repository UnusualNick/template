package observability

import (
	"context"
	"io"
	"log/slog"

	"go.opentelemetry.io/otel/trace"
)

// NewJSONLogHandler adds trace IDs to every JSON log record, including records
// emitted without an active span. Explicit top-level IDs take precedence.
func NewJSONLogHandler(w io.Writer, opts *slog.HandlerOptions) slog.Handler {
	return &contextLogHandler{handler: slog.NewJSONHandler(w, opts)}
}

type contextLogHandler struct {
	handler slog.Handler
	attrs   []boundLogAttr // Bound attributes retain the group active at binding time.
	groups  []string       // Current group path for record attributes.
}

type boundLogAttr struct {
	attr   slog.Attr
	groups []string
}

func (h *contextLogHandler) Enabled(ctx context.Context, level slog.Level) bool {
	return h.handler.Enabled(ctx, level)
}

func (h *contextLogHandler) Handle(ctx context.Context, record slog.Record) error {
	traceID, spanID := "", ""
	if span := trace.SpanContextFromContext(ctx); span.IsValid() {
		traceID, spanID = span.TraceID().String(), span.SpanID().String()
	}

	// A handler may be shared across goroutines, and slog.Record.Clone is not
	// sufficient here: bound attributes must precede the record's attributes.
	out := slog.NewRecord(record.Time, record.Level, record.Message, record.PC)
	seenTrace, seenSpan := false, false
	for _, bound := range h.attrs {
		if len(bound.groups) != 0 {
			continue
		}
		if bound.attr.Key == "trace_id" {
			seenTrace = true
		}
		if bound.attr.Key == "span_id" {
			seenSpan = true
		}
	}
	if len(h.groups) == 0 {
		record.Attrs(func(attr slog.Attr) bool {
			if attr.Key == "trace_id" {
				seenTrace = true
			}
			if attr.Key == "span_id" {
				seenSpan = true
			}
			return true
		})
	}
	if !seenTrace {
		out.AddAttrs(slog.String("trace_id", traceID))
	}
	if !seenSpan {
		out.AddAttrs(slog.String("span_id", spanID))
	}
	bound := make([]boundLogAttr, len(h.attrs), len(h.attrs)+record.NumAttrs())
	copy(bound, h.attrs)
	record.Attrs(func(attr slog.Attr) bool {
		bound = append(bound, boundLogAttr{attr: attr, groups: h.groups})
		return true
	})
	out.AddAttrs(groupLogAttrs(bound, 0)...)
	return h.handler.Handle(ctx, out)
}

func (h *contextLogHandler) WithAttrs(attrs []slog.Attr) slog.Handler {
	if len(attrs) == 0 {
		return h
	}
	bound := make([]boundLogAttr, len(h.attrs), len(h.attrs)+len(attrs))
	copy(bound, h.attrs)
	for _, attr := range attrs {
		bound = append(bound, boundLogAttr{attr: attr, groups: h.groups})
	}
	return &contextLogHandler{handler: h.handler, attrs: bound, groups: h.groups}
}

func (h *contextLogHandler) WithGroup(name string) slog.Handler {
	if name == "" {
		return h
	}
	groups := make([]string, len(h.groups), len(h.groups)+1)
	copy(groups, h.groups)
	groups = append(groups, name)
	return &contextLogHandler{handler: h.handler, attrs: h.attrs, groups: groups}
}

// groupLogAttrs coalesces attributes at the same group path into a single
// JSON object, instead of emitting the same group key once for each attribute.
func groupLogAttrs(bound []boundLogAttr, depth int) []slog.Attr {
	var attrs []slog.Attr
	for i := 0; i < len(bound); {
		if len(bound[i].groups) == depth {
			attrs = append(attrs, bound[i].attr)
			i++
			continue
		}
		name := bound[i].groups[depth]
		end := i + 1
		for end < len(bound) && len(bound[end].groups) > depth && bound[end].groups[depth] == name {
			end++
		}
		attrs = append(attrs, slog.Attr{Key: name, Value: slog.GroupValue(groupLogAttrs(bound[i:end], depth+1)...)})
		i = end
	}
	return attrs
}
