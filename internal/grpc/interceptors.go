package grpcapi

import (
	"context"
	"fmt"
	"log/slog"
	"runtime/debug"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	otelcodes "go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	trip "github.com/UnusualNick/template/internal/grpc/trip"
	"github.com/UnusualNick/template/internal/observability"
)

const (
	meterName          = "github.com/UnusualNick/template/internal/grpc"
	rpcMethodAttribute = "rpc.method"
	rpcStatusAttribute = "rpc.grpc.status_code"
)

type recoveredPanicKey struct{}

type metadataCarrier struct{ md metadata.MD }

func (c metadataCarrier) Get(key string) string {
	values := c.md.Get(key)
	if len(values) == 0 {
		return ""
	}
	return values[0]
}
func (c metadataCarrier) Set(key, value string) { c.md.Set(key, value) }
func (c metadataCarrier) Keys() []string {
	keys := make([]string, 0, len(c.md))
	for key := range c.md {
		keys = append(keys, key)
	}
	return keys
}

type contextServerStream struct {
	grpc.ServerStream
	ctx context.Context
}

func (s *contextServerStream) Context() context.Context { return s.ctx }

func tracingStream() grpc.StreamServerInterceptor {
	tracer := otel.Tracer(meterName)
	return func(srv any, stream grpc.ServerStream, info *grpc.StreamServerInfo, handler grpc.StreamHandler) error {
		ctx := stream.Context()
		if md, ok := metadata.FromIncomingContext(ctx); ok {
			ctx = otel.GetTextMapPropagator().Extract(ctx, metadataCarrier{md})
		}
		ctx, span := tracer.Start(ctx, info.FullMethod, trace.WithSpanKind(trace.SpanKindServer))
		defer span.End()
		err := handler(srv, &contextServerStream{ServerStream: stream, ctx: ctx})
		code := status.Code(err)
		span.SetAttributes(attribute.String("rpc.system", "grpc"), attribute.String(rpcMethodAttribute, info.FullMethod), attribute.Int(rpcStatusAttribute, int(code)))
		if code != codes.OK {
			span.SetStatus(otelcodes.Error, code.String())
		}
		return err
	}
}

func tracingUnary() grpc.UnaryServerInterceptor {
	tracer := otel.Tracer(meterName)
	return func(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		if md, ok := metadata.FromIncomingContext(ctx); ok {
			ctx = otel.GetTextMapPropagator().Extract(ctx, metadataCarrier{md})
		}
		ctx, span := tracer.Start(ctx, info.FullMethod, trace.WithSpanKind(trace.SpanKindServer))
		defer span.End()
		result, err := handler(ctx, req)
		code := status.Code(err)
		span.SetAttributes(attribute.String("rpc.system", "grpc"), attribute.String(rpcMethodAttribute, info.FullMethod), attribute.Int(rpcStatusAttribute, int(code)))
		if code != codes.OK {
			span.SetStatus(otelcodes.Error, code.String())
		}
		return result, err
	}
}

func loggingStream(logger *slog.Logger) grpc.StreamServerInterceptor {
	return func(srv any, stream grpc.ServerStream, info *grpc.StreamServerInfo, handler grpc.StreamHandler) error {
		started := time.Now()
		recovered := false
		ctx := context.WithValue(stream.Context(), recoveredPanicKey{}, &recovered)
		err := handler(srv, &contextServerStream{ServerStream: stream, ctx: ctx})
		if recovered || trip.IsRecoveredSendPanic(err) {
			return err
		}
		attrs := []any{rpcMethodAttribute, info.FullMethod, rpcStatusAttribute, status.Code(err).String(), "duration_ms", float64(time.Since(started)) / float64(time.Millisecond)}
		if sc := trace.SpanFromContext(ctx).SpanContext(); sc.IsValid() {
			attrs = append(attrs, "trace_id", sc.TraceID().String(), "span_id", sc.SpanID().String())
		}
		if status.Code(err) == codes.Internal {
			attrs = append(attrs, "error.type", "internal_error")
			if causeType, ok := trip.InternalCauseType(err); ok {
				attrs = append(attrs, "error.cause_type", causeType)
			}
			logger.ErrorContext(ctx, "gRPC request", attrs...)
		} else {
			logger.InfoContext(ctx, "gRPC request", attrs...)
		}
		return err
	}
}

func loggingUnary(logger *slog.Logger) grpc.UnaryServerInterceptor {
	return func(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		started := time.Now()
		recovered := false
		ctx = context.WithValue(ctx, recoveredPanicKey{}, &recovered)
		result, err := handler(ctx, req)
		// The recovery interceptor already logged this panic once with its type.
		if recovered {
			return result, err
		}
		attrs := []any{rpcMethodAttribute, info.FullMethod, rpcStatusAttribute, status.Code(err).String(), "duration_ms", float64(time.Since(started)) / float64(time.Millisecond)}
		if sc := trace.SpanFromContext(ctx).SpanContext(); sc.IsValid() {
			attrs = append(attrs, "trace_id", sc.TraceID().String(), "span_id", sc.SpanID().String())
		}
		if status.Code(err) == codes.Internal {
			attrs = append(attrs, "error.type", "internal_error")
			if causeType, ok := trip.InternalCauseType(err); ok {
				attrs = append(attrs, "error.cause_type", causeType)
			}
			logger.ErrorContext(ctx, "gRPC request", attrs...)
		} else {
			logger.InfoContext(ctx, "gRPC request", attrs...)
		}
		return result, err
	}
}

func metricsStream(logger *slog.Logger) grpc.StreamServerInterceptor {
	meter := otel.Meter(meterName)
	duration, durationErr := meter.Float64Histogram("rpc.server.duration", metric.WithUnit("s"))
	if durationErr != nil {
		logger.Warn("gRPC duration instrument unavailable", "error", durationErr)
	}
	calls, callsErr := meter.Int64Counter("rpc.server.calls", metric.WithUnit("{call}"))
	if callsErr != nil {
		logger.Warn("gRPC call instrument unavailable", "error", callsErr)
	}
	return func(srv any, stream grpc.ServerStream, info *grpc.StreamServerInfo, handler grpc.StreamHandler) error {
		started := time.Now()
		err := handler(srv, stream)
		ctx := stream.Context()
		attrs := []attribute.KeyValue{attribute.String(rpcMethodAttribute, info.FullMethod), attribute.String(rpcStatusAttribute, status.Code(err).String())}
		if calls != nil {
			calls.Add(ctx, 1, metric.WithAttributes(attrs...))
		}
		if duration != nil {
			duration.Record(ctx, time.Since(started).Seconds(), metric.WithAttributes(attrs...))
		}
		return err
	}
}

func metricsUnary(logger *slog.Logger) grpc.UnaryServerInterceptor {
	meter := otel.Meter(meterName)
	duration, durationErr := meter.Float64Histogram("rpc.server.duration", metric.WithUnit("s"))
	if durationErr != nil {
		logger.Warn("gRPC duration instrument unavailable", "error", durationErr)
	}
	calls, callsErr := meter.Int64Counter("rpc.server.calls", metric.WithUnit("{call}"))
	if callsErr != nil {
		logger.Warn("gRPC call instrument unavailable", "error", callsErr)
	}
	return func(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		started := time.Now()
		result, err := handler(ctx, req)
		attrs := []attribute.KeyValue{attribute.String(rpcMethodAttribute, info.FullMethod), attribute.String(rpcStatusAttribute, status.Code(err).String())}
		if calls != nil {
			calls.Add(ctx, 1, metric.WithAttributes(attrs...))
		}
		if duration != nil {
			duration.Record(ctx, time.Since(started).Seconds(), metric.WithAttributes(attrs...))
		}
		return result, err
	}
}

func recoveryStream(logger *slog.Logger) grpc.StreamServerInterceptor {
	return func(srv any, stream grpc.ServerStream, info *grpc.StreamServerInfo, handler grpc.StreamHandler) (err error) {
		defer func() {
			if recovered := recover(); recovered != nil {
				ctx := stream.Context()
				if marker, ok := ctx.Value(recoveredPanicKey{}).(*bool); ok {
					*marker = true
				}
				attrs := []any{rpcMethodAttribute, info.FullMethod, "error.type", "panic", "panic.type", fmt.Sprintf("%T", recovered), "panic.value", observability.SafePanicValue(recovered), "stack", string(debug.Stack())}
				if sc := trace.SpanFromContext(ctx).SpanContext(); sc.IsValid() {
					attrs = append(attrs, "trace_id", sc.TraceID().String(), "span_id", sc.SpanID().String())
				}
				logger.ErrorContext(ctx, "gRPC request panic", attrs...)
				err = status.Error(codes.Internal, "internal error")
			}
		}()
		return handler(srv, stream)
	}
}

func recoveryUnary(logger *slog.Logger) grpc.UnaryServerInterceptor {
	return func(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (result any, err error) {
		defer func() {
			if recovered := recover(); recovered != nil {
				if marker, ok := ctx.Value(recoveredPanicKey{}).(*bool); ok {
					*marker = true
				}
				// Only recognized runtime failure kinds are logged; arbitrary values are redacted.
				attrs := []any{rpcMethodAttribute, info.FullMethod, "error.type", "panic", "panic.type", fmt.Sprintf("%T", recovered), "panic.value", observability.SafePanicValue(recovered), "stack", string(debug.Stack())}
				if sc := trace.SpanFromContext(ctx).SpanContext(); sc.IsValid() {
					attrs = append(attrs, "trace_id", sc.TraceID().String(), "span_id", sc.SpanID().String())
				}
				logger.ErrorContext(ctx, "gRPC request panic", attrs...)
				result, err = nil, status.Error(codes.Internal, "internal error")
			}
		}()
		return handler(ctx, req)
	}
}
