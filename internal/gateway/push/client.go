// Package push sends position requests to the Push Service over gRPC.
package push

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"time"

	"github.com/google/uuid"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/grpc"
	grpcCodes "google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	pushv1 "github.com/UnusualNick/template/internal/generated/push/v1"
)

const tracerName = "github.com/UnusualNick/template/internal/gateway/push"

var (
	ErrTransport        = errors.New("push service transport failure")
	ErrRateLimited      = errors.New("push service rate limited request")
	ErrUnavailable      = errors.New("push service unavailable")
	ErrDeadlineExceeded = errors.New("push service deadline exceeded")
)

// RPCError does not expose upstream status messages, which may contain private data.
type RPCError struct{ Code grpcCodes.Code }

func (e *RPCError) Error() string { return "push service RPC failed: " + grpcCodeName(e.Code) }

func (e *RPCError) GRPCStatus() *status.Status { return status.New(e.Code, e.Error()) }

func (e *RPCError) Unwrap() error {
	switch e.Code {
	case grpcCodes.Unavailable:
		return ErrUnavailable
	case grpcCodes.DeadlineExceeded:
		return errors.Join(ErrDeadlineExceeded, context.DeadlineExceeded)
	case grpcCodes.Canceled:
		return context.Canceled
	case grpcCodes.ResourceExhausted:
		return ErrRateLimited
	default:
		return ErrTransport
	}
}

// Client owns one reusable gRPC connection and its PushService client.
type Client struct {
	conn     *grpc.ClientConn
	client   pushv1.PushServiceClient
	timeout  time.Duration
	logger   *slog.Logger
	duration metric.Float64Histogram
}

// New constructs a gateway for a gRPC target (host:port). The local Push stub
// uses plaintext; a secure deployment must pass its own transport credentials
// via grpc.WithTransportCredentials. Additional dial options allow bufconn tests.
// grpc.NewClient does not dial until the first call; Close releases the connection.
func New(addr string, timeout time.Duration, opts ...grpc.DialOption) (*Client, error) {
	if strings.TrimSpace(addr) == "" {
		return nil, errors.New("push service gRPC address must not be empty")
	}
	if timeout <= 0 {
		return nil, errors.New("push service timeout must be positive")
	}
	options := append([]grpc.DialOption{grpc.WithTransportCredentials(insecure.NewCredentials())}, opts...)
	conn, err := grpc.NewClient(addr, options...)
	if err != nil {
		return nil, fmt.Errorf("create push service gRPC connection: %w", err)
	}
	duration, err := otel.Meter(tracerName).Float64Histogram("rpc.client.duration", metric.WithUnit("s"))
	if err != nil {
		_ = conn.Close()
		return nil, fmt.Errorf("create push RPC duration histogram: %w", err)
	}
	return &Client{conn: conn, client: pushv1.NewPushServiceClient(conn), timeout: timeout, logger: slog.Default(), duration: duration}, nil
}

// RequestPosition asks Push Service to request the driver's position for a trip.
// Each call has its own deadline and request ID; failures are not retried.
func (c *Client) RequestPosition(ctx context.Context, tripID, driverID uuid.UUID) error {
	ctx, span := otel.Tracer(tracerName).Start(ctx, "push.request_position", trace.WithSpanKind(trace.SpanKindClient))
	defer span.End()
	span.SetAttributes(attribute.String("rpc.system", "grpc"), attribute.String("rpc.method", pushv1.PushService_SendPush_FullMethodName))

	requestID, err := uuid.NewRandom()
	if err != nil {
		recordSpanFailure(span, "request_preparation")
		return fmt.Errorf("create push request ID: %w", err)
	}
	ctx, cancel := context.WithTimeout(ctx, c.timeout)
	defer cancel()
	md, _ := metadata.FromOutgoingContext(ctx)
	md = md.Copy()
	carrier := metadataCarrier{md}
	otel.GetTextMapPropagator().Inject(ctx, carrier)
	// Preserve trace propagation even when the global propagator is not configured.
	propagation.TraceContext{}.Inject(ctx, carrier)
	ctx = metadata.NewOutgoingContext(ctx, md)

	request := &pushv1.SendPushRequest{
		RequestId: requestID.String(), RecipientId: driverID.String(),
		Kind: pushv1.PushKind_PUSH_KIND_REQUEST_POSITION,
		Data: map[string]string{"trip_id": tripID.String()},
	}
	started := time.Now()
	_, err = c.client.SendPush(ctx, request)
	code := status.Code(err)
	if errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled) {
		code = status.FromContextError(err).Code()
	}
	codeName := grpcCodeName(code)
	c.duration.Record(ctx, time.Since(started).Seconds(), metric.WithAttributes(
		attribute.String("rpc.method", pushv1.PushService_SendPush_FullMethodName),
		attribute.String("rpc.grpc.status_code", codeName),
	))
	span.SetAttributes(attribute.String("rpc.grpc.status_code", codeName))
	if err == nil {
		return nil
	}
	category := strings.ToLower(codeName)
	recordSpanFailure(span, category)
	// Never log the upstream error text, recipient ID, trip ID, or request ID.
	logger := c.logger
	if logger == nil {
		logger = slog.Default()
	}
	if code == grpcCodes.Unavailable || code == grpcCodes.DeadlineExceeded || code == grpcCodes.ResourceExhausted {
		logger.WarnContext(ctx, "push service RPC failed", "rpc.method", pushv1.PushService_SendPush_FullMethodName, "rpc.grpc.status_code", codeName, "error.type", category)
	} else {
		logger.ErrorContext(ctx, "push service RPC failed", "rpc.method", pushv1.PushService_SendPush_FullMethodName, "rpc.grpc.status_code", codeName, "error.type", category)
	}
	return &RPCError{Code: code}
}

// Close releases the single connection after in-flight worker calls have drained.
func (c *Client) Close() error {
	if c == nil || c.conn == nil {
		return nil
	}
	return c.conn.Close()
}

func recordSpanFailure(span trace.Span, category string) {
	span.SetAttributes(attribute.String("error.type", category))
	span.RecordError(errors.New(category))
	span.SetStatus(codes.Error, category)
}

func grpcCodeName(code grpcCodes.Code) string {
	switch code {
	case grpcCodes.DeadlineExceeded:
		return "DEADLINE_EXCEEDED"
	case grpcCodes.ResourceExhausted:
		return "RESOURCE_EXHAUSTED"
	case grpcCodes.InvalidArgument:
		return "INVALID_ARGUMENT"
	case grpcCodes.FailedPrecondition:
		return "FAILED_PRECONDITION"
	case grpcCodes.AlreadyExists:
		return "ALREADY_EXISTS"
	case grpcCodes.PermissionDenied:
		return "PERMISSION_DENIED"
	case grpcCodes.Unauthenticated:
		return "UNAUTHENTICATED"
	case grpcCodes.OutOfRange:
		return "OUT_OF_RANGE"
	case grpcCodes.DataLoss:
		return "DATA_LOSS"
	default:
		return strings.ToUpper(code.String())
	}
}

type metadataCarrier struct{ metadata.MD }

func (c metadataCarrier) Get(key string) string {
	values := c.MD.Get(key)
	if len(values) != 0 {
		return values[0]
	}
	return ""
}

func (c metadataCarrier) Set(key, value string) { c.MD.Set(key, value) }
func (c metadataCarrier) Keys() []string {
	keys := make([]string, 0, len(c.MD))
	for key := range c.MD {
		keys = append(keys, key)
	}
	return keys
}
