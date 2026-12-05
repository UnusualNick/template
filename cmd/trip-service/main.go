package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"syscall"

	"github.com/UnusualNick/template/internal/config"
	"github.com/UnusualNick/template/internal/container"
	"github.com/UnusualNick/template/internal/observability"
)

func main() {
	slog.SetDefault(newServiceLogger(slog.LevelInfo))
	if err := run(); err != nil {
		slog.Error("trip-service exited", "error", err)
		os.Exit(1)
	}
}

func newServiceLogger(level slog.Level) *slog.Logger {
	return slog.New(observability.NewJSONLogHandler(os.Stdout, &slog.HandlerOptions{Level: level})).With("service", observability.ServiceName())
}

func run() error {
	cfg, err := config.Load()
	if err != nil {
		return err
	}

	logger := newServiceLogger(cfg.LogLevel)
	slog.SetDefault(logger)

	app, err := container.New(context.Background(), cfg, logger)
	if err != nil {
		return err
	}
	closed := false
	defer func() {
		if !closed {
			app.GRPCServer.Stop()
			_ = app.Server.Close()
			cleanupCtx, cancel := context.WithTimeout(context.Background(), cfg.ShutdownTimeout)
			defer cancel()
			if closeErr := app.Close(cleanupCtx); closeErr != nil {
				logger.Warn("resource shutdown failed", "error", closeErr)
			}
		}
	}()

	grpcListener, err := net.Listen("tcp", cfg.GRPCAddr)
	if err != nil {
		return fmt.Errorf("listen gRPC: %w", err)
	}
	defer grpcListener.Close()
	httpErrors := make(chan error, 1)
	grpcErrors := make(chan error, 1)
	go func() {
		logger.Info("HTTP server started", "address", cfg.HTTPAddr)
		httpErrors <- app.Server.ListenAndServe()
	}()
	go func() {
		logger.Info("gRPC server started", "address", cfg.GRPCAddr)
		grpcErrors <- app.GRPCServer.Serve(grpcListener)
	}()

	signalCtx, stopSignals := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stopSignals()
	var serveErr error
	select {
	case <-signalCtx.Done():
		logger.Info("shutdown signal received")
	case err := <-httpErrors:
		if !errors.Is(err, http.ErrServerClosed) {
			serveErr = fmt.Errorf("HTTP server: %w", err)
		}
	case err := <-grpcErrors:
		if err != nil {
			serveErr = fmt.Errorf("gRPC server: %w", err)
		}
	}

	shutdownCtx, cancelShutdown := context.WithTimeout(context.Background(), cfg.ShutdownTimeout)
	defer cancelShutdown()
	serverErr := stopServers(shutdownCtx, app)
	// Drain the command consumer and positions worker before closing the Kafka
	// writer, Push gRPC connection, database pool, and telemetry exporters.
	closeErr := app.Close(shutdownCtx)
	closed = true
	if err := errors.Join(serveErr, serverErr, closeErr); err != nil {
		return err
	}
	logger.Info("shutdown complete")
	return nil
}

func stopServers(ctx context.Context, app *container.App) error {
	httpStopped := make(chan error, 1)
	go func() { httpStopped <- app.Server.Shutdown(ctx) }()
	grpcStopped := make(chan struct{})
	go func() {
		app.GRPCServer.GracefulStop()
		close(grpcStopped)
	}()
	// Stop broker polling while HTTP and gRPC drain, so the current broker
	// batch finishes within the same overall shutdown budget.
	app.BeginShutdown()
	var httpErr, grpcErr error
	select {
	case httpErr = <-httpStopped:
	case <-ctx.Done():
		httpErr = errors.Join(ctx.Err(), app.Server.Close())
	}
	select {
	case <-grpcStopped:
	case <-ctx.Done():
		app.GRPCServer.Stop()
		grpcErr = ctx.Err()
	}
	return errors.Join(httpErr, grpcErr)
}
