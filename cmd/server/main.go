package main

import (
	"context"
	"errors"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/productiveanas/netpulse/internal/config"
	"github.com/productiveanas/netpulse/internal/ingest"
	"github.com/productiveanas/netpulse/internal/server"
	"github.com/productiveanas/netpulse/internal/storage"
	"github.com/productiveanas/netpulse/internal/stream"
	"github.com/productiveanas/netpulse/internal/telemetry"
)

func main() {
	logger := slog.New(slog.NewJSONHandler(os.Stdout, nil))
	slog.SetDefault(logger)

	cfg := config.Load()
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	tracer, shutdownTracer, err := telemetry.InitTracer(ctx, cfg.OTelStdout)
	if err != nil {
		slog.Error("failed to initialize OpenTelemetry tracer", "err", err)
		os.Exit(1)
	}
	defer func() {
		tCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		_ = shutdownTracer(tCtx)
	}()

	metrics := telemetry.NewMetrics()

	var broker stream.Broker
	if cfg.RedisAddr != "" {
		b, err := stream.NewRedisStreamsBroker(ctx, cfg.RedisAddr, cfg.RedisStream, cfg.RedisMaxLen)
		if err != nil {
			slog.Error("redis broker unavailable", "addr", cfg.RedisAddr, "err", err)
			os.Exit(1)
		}
		broker = b
	} else {
		syncAlways := cfg.WALSyncMode == "always"
		b, err := stream.NewWALBrokerWithMode(cfg.DataDir, syncAlways)
		if err != nil {
			slog.Error("failed to open local WAL broker", "err", err)
			os.Exit(1)
		}
		broker = b
	}
	defer broker.Close()

	var store storage.Store
	if cfg.PostgresDSN != "" {
		s, err := storage.NewPostgresStore(ctx, cfg.PostgresDSN, cfg.RecentLimit)
		if err != nil {
			slog.Error("postgres store unavailable", "err", err)
			os.Exit(1)
		}
		store = s
	} else {
		s, err := storage.NewDiskStore(cfg.DataDir, cfg.RecentLimit)
		if err != nil {
			slog.Error("failed to open local JSONL store", "err", err)
			os.Exit(1)
		}
		store = s
	}
	defer store.Close()

	pipe := ingest.NewPipeline(ingest.Options{
		Workers:       cfg.Workers,
		QueueCapacity: cfg.QueueCapacity,
		BatchSize:     cfg.BatchSize,
		FlushInterval: cfg.FlushInterval,
		Broker:        broker,
		Store:         store,
		Metrics:       metrics,
		Tracer:        tracer,
	})

	httpSrv := server.NewHTTPServer(cfg.HTTPAddr, server.NewHTTPHandler(pipe, metrics, broker.Name(), store.Name()))
	grpcSrv := server.NewGRPCServer(pipe)

	grpcLis, err := net.Listen("tcp", cfg.GRPCAddr)
	if err != nil {
		slog.Error("failed to bind gRPC listener", "addr", cfg.GRPCAddr, "err", err)
		os.Exit(1)
	}

	go func() {
		slog.Info("netpulse HTTP server listening", "addr", cfg.HTTPAddr, "broker", broker.Name(), "store", store.Name())
		if err := httpSrv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			slog.Error("HTTP server error", "err", err)
			stop()
		}
	}()

	go func() {
		slog.Info("netpulse gRPC server listening", "addr", cfg.GRPCAddr)
		if err := grpcSrv.Serve(grpcLis); err != nil {
			slog.Error("gRPC server error", "err", err)
		}
	}()

	<-ctx.Done()
	slog.Info("shutdown signal received; draining accepted events")

	shCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	_ = httpSrv.Shutdown(shCtx)
	grpcSrv.GracefulStop()
	if err := pipe.Shutdown(shCtx); err != nil {
		slog.Error("pipeline drain timed out", "err", err)
		os.Exit(1)
	}
	accepted, flushed, rejected := pipe.Stats()
	slog.Info("netpulse exited cleanly", "accepted", accepted, "flushed", flushed, "rejected", rejected)
}
