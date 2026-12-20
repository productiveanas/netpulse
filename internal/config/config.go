package config

import (
	"os"
	"strconv"
	"time"
)

// Config holds 12-factor environment configuration for the NetPulse ingestion server.
type Config struct {
	HTTPAddr      string
	GRPCAddr      string
	Workers       int
	QueueCapacity int
	BatchSize     int
	FlushInterval time.Duration
	RedisAddr     string
	RedisStream   string
	RedisMaxLen   int64
	PostgresDSN   string
	DataDir       string
	WALSyncMode   string
	OTelStdout    bool
	RecentLimit   int
}

func envString(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}

func envInt(key string, fallback int) int {
	raw := os.Getenv(key)
	if raw == "" {
		return fallback
	}
	n, err := strconv.Atoi(raw)
	if err != nil || n <= 0 {
		return fallback
	}
	return n
}

func envInt64(key string, fallback int64) int64 {
	raw := os.Getenv(key)
	if raw == "" {
		return fallback
	}
	n, err := strconv.ParseInt(raw, 10, 64)
	if err != nil || n <= 0 {
		return fallback
	}
	return n
}

// Load reads environment variables and applies production-safe defaults.
func Load() Config {
	flushMs := envInt("FLUSH_INTERVAL_MS", 100)
	return Config{
		HTTPAddr:      envString("HTTP_ADDR", ":8080"),
		GRPCAddr:      envString("GRPC_ADDR", ":9090"),
		Workers:       envInt("WORKERS", 4),
		QueueCapacity: envInt("QUEUE_CAPACITY", 1024),
		BatchSize:     envInt("BATCH_SIZE", 256),
		FlushInterval: time.Duration(flushMs) * time.Millisecond,
		RedisAddr:     os.Getenv("REDIS_ADDR"),
		RedisStream:   envString("REDIS_STREAM", "netpulse:events"),
		RedisMaxLen:   envInt64("REDIS_MAXLEN", 200000),
		PostgresDSN:   os.Getenv("POSTGRES_DSN"),
		DataDir:       envString("DATA_DIR", "./data"),
		WALSyncMode:   envString("WAL_SYNC_MODE", "group"),
		OTelStdout:    os.Getenv("OTEL_STDOUT") == "1",
		RecentLimit:   envInt("RECENT_LIMIT", 200),
	}
}
