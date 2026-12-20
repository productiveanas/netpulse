package storage

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/productiveanas/netpulse/internal/model"
)

// Store persists compacted telemetry batches and serves recent events.
type Store interface {
	WriteBatch(ctx context.Context, batchID string, events []model.Event) error
	Recent(limit int) []model.Event
	Count() int64
	Name() string
	Close() error
}

// PostgresStore uses pgxpool CopyFrom for high-throughput batched inserts.
type PostgresStore struct {
	pool   *pgxpool.Pool
	mu     sync.RWMutex
	recent []model.Event
	cap    int
	total  int64
}

// NewPostgresStore connects to PostgreSQL and ensures telemetry_events exists.
func NewPostgresStore(ctx context.Context, dsn string, recentCap int) (*PostgresStore, error) {
	pool, err := pgxpool.New(ctx, dsn)
	if err != nil {
		return nil, err
	}
	if err := pool.Ping(ctx); err != nil {
		pool.Close()
		return nil, fmt.Errorf("postgres ping failed: %w", err)
	}
	ddl := `
CREATE TABLE IF NOT EXISTS telemetry_events (
    id          TEXT PRIMARY KEY,
    batch_id    TEXT NOT NULL,
    service     TEXT NOT NULL,
    host        TEXT NOT NULL,
    metric      TEXT NOT NULL,
    value       DOUBLE PRECISION NOT NULL,
    severity    TEXT NOT NULL,
    tags_json   JSONB NOT NULL DEFAULT '{}'::jsonb,
    event_ts    TIMESTAMPTZ NOT NULL,
    ingested_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
CREATE INDEX IF NOT EXISTS idx_telemetry_events_service_ts ON telemetry_events (service, event_ts DESC);`
	if _, err := pool.Exec(ctx, ddl); err != nil {
		pool.Close()
		return nil, err
	}
	if recentCap <= 0 {
		recentCap = 200
	}
	return &PostgresStore{pool: pool, cap: recentCap}, nil
}

func (s *PostgresStore) Name() string { return "postgres" }

func (s *PostgresStore) WriteBatch(ctx context.Context, batchID string, events []model.Event) error {
	rows := make([][]any, 0, len(events))
	for _, ev := range events {
		tagsJSON, _ := json.Marshal(ev.Tags)
		if len(tagsJSON) == 0 {
			tagsJSON = []byte("{}")
		}
		ts, err := time.Parse(time.RFC3339Nano, ev.Timestamp)
		if err != nil {
			ts = time.Now().UTC()
		}
		rows = append(rows, []any{ev.ID, batchID, ev.Service, ev.Host, ev.Metric, ev.Value, ev.Severity, string(tagsJSON), ts})
	}
	_, err := s.pool.CopyFrom(
		ctx,
		pgx.Identifier{"telemetry_events"},
		[]string{"id", "batch_id", "service", "host", "metric", "value", "severity", "tags_json", "event_ts"},
		pgx.CopyFromRows(rows),
	)
	if err != nil {
		return err
	}
	s.mu.Lock()
	s.total += int64(len(events))
	s.appendRecentLocked(events)
	s.mu.Unlock()
	return nil
}

func (s *PostgresStore) appendRecentLocked(events []model.Event) {
	s.recent = append(s.recent, events...)
	if len(s.recent) > s.cap {
		s.recent = append([]model.Event(nil), s.recent[len(s.recent)-s.cap:]...)
	}
}

func (s *PostgresStore) Recent(limit int) []model.Event {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return sliceRecent(s.recent, limit)
}

func (s *PostgresStore) Count() int64 {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.total
}

func (s *PostgresStore) Close() error {
	s.pool.Close()
	return nil
}

// DiskStore appends events durably as JSONL and maintains a bounded in-memory ring buffer.
type DiskStore struct {
	mu     sync.RWMutex
	file   *os.File
	recent []model.Event
	cap    int
	total  int64
}

// NewDiskStore initializes a local JSONL store under dataDir.
func NewDiskStore(dataDir string, recentCap int) (*DiskStore, error) {
	if err := os.MkdirAll(dataDir, 0o750); err != nil {
		return nil, err
	}
	f, err := os.OpenFile(filepath.Join(dataDir, "events.jsonl"), os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o640)
	if err != nil {
		return nil, err
	}
	if recentCap <= 0 {
		recentCap = 200
	}
	return &DiskStore{file: f, cap: recentCap}, nil
}

func (s *DiskStore) Name() string { return "local-jsonl" }

func (s *DiskStore) WriteBatch(_ context.Context, _ string, events []model.Event) error {
	buf := make([]byte, 0, len(events)*160)
	for _, ev := range events {
		b, err := json.Marshal(ev)
		if err != nil {
			return err
		}
		buf = append(buf, b...)
		buf = append(buf, '\n')
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, err := s.file.Write(buf); err != nil {
		return err
	}
	s.total += int64(len(events))
	s.recent = append(s.recent, events...)
	if len(s.recent) > s.cap {
		s.recent = append([]model.Event(nil), s.recent[len(s.recent)-s.cap:]...)
	}
	return nil
}

func (s *DiskStore) Recent(limit int) []model.Event {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return sliceRecent(s.recent, limit)
}

func (s *DiskStore) Count() int64 {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.total
}

func (s *DiskStore) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.file == nil {
		return nil
	}
	_ = s.file.Sync()
	err := s.file.Close()
	s.file = nil
	return err
}

func sliceRecent(src []model.Event, limit int) []model.Event {
	if limit <= 0 || limit > len(src) {
		limit = len(src)
	}
	out := make([]model.Event, limit)
	for i := 0; i < limit; i++ {
		out[i] = src[len(src)-1-i]
	}
	return out
}
