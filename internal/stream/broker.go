package stream

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"time"

	"github.com/productiveanas/netpulse/internal/model"
	"github.com/redis/go-redis/v9"
)

// Broker durably publishes accepted event batches before storage compaction.
type Broker interface {
	Publish(ctx context.Context, batchID string, events []model.Event) error
	Close() error
	Name() string
}

// RedisStreamsBroker publishes batches to a capped Redis Stream (XADD MAXLEN ~).
type RedisStreamsBroker struct {
	client *redis.Client
	stream string
	maxLen int64
}

// NewRedisStreamsBroker connects to Redis and ensures the consumer group exists.
func NewRedisStreamsBroker(ctx context.Context, addr, streamName string, maxLen int64) (*RedisStreamsBroker, error) {
	rdb := redis.NewClient(&redis.Options{Addr: addr})
	if err := rdb.Ping(ctx).Err(); err != nil {
		_ = rdb.Close()
		return nil, fmt.Errorf("redis ping failed: %w", err)
	}
	// Ignore BUSYGROUP if the consumer group was already created.
	_ = rdb.XGroupCreateMkStream(ctx, streamName, "netpulse-workers", "$").Err()
	return &RedisStreamsBroker{
		client: rdb,
		stream: streamName,
		maxLen: maxLen,
	}, nil
}

func (b *RedisStreamsBroker) Name() string { return "redis-streams" }

func (b *RedisStreamsBroker) Publish(ctx context.Context, batchID string, events []model.Event) error {
	payload, err := json.Marshal(events)
	if err != nil {
		return err
	}
	return b.client.XAdd(ctx, &redis.XAddArgs{
		Stream: b.stream,
		MaxLen: b.maxLen,
		Approx: true,
		Values: map[string]any{
			"batch_id": batchID,
			"count":    len(events),
			"events":   string(payload),
		},
	}).Err()
}

func (b *RedisStreamsBroker) Close() error {
	return b.client.Close()
}

// WALRecord represents one append-only line inside the local write-ahead log.
type WALRecord struct {
	BatchID string        `json:"batch_id"`
	Events  []model.Event `json:"events"`
}

// WALBroker is a crash-safe local write-ahead log used when Redis is not configured.
// syncAlways=true fsyncs every Publish; syncAlways=false uses group-commit buffering
// (flushed and fsynced periodically by the background sync loop and on Close).
type WALBroker struct {
	mu         sync.Mutex
	path       string
	file       *os.File
	writer     *bufio.Writer
	syncAlways bool
	dirty      bool
	stopCh     chan struct{}
	wg         sync.WaitGroup
}

// NewWALBroker opens (or creates) an append-only write-ahead log file under dataDir.
func NewWALBroker(dataDir string) (*WALBroker, error) {
	return NewWALBrokerWithMode(dataDir, true)
}

// NewWALBrokerWithMode opens the WAL with either per-batch fsync ("always") or group-commit ("group").
func NewWALBrokerWithMode(dataDir string, syncAlways bool) (*WALBroker, error) {
	if err := os.MkdirAll(dataDir, 0o750); err != nil {
		return nil, err
	}
	p := filepath.Join(dataDir, "stream.wal")
	f, err := os.OpenFile(p, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o640)
	if err != nil {
		return nil, err
	}
	b := &WALBroker{
		path:       p,
		file:       f,
		writer:     bufio.NewWriterSize(f, 256*1024),
		syncAlways: syncAlways,
		stopCh:     make(chan struct{}),
	}
	if !syncAlways {
		b.wg.Add(1)
		go b.groupCommitLoop()
	}
	return b, nil
}

func (b *WALBroker) groupCommitLoop() {
	defer b.wg.Done()
	t := time.NewTicker(50 * time.Millisecond)
	defer t.Stop()
	for {
		select {
		case <-t.C:
			b.mu.Lock()
			if b.dirty && b.file != nil {
				_ = b.writer.Flush()
				_ = b.file.Sync()
				b.dirty = false
			}
			b.mu.Unlock()
		case <-b.stopCh:
			return
		}
	}
}

func (b *WALBroker) Name() string {
	if b.syncAlways {
		return "local-wal-sync"
	}
	return "local-wal-group-commit"
}

func (b *WALBroker) Publish(_ context.Context, batchID string, events []model.Event) error {
	line, err := json.Marshal(WALRecord{BatchID: batchID, Events: events})
	if err != nil {
		return err
	}
	line = append(line, '\n')
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.file == nil {
		return fmt.Errorf("wal broker is closed")
	}
	if _, err := b.writer.Write(line); err != nil {
		return err
	}
	if b.syncAlways {
		if err := b.writer.Flush(); err != nil {
			return err
		}
		return b.file.Sync()
	}
	b.dirty = true
	return nil
}

// Replay reads all committed WAL records from disk for crash recovery verification.
func (b *WALBroker) Replay() ([]WALRecord, error) {
	f, err := os.Open(b.path)
	if err != nil {
		if os.IsNotExist(err) {
			return nil, nil
		}
		return nil, err
	}
	defer f.Close()
	var records []WALRecord
	sc := bufio.NewScanner(f)
	sc.Buffer(make([]byte, 0, 64*1024), 8*1024*1024)
	for sc.Scan() {
		line := sc.Bytes()
		if len(line) == 0 {
			continue
		}
		var rec WALRecord
		if err := json.Unmarshal(line, &rec); err != nil {
			continue // skip partial tail frame from an abrupt crash
		}
		records = append(records, rec)
	}
	return records, sc.Err()
}

func (b *WALBroker) Close() error {
	if !b.syncAlways {
		close(b.stopCh)
		b.wg.Wait()
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.file == nil {
		return nil
	}
	_ = b.writer.Flush()
	_ = b.file.Sync()
	err := b.file.Close()
	b.file = nil
	return err
}
