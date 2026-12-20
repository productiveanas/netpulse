package ingest

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/productiveanas/netpulse/internal/model"
	"github.com/productiveanas/netpulse/internal/storage"
	"github.com/productiveanas/netpulse/internal/stream"
	"github.com/productiveanas/netpulse/internal/telemetry"
)

func sampleEvent(i int) model.Event {
	return model.Event{
		Service:  "payments-api",
		Host:     "worker-01",
		Metric:   "req_latency_ms",
		Value:    float64(10 + (i % 25)),
		Severity: "info",
	}
}

func TestPipelineConcurrentZeroLossDrain(t *testing.T) {
	dir := t.TempDir()
	broker, err := stream.NewWALBrokerWithMode(dir, false)
	if err != nil {
		t.Fatal(err)
	}
	defer broker.Close()
	store, err := storage.NewDiskStore(dir, 50)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()

	p := NewPipeline(Options{
		Workers:       4,
		QueueCapacity: 256,
		BatchSize:     20,
		FlushInterval: 25 * time.Millisecond,
		Broker:        broker,
		Store:         store,
		Metrics:       telemetry.NewMetrics(),
	})

	const producers = 8
	const perProducer = 25
	var wg sync.WaitGroup
	for g := 0; g < producers; g++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for i := 0; i < perProducer; i++ {
				b := &model.IngestBatch{Events: []model.Event{sampleEvent(id*100 + i), sampleEvent(id*100 + i + 1)}}
				if _, err := p.Enqueue(context.Background(), b); err != nil {
					t.Errorf("unexpected enqueue error: %v", err)
				}
			}
		}(g)
	}
	wg.Wait()

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := p.Shutdown(ctx); err != nil {
		t.Fatalf("Shutdown: %v", err)
	}
	accepted, flushed, rejected := p.Stats()
	want := int64(producers * perProducer * 2)
	if accepted != want || flushed != want || rejected != 0 {
		t.Fatalf("expected accepted=flushed=%d rejected=0; got accepted=%d flushed=%d rejected=%d", want, accepted, flushed, rejected)
	}
}

// blockingStore pauses worker flushing so we can deterministically saturate the bounded queue.
type blockingStore struct {
	release chan struct{}
}

func (b *blockingStore) WriteBatch(_ context.Context, _ string, _ []model.Event) error {
	<-b.release
	return nil
}
func (b *blockingStore) Recent(int) []model.Event { return nil }
func (b *blockingStore) Count() int64             { return 0 }
func (b *blockingStore) Name() string             { return "blocking" }
func (b *blockingStore) Close() error             { return nil }

func TestPipelineBackpressureReturnsErrQueueFull(t *testing.T) {
	bs := &blockingStore{release: make(chan struct{})}
	p := NewPipeline(Options{
		Workers:       1,
		QueueCapacity: 2,
		BatchSize:     1,
		FlushInterval: 10 * time.Millisecond,
		Store:         bs,
		Metrics:       telemetry.NewMetrics(),
	})

	hitFull := false
	for i := 0; i < 20; i++ {
		_, err := p.Enqueue(context.Background(), &model.IngestBatch{Events: []model.Event{sampleEvent(i)}})
		if errors.Is(err, ErrQueueFull) {
			hitFull = true
			break
		}
	}
	close(bs.release)
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	_ = p.Shutdown(ctx)

	if !hitFull {
		t.Fatal("expected bounded queue to trigger ErrQueueFull under saturation")
	}
}
