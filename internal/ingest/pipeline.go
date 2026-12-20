package ingest

import (
	"context"
	"errors"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"

	"github.com/productiveanas/netpulse/internal/model"
	"github.com/productiveanas/netpulse/internal/storage"
	"github.com/productiveanas/netpulse/internal/stream"
	"github.com/productiveanas/netpulse/internal/telemetry"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
)

// ErrQueueFull signals explicit backpressure when the bounded intake queue is saturated.
var ErrQueueFull = errors.New("intake queue is full; retry with backoff")

// ErrShuttingDown signals that the pipeline is draining and no longer accepting new batches.
var ErrShuttingDown = errors.New("pipeline is shutting down")

type queuedItem struct {
	batchID string
	events  []model.Event
}

// Pipeline manages bounded intake, worker-pool batching, broker publishing, and storage writes.
type Pipeline struct {
	queue         chan queuedItem
	workers       int
	batchSize     int
	flushInterval time.Duration
	broker        stream.Broker
	store         storage.Store
	metrics       *telemetry.Metrics
	tracer        trace.Tracer
	wg            sync.WaitGroup
	mu            sync.RWMutex
	closed        bool
	acceptedCount atomic.Int64
	rejectedCount atomic.Int64
}

// Options configures Pipeline runtime behavior.
type Options struct {
	Workers       int
	QueueCapacity int
	BatchSize     int
	FlushInterval time.Duration
	Broker        stream.Broker
	Store         storage.Store
	Metrics       *telemetry.Metrics
	Tracer        trace.Tracer
}

// NewPipeline initializes and starts the background worker pool.
func NewPipeline(opts Options) *Pipeline {
	if opts.Workers <= 0 {
		opts.Workers = 4
	}
	if opts.QueueCapacity <= 0 {
		opts.QueueCapacity = 1024
	}
	if opts.BatchSize <= 0 {
		opts.BatchSize = 64
	}
	if opts.FlushInterval <= 0 {
		opts.FlushInterval = 100 * time.Millisecond
	}
	p := &Pipeline{
		queue:         make(chan queuedItem, opts.QueueCapacity),
		workers:       opts.Workers,
		batchSize:     opts.BatchSize,
		flushInterval: opts.FlushInterval,
		broker:        opts.Broker,
		store:         opts.Store,
		metrics:       opts.Metrics,
		tracer:        opts.Tracer,
	}
	for i := 0; i < p.workers; i++ {
		p.wg.Add(1)
		go p.workerLoop(i)
	}
	return p
}

// Enqueue validates and non-blockingly submits a batch into the bounded channel.
func (p *Pipeline) Enqueue(ctx context.Context, batch *model.IngestBatch) (model.IngestResponse, error) {
	start := time.Now()
	if p.tracer != nil {
		var span trace.Span
		_, span = p.tracer.Start(ctx, "netpulse.ingest.enqueue")
		defer span.End()
	}
	if err := batch.NormalizeAndValidate(); err != nil {
		if p.metrics != nil {
			p.metrics.EventsRejected.WithLabelValues("invalid").Inc()
		}
		p.rejectedCount.Add(int64(len(batch.Events)))
		return model.IngestResponse{}, err
	}
	batchID := model.NewID("batch")

	p.mu.RLock()
	if p.closed {
		p.mu.RUnlock()
		return model.IngestResponse{}, ErrShuttingDown
	}
	select {
	case p.queue <- queuedItem{batchID: batchID, events: batch.Events}:
		p.mu.RUnlock()
	default:
		p.mu.RUnlock()
		if p.metrics != nil {
			p.metrics.EventsRejected.WithLabelValues("queue_full").Add(float64(len(batch.Events)))
		}
		p.rejectedCount.Add(int64(len(batch.Events)))
		return model.IngestResponse{}, ErrQueueFull
	}

	p.acceptedCount.Add(int64(len(batch.Events)))
	if p.metrics != nil {
		p.metrics.EventsIngested.Add(float64(len(batch.Events)))
		p.metrics.QueueDepth.Set(float64(len(p.queue)))
		p.metrics.IngestLatency.Observe(time.Since(start).Seconds())
	}
	return model.IngestResponse{
		Accepted: len(batch.Events),
		BatchID:  batchID,
		Status:   "accepted",
	}, nil
}

func (p *Pipeline) workerLoop(_ int) {
	defer p.wg.Done()
	ticker := time.NewTicker(p.flushInterval)
	defer ticker.Stop()

	var buf []model.Event
	lastBatchID := ""

	flush := func() {
		if len(buf) == 0 {
			return
		}
		batchID := lastBatchID
		if batchID == "" {
			batchID = model.NewID("batch")
		}
		toFlush := buf
		buf = nil
		lastBatchID = ""
		p.persist(batchID, toFlush)
	}

	for {
		select {
		case item, ok := <-p.queue:
			if !ok {
				flush()
				return
			}
			if p.metrics != nil {
				p.metrics.QueueDepth.Set(float64(len(p.queue)))
			}
			lastBatchID = item.batchID
			buf = append(buf, item.events...)
			if len(buf) >= p.batchSize {
				flush()
			}
		case <-ticker.C:
			flush()
		}
	}
}

func (p *Pipeline) persist(batchID string, events []model.Event) {
	start := time.Now()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if p.tracer != nil {
		var span trace.Span
		ctx, span = p.tracer.Start(ctx, "netpulse.ingest.flush",
			trace.WithAttributes(attribute.Int("event.count", len(events))))
		defer span.End()
	}
	if p.broker != nil {
		if err := p.broker.Publish(ctx, batchID, events); err != nil {
			slog.Error("broker publish failed", "batch_id", batchID, "err", err)
		}
	}
	if p.store != nil {
		if err := p.store.WriteBatch(ctx, batchID, events); err != nil {
			slog.Error("store write failed", "batch_id", batchID, "err", err)
			return
		}
	}
	if p.metrics != nil {
		p.metrics.EventsFlushed.Add(float64(len(events)))
		p.metrics.BatchesFlushed.Inc()
		p.metrics.FlushLatency.Observe(time.Since(start).Seconds())
	}
}

// Health returns current intake queue occupancy.
func (p *Pipeline) Health() model.HealthResponse {
	return model.HealthResponse{
		Status:        "ok",
		QueueDepth:    len(p.queue),
		QueueCapacity: cap(p.queue),
	}
}

// Recent returns the most recent persisted events.
func (p *Pipeline) Recent(limit int) []model.Event {
	if p.store == nil {
		return nil
	}
	return p.store.Recent(limit)
}

// Stats returns accepted, flushed, and rejected counters.
func (p *Pipeline) Stats() (accepted, flushed, rejected int64) {
	if p.store != nil {
		flushed = p.store.Count()
	}
	return p.acceptedCount.Load(), flushed, p.rejectedCount.Load()
}

// Shutdown stops accepting new batches and waits for workers to flush 100% of accepted events.
func (p *Pipeline) Shutdown(ctx context.Context) error {
	p.mu.Lock()
	if !p.closed {
		p.closed = true
		close(p.queue)
	}
	p.mu.Unlock()

	done := make(chan struct{})
	go func() {
		p.wg.Wait()
		close(done)
	}()
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}
