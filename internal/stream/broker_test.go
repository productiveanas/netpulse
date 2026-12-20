package stream

import (
	"context"
	"testing"

	"github.com/productiveanas/netpulse/internal/model"
)

func TestWALBrokerPublishAndReplay(t *testing.T) {
	dir := t.TempDir()
	b, err := NewWALBroker(dir)
	if err != nil {
		t.Fatalf("NewWALBroker: %v", err)
	}
	defer b.Close()

	ev := []model.Event{{ID: "ev_1", Service: "checkout", Host: "pod-1", Metric: "latency_ms", Value: 14.2, Severity: "info"}}
	if err := b.Publish(context.Background(), "batch_1", ev); err != nil {
		t.Fatalf("Publish: %v", err)
	}
	recs, err := b.Replay()
	if err != nil {
		t.Fatalf("Replay: %v", err)
	}
	if len(recs) != 1 || recs[0].BatchID != "batch_1" || len(recs[0].Events) != 1 {
		t.Fatalf("unexpected replay result: %+v", recs)
	}
}
