package server

import (
	"bytes"
	"context"
	"encoding/json"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/productiveanas/netpulse/internal/ingest"
	"github.com/productiveanas/netpulse/internal/model"
	"github.com/productiveanas/netpulse/internal/storage"
	"github.com/productiveanas/netpulse/internal/stream"
	"github.com/productiveanas/netpulse/internal/telemetry"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

func TestHTTPAndGRPCIngestAndMetrics(t *testing.T) {
	dir := t.TempDir()
	broker, err := stream.NewWALBroker(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer broker.Close()
	store, err := storage.NewDiskStore(dir, 50)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()

	metrics := telemetry.NewMetrics()
	pipe := ingest.NewPipeline(ingest.Options{
		Workers:       2,
		QueueCapacity: 64,
		BatchSize:     2,
		FlushInterval: 20 * time.Millisecond,
		Broker:        broker,
		Store:         store,
		Metrics:       metrics,
	})
	defer pipe.Shutdown(context.Background())

	// 1. Test HTTP POST /api/v1/events
	httpSrv := httptest.NewServer(NewHTTPHandler(pipe, metrics, broker.Name(), store.Name()))
	defer httpSrv.Close()

	payload, _ := json.Marshal(model.IngestBatch{Events: []model.Event{
		{Service: "auth", Host: "node-1", Metric: "cpu_pct", Value: 41.5, Severity: "info"},
	}})
	resp, err := http.Post(httpSrv.URL+"/api/v1/events", "application/json", bytes.NewReader(payload))
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusAccepted {
		t.Fatalf("expected 202 Accepted, got %d", resp.StatusCode)
	}

	// Reject invalid severity cleanly
	badPayload := []byte(`{"events":[{"service":"auth","host":"n1","metric":"x","value":1,"severity":"bogus"}]}`)
	badResp, err := http.Post(httpSrv.URL+"/api/v1/events", "application/json", bytes.NewReader(badPayload))
	if err != nil {
		t.Fatal(err)
	}
	badResp.Body.Close()
	if badResp.StatusCode != http.StatusBadRequest {
		t.Fatalf("expected 400 Bad Request, got %d", badResp.StatusCode)
	}

	// 2. Test real HTTP/2 gRPC server & client
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	gs := NewGRPCServer(pipe)
	go gs.Serve(lis)
	defer gs.Stop()

	conn, err := grpc.NewClient(
		lis.Addr().String(),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithDefaultCallOptions(grpc.CallContentSubtype(JSONCodecName)),
	)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()

	var grpcResp model.IngestResponse
	req := &model.IngestBatch{Events: []model.Event{
		{Service: "billing", Host: "node-2", Metric: "err_rate", Value: 0.02, Severity: "warn"},
	}}
	if err := conn.Invoke(context.Background(), MethodIngestBatch, req, &grpcResp); err != nil {
		t.Fatalf("gRPC IngestBatch failed: %v", err)
	}
	if grpcResp.Accepted != 1 || grpcResp.Status != "accepted" {
		t.Fatalf("unexpected gRPC response: %+v", grpcResp)
	}

	// 3. Scrape Prometheus /metrics
	mResp, err := http.Get(httpSrv.URL + "/metrics")
	if err != nil {
		t.Fatal(err)
	}
	defer mResp.Body.Close()
	var buf bytes.Buffer
	_, _ = buf.ReadFrom(mResp.Body)
	if !strings.Contains(buf.String(), "netpulse_events_ingested_total 2") {
		t.Fatalf("expected netpulse_events_ingested_total 2 in metrics output, got:\n%s", buf.String())
	}
}
