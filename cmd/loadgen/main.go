package main

import (
	"context"
	"flag"
	"fmt"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"github.com/productiveanas/netpulse/internal/model"
	"github.com/productiveanas/netpulse/internal/server"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

func main() {
	grpcAddr := flag.String("grpc", "127.0.0.1:9090", "NetPulse gRPC address")
	workers := flag.Int("workers", 8, "Concurrent client goroutines")
	batches := flag.Int("batches", 400, "Total batches to send")
	batchSize := flag.Int("batch-size", 25, "Events per batch")
	flag.Parse()

	conn, err := grpc.NewClient(
		*grpcAddr,
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithDefaultCallOptions(grpc.CallContentSubtype(server.JSONCodecName)),
	)
	if err != nil {
		panic(err)
	}
	defer conn.Close()

	sample := make([]model.Event, *batchSize)
	for i := range sample {
		sample[i] = model.Event{
			Service:  "orders-api",
			Host:     fmt.Sprintf("pod-%02d", i%12),
			Metric:   "latency_ms",
			Value:    float64(8 + (i % 40)),
			Severity: "info",
			Tags:     map[string]string{"env": "bench", "region": "eu-west-1"},
		}
	}

	jobs := make(chan int, *batches)
	for i := 0; i < *batches; i++ {
		jobs <- i
	}
	close(jobs)

	var (
		okBatches atomic.Int64
		errCount  atomic.Int64
		totalEvs  atomic.Int64
		mu        sync.Mutex
		latencies = make([]time.Duration, 0, *batches)
		wg        sync.WaitGroup
	)

	start := time.Now()
	for w := 0; w < *workers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range jobs {
				t0 := time.Now()
				var resp model.IngestResponse
				err := conn.Invoke(context.Background(), server.MethodIngestBatch, &model.IngestBatch{Events: sample}, &resp)
				elapsed := time.Since(t0)
				if err != nil {
					errCount.Add(1)
					continue
				}
				okBatches.Add(1)
				totalEvs.Add(int64(resp.Accepted))
				mu.Lock()
				latencies = append(latencies, elapsed)
				mu.Unlock()
			}
		}()
	}
	wg.Wait()
	dur := time.Since(start)

	sort.Slice(latencies, func(i, j int) bool { return latencies[i] < latencies[j] })
	pct := func(p float64) time.Duration {
		if len(latencies) == 0 {
			return 0
		}
		idx := int(float64(len(latencies)-1) * p)
		return latencies[idx]
	}

	fmt.Printf("NETPULSE_GRPC_BENCHMARK duration=%s workers=%d batches_ok=%d errors=%d events=%d batches_per_sec=%.1f events_per_sec=%.0f p50=%s p95=%s p99=%s\n",
		dur.Round(time.Millisecond),
		*workers,
		okBatches.Load(),
		errCount.Load(),
		totalEvs.Load(),
		float64(okBatches.Load())/dur.Seconds(),
		float64(totalEvs.Load())/dur.Seconds(),
		pct(0.50).Round(100*time.Microsecond),
		pct(0.95).Round(100*time.Microsecond),
		pct(0.99).Round(100*time.Microsecond),
	)
}
