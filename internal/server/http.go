package server

import (
	"encoding/json"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/productiveanas/netpulse/internal/ingest"
	"github.com/productiveanas/netpulse/internal/model"
	"github.com/productiveanas/netpulse/internal/telemetry"
)

// NewHTTPHandler builds the NetPulse HTTP/JSON router, health checks, and Prometheus endpoint.
func NewHTTPHandler(pipe *ingest.Pipeline, metrics *telemetry.Metrics, brokerName, storeName string) http.Handler {
	mux := http.NewServeMux()

	mux.HandleFunc("GET /", func(w http.ResponseWriter, _ *http.Request) {
		accepted, flushed, rejected := pipe.Stats()
		h := pipe.Health()
		writeJSON(w, http.StatusOK, map[string]any{
			"service":        "netpulse",
			"description":    "High-throughput telemetry ingestion with explicit backpressure, durable buffering, and Prometheus/OpenTelemetry observability.",
			"broker":         brokerName,
			"store":          storeName,
			"queue_depth":    h.QueueDepth,
			"queue_capacity": h.QueueCapacity,
			"accepted":       accepted,
			"flushed":        flushed,
			"rejected":       rejected,
			"endpoints": map[string]string{
				"ingest_http": "POST /api/v1/events",
				"recent":      "GET /api/v1/events/recent?limit=25",
				"metrics":     "GET /metrics",
				"health":      "GET /healthz",
				"ready":       "GET /readyz",
			},
		})
	})

	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, http.StatusOK, pipe.Health())
	})

	mux.HandleFunc("GET /readyz", func(w http.ResponseWriter, _ *http.Request) {
		h := pipe.Health()
		if h.QueueCapacity > 0 && float64(h.QueueDepth)/float64(h.QueueCapacity) >= 0.98 {
			writeJSON(w, http.StatusServiceUnavailable, h)
			return
		}
		writeJSON(w, http.StatusOK, h)
	})

	mux.Handle("GET /metrics", metrics.Handler())

	mux.HandleFunc("POST /api/v1/events", func(w http.ResponseWriter, r *http.Request) {
		r.Body = http.MaxBytesReader(w, r.Body, 2<<20) // 2 MiB hard body cap
		var batch model.IngestBatch
		dec := json.NewDecoder(r.Body)
		dec.DisallowUnknownFields()
		if err := dec.Decode(&batch); err != nil {
			metrics.EventsRejected.WithLabelValues("bad_json").Inc()
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid JSON payload: " + err.Error()})
			return
		}
		resp, err := pipe.Enqueue(r.Context(), &batch)
		if err != nil {
			switch err {
			case ingest.ErrQueueFull:
				w.Header().Set("Retry-After", "1")
				writeJSON(w, http.StatusTooManyRequests, map[string]string{"error": err.Error()})
			case ingest.ErrShuttingDown:
				writeJSON(w, http.StatusServiceUnavailable, map[string]string{"error": err.Error()})
			default:
				writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
			}
			return
		}
		writeJSON(w, http.StatusAccepted, resp)
	})

	mux.HandleFunc("GET /api/v1/events/recent", func(w http.ResponseWriter, r *http.Request) {
		limit := 25
		if q := strings.TrimSpace(r.URL.Query().Get("limit")); q != "" {
			if n, err := strconv.Atoi(q); err == nil && n > 0 && n <= 200 {
				limit = n
			}
		}
		events := pipe.Recent(limit)
		if events == nil {
			events = []model.Event{}
		}
		writeJSON(w, http.StatusOK, map[string]any{"count": len(events), "events": events})
	})

	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("X-Content-Type-Options", "nosniff")
		w.Header().Set("X-Frame-Options", "DENY")
		mux.ServeHTTP(w, r)
	})
}

// NewHTTPServer wraps the handler with production timeouts.
func NewHTTPServer(addr string, handler http.Handler) *http.Server {
	return &http.Server{
		Addr:              addr,
		Handler:           handler,
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       10 * time.Second,
		WriteTimeout:      15 * time.Second,
		IdleTimeout:       60 * time.Second,
	}
}

func writeJSON(w http.ResponseWriter, status int, payload any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(payload)
}
