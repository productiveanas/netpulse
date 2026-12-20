package telemetry

import (
	"context"
	"io"
	"net/http"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/exporters/stdout/stdouttrace"
	"go.opentelemetry.io/otel/sdk/resource"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	semconv "go.opentelemetry.io/otel/semconv/v1.26.0"
	"go.opentelemetry.io/otel/trace"
)

// Metrics owns an isolated Prometheus registry for NetPulse.
type Metrics struct {
	Registry       *prometheus.Registry
	EventsIngested prometheus.Counter
	EventsFlushed  prometheus.Counter
	EventsRejected *prometheus.CounterVec
	BatchesFlushed prometheus.Counter
	QueueDepth     prometheus.Gauge
	IngestLatency  prometheus.Histogram
	FlushLatency   prometheus.Histogram
}

// NewMetrics registers all NetPulse operational metrics.
func NewMetrics() *Metrics {
	reg := prometheus.NewRegistry()
	m := &Metrics{
		Registry: reg,
		EventsIngested: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "netpulse_events_ingested_total",
			Help: "Total number of valid telemetry events accepted into the bounded intake queue.",
		}),
		EventsFlushed: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "netpulse_events_flushed_total",
			Help: "Total number of telemetry events durably written to broker and storage.",
		}),
		EventsRejected: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "netpulse_events_rejected_total",
			Help: "Total number of telemetry events rejected before queueing.",
		}, []string{"reason"}),
		BatchesFlushed: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "netpulse_batches_flushed_total",
			Help: "Total number of batches flushed by background workers.",
		}),
		QueueDepth: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "netpulse_queue_depth",
			Help: "Current number of batches waiting inside the bounded intake channel.",
		}),
		IngestLatency: prometheus.NewHistogram(prometheus.HistogramOpts{
			Name:    "netpulse_ingest_latency_seconds",
			Help:    "Latency of intake validation and queue enqueueing.",
			Buckets: []float64{0.0005, 0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0},
		}),
		FlushLatency: prometheus.NewHistogram(prometheus.HistogramOpts{
			Name:    "netpulse_flush_latency_seconds",
			Help:    "Latency of persisting a batch to broker and storage.",
			Buckets: []float64{0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5},
		}),
	}
	reg.MustRegister(
		m.EventsIngested,
		m.EventsFlushed,
		m.EventsRejected,
		m.BatchesFlushed,
		m.QueueDepth,
		m.IngestLatency,
		m.FlushLatency,
	)
	return m
}

// Handler returns the Prometheus HTTP scrape handler.
func (m *Metrics) Handler() http.Handler {
	return promhttp.HandlerFor(m.Registry, promhttp.HandlerOpts{})
}

// InitTracer initializes OpenTelemetry tracing and returns a tracer plus shutdown hook.
func InitTracer(ctx context.Context, stdout bool) (trace.Tracer, func(context.Context) error, error) {
	var opts []stdouttrace.Option
	if !stdout {
		opts = append(opts, stdouttrace.WithWriter(io.Discard))
	} else {
		opts = append(opts, stdouttrace.WithPrettyPrint())
	}
	exp, err := stdouttrace.New(opts...)
	if err != nil {
		return nil, nil, err
	}
	res, err := resource.New(ctx,
		resource.WithAttributes(semconv.ServiceName("netpulse")),
	)
	if err != nil {
		return nil, nil, err
	}
	tp := sdktrace.NewTracerProvider(
		sdktrace.WithBatcher(exp),
		sdktrace.WithResource(res),
	)
	otel.SetTracerProvider(tp)
	return tp.Tracer("github.com/productiveanas/netpulse"), tp.Shutdown, nil
}
