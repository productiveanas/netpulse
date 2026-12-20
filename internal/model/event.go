package model

import (
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"math"
	"strings"
	"time"
)

// MaxBatchEvents caps the number of events accepted in a single request to protect memory.
const MaxBatchEvents = 500

// MaxTagsPerEvent bounds per-event cardinality metadata.
const MaxTagsPerEvent = 16

// MaxTagLen bounds each tag key and value length.
const MaxTagLen = 128

var validSeverities = map[string]struct{}{
	"debug":    {},
	"info":     {},
	"warn":     {},
	"error":    {},
	"critical": {},
}

// Event represents a single structured operational telemetry signal.
type Event struct {
	ID        string            `json:"id,omitempty"`
	Service   string            `json:"service"`
	Host      string            `json:"host"`
	Metric    string            `json:"metric"`
	Value     float64           `json:"value"`
	Severity  string            `json:"severity"`
	Timestamp string            `json:"timestamp,omitempty"`
	Tags      map[string]string `json:"tags,omitempty"`
}

// IngestBatch represents a batch submitted over HTTP or gRPC.
type IngestBatch struct {
	Events []Event `json:"events"`
}

// IngestResponse is returned when a batch is durably queued for processing.
type IngestResponse struct {
	Accepted int    `json:"accepted"`
	BatchID  string `json:"batch_id"`
	Status   string `json:"status"`
}

// HealthResponse reports service health and current intake queue utilization.
type HealthResponse struct {
	Status        string `json:"status"`
	QueueDepth    int    `json:"queue_depth"`
	QueueCapacity int    `json:"queue_capacity"`
}

// NormalizeAndValidate verifies every event in the batch and fills safe defaults.
func (b *IngestBatch) NormalizeAndValidate() error {
	if len(b.Events) == 0 {
		return errors.New("events batch must not be empty")
	}
	if len(b.Events) > MaxBatchEvents {
		return fmt.Errorf("batch exceeds maximum size of %d events", MaxBatchEvents)
	}
	nowRFC := time.Now().UTC().Format(time.RFC3339Nano)
	for i := range b.Events {
		ev := &b.Events[i]
		ev.Service = strings.TrimSpace(ev.Service)
		ev.Host = strings.TrimSpace(ev.Host)
		ev.Metric = strings.TrimSpace(ev.Metric)
		ev.Severity = strings.ToLower(strings.TrimSpace(ev.Severity))
		if ev.Service == "" || len(ev.Service) > 128 {
			return fmt.Errorf("events[%d]: service is required (max 128 chars)", i)
		}
		if ev.Host == "" || len(ev.Host) > 128 {
			return fmt.Errorf("events[%d]: host is required (max 128 chars)", i)
		}
		if ev.Metric == "" || len(ev.Metric) > 128 {
			return fmt.Errorf("events[%d]: metric is required (max 128 chars)", i)
		}
		if math.IsNaN(ev.Value) || math.IsInf(ev.Value, 0) {
			return fmt.Errorf("events[%d]: value must be a finite number", i)
		}
		if ev.Severity == "" {
			ev.Severity = "info"
		}
		if _, ok := validSeverities[ev.Severity]; !ok {
			return fmt.Errorf("events[%d]: invalid severity %q", i, ev.Severity)
		}
		if ev.Timestamp == "" {
			ev.Timestamp = nowRFC
		} else if _, err := time.Parse(time.RFC3339Nano, ev.Timestamp); err != nil {
			if _, err2 := time.Parse(time.RFC3339, ev.Timestamp); err2 != nil {
				return fmt.Errorf("events[%d]: timestamp must be RFC3339", i)
			}
		}
		if len(ev.Tags) > MaxTagsPerEvent {
			return fmt.Errorf("events[%d]: exceeds maximum of %d tags", i, MaxTagsPerEvent)
		}
		for k, v := range ev.Tags {
			if len(k) == 0 || len(k) > MaxTagLen || len(v) > MaxTagLen {
				return fmt.Errorf("events[%d]: tag %q exceeds length limits", i, k)
			}
		}
		if ev.ID == "" {
			ev.ID = NewID("ev")
		}
	}
	return nil
}

// NewID generates a collision-resistant random hex identifier with prefix.
func NewID(prefix string) string {
	var raw [8]byte
	if _, err := rand.Read(raw[:]); err != nil {
		return fmt.Sprintf("%s_%d", prefix, time.Now().UnixNano())
	}
	return prefix + "_" + hex.EncodeToString(raw[:])
}
