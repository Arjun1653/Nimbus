// Package observability collects, stores, and queries Nimbus telemetry.
package observability

import (
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"strings"
	"time"

	"github.com/apadewar/nimbus/storage"
)

const (
	CPUPercent        = "cpu_percent"
	MemoryBytes       = "memory_bytes"
	ContainersRunning = "containers_running"
	ContainerRunning  = "container_running"
)

var ErrInvalidQuery = errors.New("invalid telemetry query")

type MetricPoint struct {
	Metric      string    `json:"metric"`
	NodeID      string    `json:"node_id"`
	ContainerID string    `json:"container_id,omitempty"`
	WorkloadID  string    `json:"workload_id,omitempty"`
	Timestamp   time.Time `json:"timestamp"`
	Value       float64   `json:"value"`
}

type LogEntry struct {
	NodeID        string    `json:"node_id"`
	ContainerID   string    `json:"container_id"`
	Timestamp     time.Time `json:"timestamp"`
	Stream        string    `json:"stream"`
	Line          string    `json:"line"`
	LineTruncated bool      `json:"line_truncated,omitempty"`
}

type TimeRange struct {
	Start, End time.Time
}

type MetricQuery struct {
	NodeID, Metric, ContainerID, WorkloadID string
	TimeRange
	Limit int
}

type LogQuery struct {
	ContainerID string
	TimeRange
	Limit int
}

// Results contains the newest matching records in chronological order.
type Results[T any] struct {
	Items     []T  `json:"items"`
	Truncated bool `json:"truncated"`
}

type QueryAPI interface {
	QueryMetrics(context.Context, MetricQuery) (Results[MetricPoint], error)
	QueryLogs(context.Context, LogQuery) (Results[LogEntry], error)
}

type Store struct {
	kv storage.KV
}

func NewStore(kv storage.KV) *Store { return &Store{kv: kv} }

var _ QueryAPI = (*Store)(nil)

func segment(value string) string { return base64.RawURLEncoding.EncodeToString([]byte(value)) }

func metricPrefix(node, name, container string) string {
	return "m/" + segment(node) + "/" + segment(name) + "/" + segment(container) + "/"
}

func workloadMetricPrefix(workload, name string) string {
	return "w/" + segment(workload) + "/" + segment(name) + "/"
}

func logPrefix(container string) string { return "l/" + segment(container) + "/" }

func timestampKey(at time.Time) string { return fmt.Sprintf("%016x", at.UnixNano()) }

func validTimestamp(at time.Time) bool {
	return !at.Before(time.Unix(0, 0)) && at.Before(time.Unix(0, math.MaxInt64))
}

func validID(value string) bool { return len(value) > 0 && len(value) <= 256 }

func (s *Store) RecordMetric(p MetricPoint) error {
	prefix, scopeOK := metricScope(p.NodeID, p.Metric, p.ContainerID, p.WorkloadID)
	if !scopeOK || !validTimestamp(p.Timestamp) ||
		math.IsNaN(p.Value) || math.IsInf(p.Value, 0) {
		return errors.New("invalid metric point")
	}
	data, err := json.Marshal(p)
	if err != nil {
		return err
	}
	return s.kv.Put([]byte(prefix+timestampKey(p.Timestamp)), data)
}

// RecordLog is safe to retry with the same entry after an interrupted poll.
func (s *Store) RecordLog(log LogEntry) error {
	if !validID(log.NodeID) || !validID(log.ContainerID) || !validTimestamp(log.Timestamp) ||
		(log.Stream != "stdout" && log.Stream != "stderr") || len(log.Line) > 2<<20 {
		return errors.New("invalid log entry")
	}
	const maxLineBytes = 16 << 10
	if len(log.Line) > maxLineBytes {
		log.Line = strings.ToValidUTF8(log.Line[:maxLineBytes], "")
		log.LineTruncated = true
	}
	data, err := json.Marshal(log)
	if err != nil {
		return err
	}
	key := []byte(logPrefix(log.ContainerID) + timestampKey(log.Timestamp) + fmt.Sprintf("/%x", sha256.Sum256(data)))
	if _, found, err := s.kv.Get(key); err != nil || found {
		return err
	}
	return s.kv.Put(key, data)
}

func (s *Store) QueryMetrics(ctx context.Context, q MetricQuery) (Results[MetricPoint], error) {
	prefix, ok := metricScope(q.NodeID, q.Metric, q.ContainerID, q.WorkloadID)
	if !ok {
		return Results[MetricPoint]{}, ErrInvalidQuery
	}
	return query[MetricPoint](ctx, s.kv, prefix, q.TimeRange, q.Limit)
}

func (s *Store) QueryLogs(ctx context.Context, q LogQuery) (Results[LogEntry], error) {
	if !validID(q.ContainerID) || q.Limit > 500 {
		return Results[LogEntry]{}, ErrInvalidQuery
	}
	return query[LogEntry](ctx, s.kv, logPrefix(q.ContainerID), q.TimeRange, q.Limit)
}

func metricScope(node, metric, container, workload string) (string, bool) {
	if !validID(metric) {
		return "", false
	}
	if workload != "" {
		return workloadMetricPrefix(workload, metric), validID(workload) && node == "" && container == ""
	}
	return metricPrefix(node, metric, container), validID(node) && len(container) <= 256
}

func query[T any](ctx context.Context, kv storage.KV, prefix string, window TimeRange, limit int) (Results[T], error) {
	if limit == 0 {
		limit = 500
	}
	if limit < 1 || limit > 5000 || !validTimestamp(window.Start) || !validTimestamp(window.End) ||
		!window.Start.Before(window.End) || window.End.Sub(window.Start) > 24*time.Hour {
		return Results[T]{}, ErrInvalidQuery
	}
	if err := ctx.Err(); err != nil {
		return Results[T]{}, err
	}
	it, err := kv.RangeScan([]byte(prefix+timestampKey(window.Start)), []byte(prefix+timestampKey(window.End)))
	if err != nil {
		return Results[T]{}, err
	}
	defer it.Close()
	items := make([]T, 0, limit)
	count := 0
	for it.Next() {
		if err := ctx.Err(); err != nil {
			return Results[T]{}, err
		}
		var item T
		if err := json.Unmarshal(it.Value(), &item); err != nil {
			return Results[T]{}, fmt.Errorf("decode telemetry: %w", err)
		}
		if len(items) < limit {
			items = append(items, item)
		} else {
			items[count%limit] = item
		}
		count++
	}
	if count <= limit {
		return Results[T]{Items: items}, nil
	}
	start := count % limit
	ordered := append(make([]T, 0, limit), items[start:]...)
	ordered = append(ordered, items[:start]...)
	return Results[T]{Items: ordered, Truncated: true}, nil
}
