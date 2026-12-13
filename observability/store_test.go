package observability

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/apadewar/nimbus/storage"
)

func TestStoreWindowsAndLogReplay(t *testing.T) {
	dir := t.TempDir()
	kv, err := storage.Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	store := NewStore(kv)
	start := time.Date(2026, 12, 12, 0, 0, 0, 0, time.UTC)
	for i := range 5 {
		for _, id := range []string{"node-a", "node-b"} {
			if err := store.RecordMetric(MetricPoint{Metric: CPUPercent, NodeID: id, Timestamp: start.Add(time.Duration(i) * time.Second), Value: float64(i)}); err != nil {
				t.Fatal(err)
			}
		}
	}
	log := LogEntry{NodeID: "node-a", ContainerID: "container-a", Stream: "stdout", Line: "ready", Timestamp: start}
	for range 2 {
		if err := store.RecordLog(log); err != nil {
			t.Fatal(err)
		}
	}
	if err := kv.Close(); err != nil {
		t.Fatal(err)
	}
	kv, err = storage.Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer kv.Close()
	store = NewStore(kv)
	window := TimeRange{Start: start, End: start.Add(4 * time.Second)}
	metrics, err := store.QueryMetrics(context.Background(), MetricQuery{NodeID: "node-a", Metric: CPUPercent, TimeRange: window, Limit: 2})
	if err != nil || !metrics.Truncated || len(metrics.Items) != 2 || metrics.Items[0].Value != 2 || metrics.Items[1].Value != 3 {
		t.Fatalf("ordered half-open window: %+v, %v", metrics, err)
	}
	logs, err := store.QueryLogs(context.Background(), LogQuery{ContainerID: "container-a", TimeRange: window})
	if err != nil || len(logs.Items) != 1 || logs.Items[0] != log {
		t.Fatalf("log was duplicated or failed to survive reopen: %+v, %v", logs, err)
	}
}

func BenchmarkTelemetryIngest(b *testing.B) {
	kv, err := storage.Open(b.TempDir())
	if err != nil {
		b.Fatal(err)
	}
	defer kv.Close()
	store := NewStore(kv)
	start := time.Now().UTC()
	nodes := []string{"node-a", "node-b", "node-c"}
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		index := i % len(nodes)
		at := start.Add(time.Duration(i) * time.Millisecond)
		if err := store.RecordMetric(MetricPoint{Metric: CPUPercent, NodeID: nodes[index], Timestamp: at, Value: 35}); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkTelemetryQueryOneHour(b *testing.B) {
	kv, err := storage.Open(b.TempDir())
	if err != nil {
		b.Fatal(err)
	}
	defer kv.Close()
	store := NewStore(kv)
	start := time.Now().UTC().Truncate(time.Hour)
	// 1,200 points at three-second intervals for each of three nodes.
	for i := range 1200 {
		for node := range 3 {
			if err := store.RecordMetric(MetricPoint{Metric: MemoryBytes, NodeID: fmt.Sprint("node-", node), Timestamp: start.Add(time.Duration(3*i) * time.Second), Value: 33554432}); err != nil {
				b.Fatal(err)
			}
		}
	}
	q := MetricQuery{NodeID: "node-1", Metric: MemoryBytes, TimeRange: TimeRange{Start: start, End: start.Add(time.Hour)}, Limit: 1200}
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := store.QueryMetrics(context.Background(), q); err != nil {
			b.Fatal(err)
		}
	}
}
