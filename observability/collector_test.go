package observability

import (
	"context"
	"encoding/json"
	"errors"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/apadewar/nimbus/orchestrator"
	"github.com/apadewar/nimbus/storage"
)

type probe struct {
	sample            orchestrator.NodeTelemetry
	offline, overflow bool
}

func (p *probe) Sample(context.Context) (orchestrator.NodeTelemetry, error) {
	if p.offline {
		return orchestrator.NodeTelemetry{}, errors.New("offline")
	}
	return p.sample, nil
}

func (p *probe) Logs(_ context.Context, id string, since, until time.Time, limit int) ([]orchestrator.ContainerLog, error) {
	if p.overflow && limit > 250 {
		return nil, orchestrator.ErrLogWindowTooLarge
	}
	return []orchestrator.ContainerLog{{Timestamp: until.Add(-time.Millisecond), Line: id, Stream: "stdout"}}, nil
}

func TestCollectorFreshnessAndRecovery(t *testing.T) {
	kv, err := storage.Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer kv.Close()
	start := time.Now().UTC().Add(-time.Minute)
	source := &probe{overflow: true}
	update := func(i uint64) {
		source.sample = orchestrator.NodeTelemetry{At: start.Add(time.Duration(i) * time.Second), Containers: []orchestrator.ContainerTelemetry{
			{ID: "web-1", WorkloadID: "web", State: "running", Resources: &orchestrator.ContainerResources{
				CPUTime: i * 5, SystemCPUTime: i * 100, OnlineCPUs: 2, MemoryBytes: 1024,
			}},
			{ID: "web-2", WorkloadID: "web", State: "exited"},
		}}
	}
	read := func(context.Context) (orchestrator.ClusterOverview, error) {
		if source.offline {
			return orchestrator.ClusterOverview{}, errors.New("leader unavailable")
		}
		return orchestrator.ClusterOverview{LeaderID: "a", Term: 1, Workloads: []orchestrator.WorkloadStatus{
			{Spec: orchestrator.WorkloadSpec{ID: "web", DesiredState: orchestrator.Running, ReplicaCount: 1},
				Assignments: []orchestrator.Assignment{{NodeID: "a", ContainerID: "web-1", Status: orchestrator.Ready}}},
		}}, nil
	}
	store := NewStore(kv)
	c, err := NewCollector(store, map[string]orchestrator.TelemetrySource{"a": source}, read)
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	update(1)
	c.collect(ctx)
	initial := c.Snapshot()
	if initial.ObservedAt.IsZero() || !initial.Nodes["a"].Reachable || initial.Nodes["a"].LogError == "" {
		t.Fatalf("first view or missing overflow warning: %+v", initial)
	}
	logs, err := store.QueryLogs(ctx, LogQuery{ContainerID: "web-1", TimeRange: TimeRange{Start: start, End: time.Now()}})
	if err != nil || len(logs.Items) != 1 {
		t.Fatalf("smaller log request did not recover: %+v %v", logs, err)
	}
	if c.Snapshot().ObservedAt != initial.ObservedAt {
		t.Fatal("view fetch refreshed observation time")
	}
	source.offline = true
	c.collect(ctx)
	down := c.Snapshot()
	data, err := json.Marshal(down)
	var wire map[string]any
	if err != nil || json.Unmarshal(data, &wire) != nil || wire["observed_at"] == nil || !down.ObservedAt.After(initial.ObservedAt) ||
		down.ClusterReachable || down.Nodes["a"].Reachable || down.Nodes["a"].Sample == nil || !initial.Nodes["a"].Reachable {
		t.Fatalf("failed poll: %s, err=%v", data, err)
	}
	source.offline, source.overflow = false, false
	for _, i := range []uint64{3, 4} {
		update(i)
		c.collect(ctx)
	}
	if c.Snapshot().Nodes["a"].LogError != "" {
		t.Fatal("obsolete log warning")
	}
	for _, q := range []MetricQuery{{NodeID: "a", ContainerID: "web-1"}, {WorkloadID: "web"}} {
		q.Metric = CPUPercent
		q.TimeRange = TimeRange{Start: start, End: time.Now()}
		got, err := store.QueryMetrics(ctx, q)
		if err != nil || len(got.Items) != 1 || got.Items[0].Value != 10 {
			t.Fatalf("expected one CPU delta, excluding outage: %+v %v", got, err)
		}
	}
}

func TestExplicitInvalidLimits(t *testing.T) {
	for _, limit := range []string{"-1", "0", "bad", ""} {
		r := httptest.NewRequest("GET", "/v1/logs?start=2026-01-01T00:00:00Z&end=2026-01-01T00:01:00Z&limit="+limit, nil)
		if _, _, err := readQuery(r); !errors.Is(err, ErrInvalidQuery) {
			t.Fatalf("limit %q accepted", limit)
		}
	}
}
