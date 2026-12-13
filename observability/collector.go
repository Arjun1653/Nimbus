package observability

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"slices"
	"sync"
	"time"

	"github.com/apadewar/nimbus/orchestrator"
)

type ClusterSource func(context.Context) (orchestrator.ClusterOverview, error)

type NodeView struct {
	Reachable bool                        `json:"reachable"`
	Sample    *orchestrator.NodeTelemetry `json:"sample,omitempty"`
	LogError  string                      `json:"log_error,omitempty"`
}

type Event struct {
	At      time.Time `json:"at"`
	Message string    `json:"message"`
}

type Snapshot struct {
	ObservedAt       time.Time                     `json:"observed_at,omitzero"`
	Cluster          *orchestrator.ClusterOverview `json:"cluster,omitempty"`
	ClusterReachable bool                          `json:"cluster_reachable"`
	Nodes            map[string]NodeView           `json:"nodes"`
	Events           []Event                       `json:"events"`
}

type Collector struct {
	store   *Store
	sources map[string]orchestrator.TelemetrySource
	cluster ClusterSource
	mu      sync.RWMutex
	view    Snapshot
	// A single Run loop owns the per-container log cursors.
	logUntil map[string]time.Time
}

func NewCollector(store *Store, sources map[string]orchestrator.TelemetrySource, cluster ClusterSource) (*Collector, error) {
	if store == nil || len(sources) == 0 || cluster == nil {
		return nil, errors.New("collector requires storage, node agents and a control-plane source")
	}
	for id, source := range sources {
		if !validID(id) || source == nil {
			return nil, errors.New("invalid collector node source")
		}
	}
	return &Collector{store: store, sources: maps.Clone(sources), cluster: cluster, logUntil: make(map[string]time.Time),
		view: Snapshot{Nodes: make(map[string]NodeView), Events: []Event{}}}, nil
}

// Snapshot returns the latest observations. Samples and cluster values are
// immutable after publication.
func (c *Collector) Snapshot() Snapshot {
	c.mu.RLock()
	defer c.mu.RUnlock()
	result := c.view
	result.Nodes = maps.Clone(result.Nodes)
	result.Events = slices.Clone(result.Events)
	return result
}

func (c *Collector) Run(ctx context.Context, interval time.Duration) error {
	if interval <= 0 {
		return errors.New("collection interval must be positive")
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		c.collect(ctx)
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
		}
	}
}

func (c *Collector) collect(ctx context.Context) {
	previous := c.Snapshot()
	var wg sync.WaitGroup
	type sampledNode struct {
		id     string
		sample *orchestrator.NodeTelemetry
	}
	results := make(chan sampledNode, len(c.sources))
	for id, source := range c.sources {
		wg.Add(1)
		go func() {
			defer wg.Done()
			call, cancel := context.WithTimeout(ctx, 5*time.Second)
			defer cancel()
			sample, err := source.Sample(call)
			if err != nil || !validTimestamp(sample.At) {
				results <- sampledNode{id: id}
				return
			}
			if sample.Containers == nil {
				sample.Containers = []orchestrator.ContainerTelemetry{}
			}
			results <- sampledNode{id: id, sample: &sample}
		}()
	}
	call, cancel := context.WithTimeout(ctx, 3*time.Second)
	cluster, clusterErr := c.cluster(call)
	cancel()
	wg.Wait()
	close(results)
	next := previous
	next.ClusterReachable = clusterErr == nil
	next.Nodes = make(map[string]NodeView, len(c.sources))
	events := make([]Event, 0)
	at := time.Now().UTC()
	next.ObservedAt = at
	if clusterErr == nil {
		events = append(events, clusterEvents(previous.Cluster, cluster, at)...)
		next.Cluster = &cluster
	}
	for node := range results {
		prior, known := previous.Nodes[node.id]
		if node.sample == nil {
			next.Nodes[node.id] = NodeView{Sample: prior.Sample}
			if !known || prior.Reachable {
				events = append(events, Event{at, node.id + " telemetry unreachable"})
			}
			continue
		}
		if known && !prior.Reachable {
			events = append(events, Event{at, node.id + " telemetry recovered"})
		}
		view := NodeView{Reachable: true, Sample: node.sample}
		if !prior.Reachable {
			prior.Sample = nil
		}
		if err := c.recordSample(node.id, node.sample, prior.Sample); err != nil {
			slog.Warn("record node metrics", "node", node.id, "error", err)
		}
		next.Nodes[node.id] = view
	}
	if clusterErr == nil {
		if err := c.recordWorkloads(cluster.Workloads, next.Nodes, previous.Nodes, at); err != nil {
			slog.Warn("record workload metrics", "error", err)
		}
	}
	c.collectLogs(ctx, next.Nodes, at)
	next.Events = append(next.Events, events...)
	if len(next.Events) > 50 {
		next.Events = slices.Clone(next.Events[len(next.Events)-50:])
	}
	c.mu.Lock()
	c.view = next
	c.mu.Unlock()
}

func (c *Collector) recordSample(id string, sample, prior *orchestrator.NodeTelemetry) error {
	write := func(metric, container string, value float64) error {
		return c.store.RecordMetric(MetricPoint{Metric: metric, NodeID: id, ContainerID: container, Timestamp: sample.At, Value: value})
	}
	var errs []error
	errs = append(errs, write(CPUPercent, "", sample.CPUPercent), write(MemoryBytes, "", float64(sample.MemoryBytes)))
	previous := make(map[string]*orchestrator.ContainerResources)
	if prior != nil {
		for _, entry := range prior.Containers {
			previous[entry.ID] = entry.Resources
		}
	}
	running := 0
	for _, entry := range sample.Containers {
		status := 0.0
		if entry.State == "running" {
			running++
			status = 1
		}
		errs = append(errs, write(ContainerRunning, entry.ID, status))
		if r := entry.Resources; r != nil {
			errs = append(errs, write(MemoryBytes, entry.ID, float64(r.MemoryBytes)))
			if percent, ok := utilization(r, previous[entry.ID]); ok {
				errs = append(errs, write(CPUPercent, entry.ID, percent))
			}
		}
	}
	return errors.Join(append(errs, write(ContainersRunning, "", float64(running)))...)
}

func utilization(current, prior *orchestrator.ContainerResources) (float64, bool) {
	if prior == nil || current.SystemCPUTime <= prior.SystemCPUTime || current.CPUTime < prior.CPUTime || current.OnlineCPUs == 0 {
		return 0, false
	}
	return float64(current.CPUTime-prior.CPUTime) / float64(current.SystemCPUTime-prior.SystemCPUTime) * float64(current.OnlineCPUs) * 100, true
}

func (c *Collector) recordWorkloads(workloads []orchestrator.WorkloadStatus, current, previous map[string]NodeView, at time.Time) error {
	resources := make(map[string]*orchestrator.ContainerResources)
	prior := make(map[string]*orchestrator.ContainerResources)
	for id, view := range current {
		if !view.Reachable || view.Sample == nil {
			continue
		}
		for _, container := range view.Sample.Containers {
			if container.State == "running" && container.Resources != nil {
				resources[container.ID] = container.Resources
			}
		}
		if earlier := previous[id].Sample; previous[id].Reachable && earlier != nil {
			for _, container := range earlier.Containers {
				prior[container.ID] = container.Resources
			}
		}
	}
	var errs []error
	for _, workload := range workloads {
		var cpu, memory float64
		var haveCPU, haveMemory bool
		for _, assignment := range workload.Assignments {
			if r := resources[assignment.ContainerID]; assignment.Status == orchestrator.Ready && r != nil {
				memory += float64(r.MemoryBytes)
				haveMemory = true
				if percent, ok := utilization(r, prior[assignment.ContainerID]); ok {
					cpu += percent
					haveCPU = true
				}
			}
		}
		if haveCPU {
			errs = append(errs, c.store.RecordMetric(MetricPoint{Metric: CPUPercent, WorkloadID: workload.Spec.ID, Timestamp: at, Value: cpu}))
		}
		if haveMemory {
			errs = append(errs, c.store.RecordMetric(MetricPoint{Metric: MemoryBytes, WorkloadID: workload.Spec.ID, Timestamp: at, Value: memory}))
		}
	}
	return errors.Join(errs...)
}

// Bound the whole log pass. A slow log stream must not stall health updates
// for two seconds per container. Workers only write their own job results.
func (c *Collector) collectLogs(ctx context.Context, nodes map[string]NodeView, at time.Time) {
	type job struct {
		node, id     string
		since, until time.Time
		complete     bool
		err          error
	}
	var jobs []job
	for node, view := range nodes {
		if !view.Reachable || view.Sample == nil {
			continue
		}
		for _, entry := range view.Sample.Containers {
			jobs = append(jobs, job{node: node, id: entry.ID, since: c.logUntil[entry.ID], until: view.Sample.At})
		}
	}
	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	queue := make(chan *job, len(jobs))
	for i := range jobs {
		queue <- &jobs[i]
	}
	close(queue)
	var wg sync.WaitGroup
	for range min(8, len(jobs)) {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := range queue {
				j.complete, j.err = c.recordLogs(ctx, j.node, j.id, j.since, j.until)
			}
		}()
	}
	wg.Wait()
	for _, j := range jobs {
		if j.complete {
			c.logUntil[j.id] = j.until
		}
		if j.err != nil {
			view := nodes[j.node]
			view.LogError = "Some container logs could not be collected"
			nodes[j.node] = view
			slog.Warn("collect container logs", "container", j.id, "error", j.err)
		}
	}
	for id, until := range c.logUntil {
		if at.Sub(until) > 10*time.Minute {
			delete(c.logUntil, id)
		}
	}
}

func (c *Collector) recordLogs(ctx context.Context, node, container string, since, until time.Time) (bool, error) {
	if err := ctx.Err(); err != nil {
		return false, err
	}
	if since.IsZero() {
		since = until.Add(-5 * time.Minute)
	}
	if !since.Before(until) {
		return false, nil
	}
	pageSize := 500
	logs, err := c.sources[node].Logs(ctx, container, since, until, pageSize)
	for errors.Is(err, orchestrator.ErrLogWindowTooLarge) && pageSize > 1 && ctx.Err() == nil {
		pageSize /= 2
		logs, err = c.sources[node].Logs(ctx, container, since, until, pageSize)
	}
	if err != nil {
		return false, err
	}
	for _, log := range logs {
		if err := ctx.Err(); err != nil {
			return false, err
		}
		if err := c.store.RecordLog(LogEntry{NodeID: node, ContainerID: container, Timestamp: log.Timestamp, Stream: log.Stream, Line: log.Line}); err != nil {
			return false, err
		}
	}
	if pageSize < 500 || len(logs) >= pageSize {
		return true, errors.New("log poll reached its size or line limit; earlier entries may be missing")
	}
	return true, nil
}

func clusterEvents(before *orchestrator.ClusterOverview, after orchestrator.ClusterOverview, at time.Time) []Event {
	var events []Event
	if after.LeaderID != "" && (before == nil || before.LeaderID != after.LeaderID || before.Term != after.Term) {
		events = append(events, Event{at, fmt.Sprintf("%s is Raft leader, term %d", after.LeaderID, after.Term)})
	}
	old := make(map[orchestrator.ReplicaID]string)
	if before != nil {
		for _, workload := range before.Workloads {
			for _, assignment := range workload.Assignments {
				old[assignment.ReplicaID] = assignment.NodeID
			}
		}
	}
	for _, workload := range after.Workloads {
		for _, assignment := range workload.Assignments {
			if previous := old[assignment.ReplicaID]; previous != "" && assignment.NodeID != "" && previous != assignment.NodeID {
				events = append(events, Event{at, fmt.Sprintf("%s replica %d moved from %s to %s", workload.Spec.ID, assignment.Slot+1, previous, assignment.NodeID)})
			}
		}
	}
	return events
}
