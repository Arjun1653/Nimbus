package orchestrator

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/moby/moby/api/pkg/stdcopy"
	"github.com/moby/moby/api/types/container"
	"github.com/moby/moby/client"
	"github.com/shirou/gopsutil/v4/cpu"
	"github.com/shirou/gopsutil/v4/mem"
)

// NodeTelemetry is a point-in-time observation of an agent and its containers.
type NodeTelemetry struct {
	At          time.Time            `json:"at"`
	CPUPercent  float64              `json:"cpu_percent"`
	MemoryBytes uint64               `json:"memory_bytes"`
	MemoryTotal uint64               `json:"memory_total"`
	Containers  []ContainerTelemetry `json:"containers"`
}

type ContainerTelemetry struct {
	ID         string              `json:"id"`
	WorkloadID string              `json:"workload_id"`
	State      string              `json:"state"`
	Resources  *ContainerResources `json:"resources,omitempty"`
}

// ContainerResources uses Docker's cumulative Linux CPU counters. CPU
// utilization is calculated by the collector over successive samples.
type ContainerResources struct {
	CPUTime       uint64 `json:"cpu_time"`
	SystemCPUTime uint64 `json:"system_cpu_time"`
	OnlineCPUs    uint32 `json:"online_cpus"`
	MemoryBytes   uint64 `json:"memory_bytes"`
}

type ContainerLog struct {
	Timestamp time.Time `json:"timestamp"`
	Stream    string    `json:"stream"`
	Line      string    `json:"line"`
}

type TelemetrySource interface {
	Sample(context.Context) (NodeTelemetry, error)
	Logs(ctx context.Context, containerID string, since, until time.Time, limit int) ([]ContainerLog, error)
}

var _ TelemetrySource = (*DockerAgent)(nil)

func (a *DockerAgent) Sample(ctx context.Context) (NodeTelemetry, error) {
	managed, err := a.containers(ctx)
	if err != nil {
		return NodeTelemetry{}, err
	}
	usage, err := cpu.PercentWithContext(ctx, 100*time.Millisecond, false)
	if err != nil {
		return NodeTelemetry{}, err
	}
	if len(usage) == 0 {
		return NodeTelemetry{}, errors.New("no host CPU sample available")
	}
	memory, err := mem.VirtualMemoryWithContext(ctx)
	if err != nil {
		return NodeTelemetry{}, err
	}
	sample := NodeTelemetry{
		At: time.Now().UTC(), CPUPercent: usage[0], MemoryBytes: memory.Used, MemoryTotal: memory.Total,
		Containers: make([]ContainerTelemetry, 0, len(managed)),
	}
	var wg sync.WaitGroup
	slots := make(chan struct{}, 8)
	for _, current := range managed {
		idx := len(sample.Containers)
		sample.Containers = append(sample.Containers, ContainerTelemetry{
			ID: current.id, WorkloadID: current.spec.WorkloadID, State: string(current.state),
		})
		if current.state != container.StateRunning {
			continue
		}
		// Keep a pointer into the preallocated slice, which will not grow.
		entry := &sample.Containers[idx]
		wg.Add(1)
		go func() {
			defer wg.Done()
			select {
			case slots <- struct{}{}:
			case <-ctx.Done():
				return
			}
			defer func() { <-slots }()
			entry.Resources = a.readContainerResources(ctx, current.id)
		}()
	}
	wg.Wait()
	return sample, ctx.Err()
}

func (a *DockerAgent) readContainerResources(ctx context.Context, id string) *ContainerResources {
	stream, err := a.docker.ContainerStats(ctx, id, client.ContainerStatsOptions{})
	if err != nil {
		return nil
	}
	defer stream.Body.Close()
	var stats container.StatsResponse
	if err := json.NewDecoder(io.LimitReader(stream.Body, 1<<20)).Decode(&stats); err != nil {
		return nil
	}
	memory := stats.MemoryStats.Usage
	if memory == 0 {
		memory = stats.MemoryStats.PrivateWorkingSet
	}
	return &ContainerResources{
		CPUTime: stats.CPUStats.CPUUsage.TotalUsage, SystemCPUTime: stats.CPUStats.SystemUsage,
		OnlineCPUs: stats.CPUStats.OnlineCPUs, MemoryBytes: memory,
	}
}

var ErrLogWindowTooLarge = errors.New("container log window exceeds 2 MiB")

func (a *DockerAgent) Logs(ctx context.Context, id string, since, until time.Time, limit int) ([]ContainerLog, error) {
	if limit < 1 || limit > 2000 || !since.Before(until) {
		return nil, errors.New("invalid container log query")
	}
	managed, err := a.containers(ctx)
	if err != nil {
		return nil, err
	}
	owned := false
	for _, current := range managed {
		if current.id == id {
			owned = true
			break
		}
	}
	if !owned {
		return nil, ErrContainerNotFound
	}
	stream, err := a.docker.ContainerLogs(ctx, id, client.ContainerLogsOptions{
		ShowStdout: true, ShowStderr: true, Timestamps: true,
		Since: since.Format(time.RFC3339Nano), Until: until.Format(time.RFC3339Nano), Tail: strconv.Itoa(limit),
	})
	if err != nil {
		return nil, err
	}
	defer stream.Close()
	const maxLogBytes = 2 << 20
	data, err := io.ReadAll(io.LimitReader(stream, maxLogBytes+1))
	if err != nil {
		return nil, err
	}
	if len(data) > maxLogBytes {
		return nil, ErrLogWindowTooLarge
	}
	// Nimbus containers are created without a TTY.
	var stdout, stderr bytes.Buffer
	if _, err := stdcopy.StdCopy(&stdout, &stderr, bytes.NewReader(data)); err != nil {
		return nil, err
	}
	logs := make([]ContainerLog, 0)
	for _, source := range []struct{ stream, body string }{{"stdout", stdout.String()}, {"stderr", stderr.String()}} {
		for _, line := range strings.Split(source.body, "\n") {
			timestamp, message, ok := strings.Cut(line, " ")
			if !ok {
				continue
			}
			at, err := time.Parse(time.RFC3339Nano, timestamp)
			if err == nil && !at.Before(since) && at.Before(until) {
				logs = append(logs, ContainerLog{Timestamp: at, Stream: source.stream, Line: message})
			}
		}
	}
	return logs, nil
}
