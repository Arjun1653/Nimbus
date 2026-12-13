package orchestrator

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strconv"

	"github.com/containerd/errdefs"
	"github.com/moby/moby/api/types/container"
	"github.com/moby/moby/client"
)

const (
	labelOwner    = "io.nimbus.owner"
	labelWorkload = "io.nimbus.workload"
	labelSlot     = "io.nimbus.slot"
	labelImage    = "io.nimbus.image"
	labelCPU      = "io.nimbus.cpu-millis"
	labelMemory   = "io.nimbus.memory-bytes"
	labelRestart  = "io.nimbus.restart-version"
)

var ErrStaleTerm = errors.New("orchestrator: stale control-plane term")

// DockerAgent manages containers on one Docker Engine. Use a stable cluster ID,
// node ID, and state directory. Run one agent per identity.
type DockerAgent struct {
	docker   *client.Client
	owner    string
	termPath string
	term     uint64
	gate     chan struct{}
}

var _ NodeAgent = (*DockerAgent)(nil)

// NewDockerAgent opens a Docker Engine client and restores the accepted term.
// The client uses the configured Docker environment unless overridden by opts.
func NewDockerAgent(clusterID, nodeID, stateDir string, opts ...client.Opt) (*DockerAgent, error) {
	if !workloadIDPattern.MatchString(clusterID) || !workloadIDPattern.MatchString(nodeID) || stateDir == "" {
		return nil, errors.New("orchestrator: cluster and node IDs must be DNS labels and state directory is required")
	}
	sum := sha256.Sum256([]byte(clusterID + "/" + nodeID))
	owner := hex.EncodeToString(sum[:12])
	if err := os.MkdirAll(stateDir, 0700); err != nil {
		return nil, err
	}
	path := filepath.Join(stateDir, owner+".term")
	var term uint64
	data, err := os.ReadFile(path)
	if err == nil {
		term, err = strconv.ParseUint(string(data), 10, 64)
		if err != nil || term == 0 {
			return nil, errors.New("orchestrator: invalid saved agent term")
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		return nil, err
	}
	docker, err := client.New(append([]client.Opt{client.FromEnv}, opts...)...)
	if err != nil {
		return nil, err
	}
	return &DockerAgent{docker: docker, owner: owner, termPath: path, term: term, gate: make(chan struct{}, 1)}, nil
}

func (a *DockerAgent) Close() error { return a.docker.Close() }

type managedContainer struct {
	spec  ContainerSpec
	id    string
	state container.ContainerState
}

func (a *DockerAgent) containers(ctx context.Context) (map[ReplicaID]managedContainer, error) {
	result, err := a.docker.ContainerList(ctx, client.ContainerListOptions{
		All: true, Filters: client.Filters{}.Add("label", labelOwner+"="+a.owner),
	})
	if err != nil {
		return nil, err
	}
	managed := make(map[ReplicaID]managedContainer, len(result.Items))
	for _, item := range result.Items {
		labels := item.Labels
		if labels[labelOwner] != a.owner {
			continue
		}
		slot, slotErr := strconv.Atoi(labels[labelSlot])
		cpu, cpuErr := strconv.ParseUint(labels[labelCPU], 10, 64)
		memory, memoryErr := strconv.ParseUint(labels[labelMemory], 10, 64)
		restart, restartErr := strconv.ParseUint(labels[labelRestart], 10, 64)
		id := ReplicaID{WorkloadID: labels[labelWorkload], Slot: slot}
		if !workloadIDPattern.MatchString(id.WorkloadID) || slotErr != nil || slot < 0 || slot >= maxReplicas ||
			cpuErr != nil || memoryErr != nil || labels[labelImage] == "" || (labels[labelRestart] != "" && restartErr != nil) {
			return nil, fmt.Errorf("orchestrator: invalid ownership metadata on container %s", item.ID)
		}
		if _, exists := managed[id]; exists {
			return nil, fmt.Errorf("orchestrator: duplicate managed container for %+v", id)
		}
		managed[id] = managedContainer{
			spec: ContainerSpec{ReplicaID: id, Image: labels[labelImage], Resources: ResourceHints{CPUMillis: cpu, MemoryBytes: memory}, RestartVersion: restart},
			id:   item.ID, state: item.State,
		}
	}
	return managed, nil
}

func (a *DockerAgent) Observe(ctx context.Context) (map[ReplicaID]ContainerState, error) {
	managed, err := a.containers(ctx)
	if err != nil {
		return nil, err
	}
	report := make(map[ReplicaID]ContainerState, len(managed))
	for id, current := range managed {
		status := Failed
		switch current.state {
		case container.StateRunning:
			status = Ready
		case container.StateCreated, container.StateRestarting:
			status = Pending
		}
		report[id] = ContainerState{ContainerSpec: current.spec, ContainerID: current.id, Status: status}
	}
	return report, nil
}

func (a *DockerAgent) Apply(ctx context.Context, term uint64, desired []ContainerSpec) error {
	select {
	case <-ctx.Done():
		return ctx.Err()
	case a.gate <- struct{}{}:
	}
	defer func() { <-a.gate }()
	if err := ctx.Err(); err != nil {
		return err
	}
	if term == 0 || term < a.term {
		return ErrStaleTerm
	}
	requested := make(map[ReplicaID]bool, len(desired))
	for _, spec := range desired {
		if spec.Slot < 0 || spec.Slot >= maxReplicas || requested[spec.ReplicaID] {
			return fmt.Errorf("orchestrator: invalid or duplicate replica %+v", spec.ReplicaID)
		}
		workload := WorkloadSpec{ID: spec.WorkloadID, Image: spec.Image, ResourceHints: spec.Resources, DesiredState: Running}
		if err := workload.validate(); err != nil {
			return err
		}
		requested[spec.ReplicaID] = true
	}
	if term > a.term {
		if err := a.saveTerm(term); err != nil {
			return err
		}
		a.term = term
	}
	managed, err := a.containers(ctx)
	if err != nil {
		return err
	}
	var errs []error
	for id, current := range managed {
		if !requested[id] {
			if err := a.remove(ctx, current); err != nil {
				errs = append(errs, fmt.Errorf("remove obsolete replica %+v: %w", id, err))
			}
		}
	}
	for _, spec := range desired {
		if err := a.ensure(ctx, spec, managed[spec.ReplicaID]); err != nil {
			errs = append(errs, fmt.Errorf("ensure replica %+v: %w", spec.ReplicaID, err))
		}
	}
	return errors.Join(errs...)
}

func (a *DockerAgent) ensure(ctx context.Context, spec ContainerSpec, current managedContainer) error {
	if current.id != "" && current.spec == spec {
		switch current.state {
		case container.StateRunning, container.StateRestarting, container.StateRemoving:
			return nil
		case container.StatePaused:
			_, err := a.docker.ContainerUnpause(ctx, current.id, client.ContainerUnpauseOptions{})
			return err
		case container.StateCreated, container.StateExited:
			_, err := a.docker.ContainerStart(ctx, current.id, client.ContainerStartOptions{})
			return err
		}
	}
	if _, err := a.docker.ImageInspect(ctx, spec.Image); err != nil {
		if !errdefs.IsNotFound(err) {
			return err
		}
		pull, err := a.docker.ImagePull(ctx, spec.Image, client.ImagePullOptions{})
		if err != nil {
			return err
		}
		if err := pull.Wait(ctx); err != nil {
			return err
		}
	}
	if current.id != "" {
		if err := a.remove(ctx, current); err != nil {
			return err
		}
	}
	created, err := a.docker.ContainerCreate(ctx, client.ContainerCreateOptions{
		Name: fmt.Sprintf("nimbus-%s-%s-%d", a.owner, spec.WorkloadID, spec.Slot),
		Config: &container.Config{Image: spec.Image, Labels: map[string]string{
			labelOwner: a.owner, labelWorkload: spec.WorkloadID, labelSlot: strconv.Itoa(spec.Slot),
			labelImage: spec.Image, labelCPU: strconv.FormatUint(spec.Resources.CPUMillis, 10),
			labelMemory:  strconv.FormatUint(spec.Resources.MemoryBytes, 10),
			labelRestart: strconv.FormatUint(spec.RestartVersion, 10),
		}},
		HostConfig: &container.HostConfig{Resources: container.Resources{
			NanoCPUs: int64(spec.Resources.CPUMillis) * 1_000_000,
			Memory:   int64(spec.Resources.MemoryBytes),
		}},
	})
	if err != nil {
		return err
	}
	_, err = a.docker.ContainerStart(ctx, created.ID, client.ContainerStartOptions{})
	return err
}

func (a *DockerAgent) remove(ctx context.Context, current managedContainer) error {
	switch current.state {
	case container.StateRunning, container.StatePaused, container.StateRestarting:
		_, err := a.docker.ContainerStop(ctx, current.id, client.ContainerStopOptions{})
		if err != nil && !errdefs.IsNotFound(err) {
			return err
		}
	}
	_, err := a.docker.ContainerRemove(ctx, current.id, client.ContainerRemoveOptions{})
	if errdefs.IsNotFound(err) {
		return nil
	}
	return err
}

// Persist the term before executing any Docker changes. The old file survives
// until the replacement has been written and closed.
func (a *DockerAgent) saveTerm(term uint64) error {
	file, err := os.CreateTemp(filepath.Dir(a.termPath), ".term-*")
	if err != nil {
		return err
	}
	defer os.Remove(file.Name())
	_, writeErr := file.WriteString(strconv.FormatUint(term, 10))
	syncErr := file.Sync()
	if err := errors.Join(writeErr, syncErr, file.Close()); err != nil {
		return err
	}
	return os.Rename(file.Name(), a.termPath)
}
