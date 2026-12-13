package orchestrator

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"testing"
	"time"

	"github.com/apadewar/nimbus/consensus"
	"github.com/apadewar/nimbus/storage"
)

type simulatedAgent struct {
	id         string
	down       bool
	containers map[ReplicaID]ContainerState
}

func (a *simulatedAgent) Observe(context.Context) (map[ReplicaID]ContainerState, error) {
	if a.down {
		return nil, errors.New("node unreachable")
	}
	return maps.Clone(a.containers), nil
}

func (a *simulatedAgent) Apply(_ context.Context, _ uint64, desired []ContainerSpec) error {
	if a.down {
		return errors.New("node unreachable")
	}
	a.containers = make(map[ReplicaID]ContainerState, len(desired))
	for _, spec := range desired {
		id := fmt.Sprintf("%s-%s-%d", a.id, spec.WorkloadID, spec.Slot)
		a.containers[spec.ReplicaID] = ContainerState{ContainerSpec: spec, ContainerID: id, Status: Ready}
	}
	return nil
}

func TestControllerReplicatedSubmissionAndRescheduling(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	store := openTestReplica(t, ctx)
	a := &simulatedAgent{id: "a"}
	b := &simulatedAgent{id: "b"}
	config := map[string]NodeAgent{"a": a, "b": b}
	opts := Options{AgentTimeout: time.Second, HeartbeatTimeout: 3 * time.Second}
	now := time.Now()
	newController := func() *Controller {
		t.Helper()
		c, err := NewController(store, config, opts)
		if err != nil {
			t.Fatal(err)
		}
		c.now = func() time.Time { return now }
		return c
	}
	c := newController()
	spec := WorkloadSpec{ID: "api", Image: "example/api:1", ReplicaCount: 2, ResourceHints: ResourceHints{CPUMillis: 100}}
	if err := c.SubmitWorkload(ctx, spec); err != nil {
		t.Fatal(err)
	}
	// Start another controller with no local workload cache.
	c = newController()
	reconcile := func() {
		t.Helper()
		if err := c.Reconcile(ctx); err != nil {
			t.Fatal(err)
		}
	}
	get := func() WorkloadStatus {
		t.Helper()
		s, err := c.GetWorkloadStatus(ctx, "api")
		if err != nil {
			t.Fatal(err)
		}
		return s
	}
	reconcile()
	reconcile()
	status := get()
	if len(status.Assignments) != 2 || status.Assignments[0].NodeID != "a" || status.Assignments[1].NodeID != "b" {
		t.Fatalf("initial placement: %+v", status.Assignments)
	}
	for _, assignment := range status.Assignments {
		if assignment.Status != Ready || assignment.ContainerID == "" {
			t.Fatalf("initial observation: %+v", assignment)
		}
	}
	first := status.Assignments[0].ReplicaID
	if a.containers[first].Resources != spec.ResourceHints {
		t.Fatal("resource hints did not reach the agent")
	}
	a.down = true
	reconcile()
	if slot := get().Assignments[0]; slot.NodeID != "a" || slot.Status != Pending {
		t.Fatalf("placement moved before heartbeat timeout: %+v", slot)
	}

	now = now.Add(opts.HeartbeatTimeout)
	reconcile()
	reconcile()
	if slot := get().Assignments[0]; slot.NodeID != "b" || slot.Status != Ready || slot.ReplicaID != first {
		t.Fatalf("replica did not move after heartbeat timeout: %+v", slot)
	}
	a.down = false
	reconcile()
	if len(a.containers) != 0 || len(b.containers) != 2 {
		t.Fatal("returning node kept stale placement or healthy node lost replicas")
	}
	spec.DesiredState = Stopped
	if err := c.SubmitWorkload(ctx, spec); err != nil {
		t.Fatal(err)
	}
	reconcile()
	if len(b.containers) != 0 || len(get().Assignments) != 0 {
		t.Fatal("stopped workload still has containers or assignments")
	}
}

func openTestReplica(t *testing.T, ctx context.Context) *consensus.Replica {
	t.Helper()
	logKV, err := storage.Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = logKV.Close() })
	state, err := consensus.OpenState(logKV)
	if err != nil {
		t.Fatal(err)
	}
	node, err := consensus.NewNode("control", []string{"control"}, state)
	if err != nil {
		t.Fatal(err)
	}
	machineKV, err := storage.Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = machineKV.Close() })
	machine, err := consensus.OpenMachine(machineKV)
	if err != nil {
		t.Fatal(err)
	}
	replica, err := consensus.StartReplica(node, machine, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(replica.Close)
	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()
	for replica.ClusterStatus().Role != consensus.Leader {
		select {
		case <-ctx.Done():
			t.Fatal("test replica did not elect a leader")
		case <-ticker.C:
		}
	}
	return replica
}

func TestScaleDownDropsObsoleteCommands(t *testing.T) {
	w := workloadRecord{
		WorkloadStatus: WorkloadStatus{
			Spec: WorkloadSpec{ID: "api", Image: "example/api:1", DesiredState: Running, ReplicaCount: 2},
			Assignments: []Assignment{
				{ReplicaID: ReplicaID{"api", 0}, NodeID: "a", ContainerID: "one", Status: Ready},
				{ReplicaID: ReplicaID{"api", 1}, NodeID: "b", ContainerID: "two", Status: Ready},
			},
		},
		MoveFrom:        map[int]string{0: "a", 1: "b"},
		RestartVersions: map[int]uint64{0: 2, 1: 3},
	}
	spec := w.Spec
	spec.ReplicaCount = 1
	w.setSpec(spec)
	if len(w.Assignments) != 1 || w.Assignments[0].ContainerID != "one" || w.MoveFrom[1] != "" || w.RestartVersions[1] != 0 || w.RestartVersions[0] != 2 {
		t.Fatalf("scaled down: %+v", w)
	}
	spec.DesiredState = Stopped
	w.setSpec(spec)
	if len(w.Assignments)+len(w.MoveFrom)+len(w.RestartVersions) != 0 {
		t.Fatalf("stopped workload retained old slots: %+v", w)
	}
}

type changingTerm struct {
	consensus.ReplicatedStore
	term uint64
}

func (s *changingTerm) ClusterStatus() consensus.ClusterStatus {
	return consensus.ClusterStatus{Term: s.term, Role: consensus.Leader}
}

func (s *changingTerm) Get(context.Context, []byte) ([]byte, bool, error) {
	s.term += 2
	return nil, false, nil
}

func TestSubmissionChecksLeadershipAcrossRead(t *testing.T) {
	c, err := NewController(&changingTerm{term: 1}, nil, Options{})
	if err != nil {
		t.Fatal(err)
	}
	spec := WorkloadSpec{ID: "api", Image: "bad//image", ReplicaCount: 1}
	if err := c.SubmitWorkload(context.Background(), spec); !errors.Is(err, ErrInvalidSpec) {
		t.Fatalf("invalid image: %v", err)
	}
	spec.Image = "nginx:alpine"
	if err := c.SubmitWorkload(context.Background(), spec); !errors.Is(err, consensus.ErrNotLeader) {
		t.Fatalf("controller used a stale read: %v", err)
	}
}
