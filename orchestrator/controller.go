package orchestrator

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"sync"
	"time"

	"github.com/apadewar/nimbus/consensus"
)

const workloadPrefix = "orchestrator/workloads/"

type Options struct {
	AgentTimeout     time.Duration
	HeartbeatTimeout time.Duration
	ApplyTimeout     time.Duration
}

type Controller struct {
	store         consensus.ReplicatedStore
	agents        map[string]NodeAgent
	nodeIDs       []string
	opts          Options
	now           func() time.Time
	failedSince   map[string]time.Time
	observedTerm  uint64
	gate          chan struct{}
	reconcileGate chan struct{}
}

var _ ControlAPI = (*Controller)(nil)

type workloadRecord struct {
	WorkloadStatus
	RestartVersions   map[int]uint64 `json:"restart_versions,omitempty"`
	MoveFrom          map[int]string `json:"move_from,omitempty"`
	GoodImage         string         `json:"good_image,omitempty"`
	PreviousGoodImage string         `json:"previous_good_image,omitempty"`
}

func NewController(store consensus.ReplicatedStore, agents map[string]NodeAgent, opts Options) (*Controller, error) {
	if store == nil {
		return nil, errors.New("orchestrator: replicated store is required")
	}
	if opts.AgentTimeout == 0 {
		opts.AgentTimeout = time.Second
	}
	if opts.HeartbeatTimeout == 0 {
		opts.HeartbeatTimeout = 5 * time.Second
	}
	if opts.ApplyTimeout == 0 {
		opts.ApplyTimeout = 2 * time.Minute
	}
	if opts.AgentTimeout < 0 || opts.HeartbeatTimeout < opts.AgentTimeout || opts.ApplyTimeout < 0 {
		return nil, errors.New("orchestrator: invalid agent or heartbeat timeout")
	}
	c := &Controller{
		store: store, agents: make(map[string]NodeAgent, len(agents)), opts: opts,
		now: time.Now, failedSince: make(map[string]time.Time), gate: make(chan struct{}, 1),
		reconcileGate: make(chan struct{}, 1),
	}
	for id, agent := range agents {
		if id == "" || agent == nil {
			return nil, errors.New("orchestrator: each node must have an ID and agent")
		}
		c.agents[id] = agent
		c.nodeIDs = append(c.nodeIDs, id)
	}
	slices.Sort(c.nodeIDs)
	return c, nil
}

func (c *Controller) acquire(ctx context.Context) error {
	select {
	case <-ctx.Done():
		return ctx.Err()
	case c.gate <- struct{}{}:
		return nil
	}
}

func (c *Controller) release() { <-c.gate }

// SubmitWorkload commits the desired specification before acknowledging it.
// Reconciliation starts or updates containers on a subsequent pass.
func (c *Controller) SubmitWorkload(ctx context.Context, spec WorkloadSpec) error {
	if spec.DesiredState == "" {
		spec.DesiredState = Running
	}
	if err := spec.validate(); err != nil {
		return fmt.Errorf("%w: %v", ErrInvalidSpec, err)
	}
	if err := c.acquire(ctx); err != nil {
		return err
	}
	defer c.release()

	term := c.store.ClusterStatus().Term
	status, err := c.load(ctx, spec.ID)
	if err != nil && !errors.Is(err, ErrWorkloadNotFound) {
		return err
	}
	if status.Spec == spec {
		return nil
	}
	status.setSpec(spec)
	return c.save(ctx, term, status)
}

func (w *workloadRecord) setSpec(spec WorkloadSpec) {
	// A pending movement or restart belongs to the original slot. Do not
	// carry it across a stop or a scale-down followed by a scale-up.
	count := spec.ReplicaCount
	if spec.DesiredState == Stopped {
		count = 0
	}
	w.Assignments = slices.DeleteFunc(w.Assignments, func(slot Assignment) bool {
		return slot.Slot >= count
	})
	for slot := range w.MoveFrom {
		if slot >= count {
			delete(w.MoveFrom, slot)
		}
	}
	for slot := range w.RestartVersions {
		if slot >= count {
			delete(w.RestartVersions, slot)
		}
	}
	if spec.Image != w.Spec.Image || spec.ResourceHints != w.Spec.ResourceHints || spec.DesiredState != w.Spec.DesiredState {
		for i := range w.Assignments {
			w.Assignments[i].ContainerID = ""
			w.Assignments[i].Status = Pending
		}
	}
	w.Spec = spec
}

func (c *Controller) GetWorkloadStatus(ctx context.Context, id string) (WorkloadStatus, error) {
	record, err := c.load(ctx, id)
	return record.WorkloadStatus, err
}

func (c *Controller) load(ctx context.Context, id string) (workloadRecord, error) {
	if !workloadIDPattern.MatchString(id) {
		return workloadRecord{}, fmt.Errorf("%w: invalid workload ID", ErrInvalidSpec)
	}
	key := []byte(workloadPrefix + id)
	value, found, err := c.store.Get(ctx, key)
	if err != nil {
		return workloadRecord{}, err
	}
	if !found {
		return workloadRecord{}, ErrWorkloadNotFound
	}
	return decodeStatus(key, value)
}

func decodeStatus(key, value []byte) (workloadRecord, error) {
	var status workloadRecord
	if err := json.Unmarshal(value, &status); err != nil {
		return status, fmt.Errorf("decode workload %q: %w", key, err)
	}
	if !bytes.Equal(key, []byte(workloadPrefix+status.Spec.ID)) {
		return status, fmt.Errorf("workload ID does not match storage key %q", key)
	}
	if err := status.Spec.validateStored(); err != nil {
		return status, fmt.Errorf("invalid stored workload %q: %w", key, err)
	}
	return status, nil
}

func (c *Controller) save(ctx context.Context, term uint64, status workloadRecord) error {
	value, err := json.Marshal(status)
	if err != nil {
		return err
	}
	// Discard read-modify-write results if a different leader had a chance
	// to update the record while this controller was preparing the change.
	if !c.leadsTerm(term) {
		return consensus.ErrNotLeader
	}
	_, err = c.store.Propose(ctx, consensus.Command{Key: []byte(workloadPrefix + status.Spec.ID), Value: value})
	return err
}

func (c *Controller) workloads(ctx context.Context) ([]workloadRecord, error) {
	// Increment the trailing slash to obtain the exclusive prefix upper bound.
	records, err := c.store.RangeScan(ctx, []byte(workloadPrefix), []byte("orchestrator/workloads0"))
	if err != nil {
		return nil, err
	}
	workloads := make([]workloadRecord, len(records))
	for i, record := range records {
		workloads[i], err = decodeStatus(record.Key, record.Value)
		if err != nil {
			return nil, err
		}
	}
	return workloads, nil
}

// Run drives reconciliation until ctx is canceled. Transient errors are
// retried on the next pass.
func (c *Controller) Run(ctx context.Context, interval time.Duration) error {
	if interval <= 0 {
		return errors.New("orchestrator: reconcile interval must be positive")
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		if err := c.Reconcile(ctx); err != nil && !errors.Is(err, consensus.ErrNotLeader) && ctx.Err() == nil {
			slog.Warn("workload reconciliation failed", "error", err)
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
		}
	}
}

// Reconcile persists placement changes before asking node agents to apply them.
// Status reflects the most recent observations, which can precede this pass's
// container changes.
func (c *Controller) Reconcile(ctx context.Context) error {
	select {
	case <-ctx.Done():
		return ctx.Err()
	case c.reconcileGate <- struct{}{}:
	}
	defer func() { <-c.reconcileGate }()
	plan, err := c.commitPlacements(ctx)
	if err != nil {
		return err
	}
	// A slow pull on an agent should not block committing a new workload.
	return c.dispatch(ctx, plan.term, plan.nodes, plan.desired)
}

type committedPlan struct {
	term    uint64
	nodes   map[string]nodeObservation
	desired map[string][]ContainerSpec
}

func (c *Controller) commitPlacements(ctx context.Context) (committedPlan, error) {
	if err := c.acquire(ctx); err != nil {
		return committedPlan{}, err
	}
	defer c.release()

	cluster := c.store.ClusterStatus()
	if cluster.Role != consensus.Leader {
		return committedPlan{}, consensus.ErrNotLeader
	}
	workloads, err := c.workloads(ctx)
	if err != nil {
		return committedPlan{}, err
	}
	if c.observedTerm != cluster.Term {
		clear(c.failedSince)
		c.observedTerm = cluster.Term
	}
	nodes := c.observe(ctx)
	if err := ctx.Err(); err != nil {
		return committedPlan{}, err
	}
	if !c.leadsTerm(cluster.Term) {
		return committedPlan{}, consensus.ErrNotLeader
	}

	assignments, desired := c.plan(workloads, nodes)
	for i, workload := range workloads {
		if !workload.observeAssignments(assignments[i]) {
			continue
		}
		if err := c.save(ctx, cluster.Term, workload); err != nil {
			return committedPlan{}, fmt.Errorf("save placement for %s: %w", workload.Spec.ID, err)
		}
	}
	if !c.leadsTerm(cluster.Term) {
		return committedPlan{}, consensus.ErrNotLeader
	}
	return committedPlan{term: cluster.Term, nodes: nodes, desired: desired}, nil
}

func (w *workloadRecord) observeAssignments(assignments []Assignment) bool {
	changed := !slices.Equal(w.Assignments, assignments)
	w.Assignments = assignments
	ready := len(assignments) > 0
	for _, slot := range assignments {
		ready = ready && slot.Status == Ready
		if from := w.MoveFrom[slot.Slot]; from != "" && slot.NodeID != "" && slot.NodeID != from {
			delete(w.MoveFrom, slot.Slot)
			changed = true
		}
	}
	if ready && w.GoodImage != w.Spec.Image {
		w.PreviousGoodImage = w.GoodImage
		w.GoodImage = w.Spec.Image
		changed = true
	}
	return changed
}

func (c *Controller) leadsTerm(term uint64) bool {
	status := c.store.ClusterStatus()
	return status.Role == consensus.Leader && status.Term == term
}

type nodeObservation struct {
	containers map[ReplicaID]ContainerState
	reachable  bool
	retain     bool
}

func (c *Controller) observe(ctx context.Context) map[string]nodeObservation {
	results := make([]nodeObservation, len(c.nodeIDs))
	var wg sync.WaitGroup
	for i, id := range c.nodeIDs {
		wg.Add(1)
		go func(i int, id string) {
			defer wg.Done()
			call, cancel := context.WithTimeout(ctx, c.opts.AgentTimeout)
			defer cancel()
			containers, err := c.agents[id].Observe(call)
			results[i] = nodeObservation{containers: containers, reachable: err == nil}
		}(i, id)
	}
	wg.Wait()

	now := c.now()
	nodes := make(map[string]nodeObservation, len(c.nodeIDs))
	for i, id := range c.nodeIDs {
		node := results[i]
		if node.reachable {
			delete(c.failedSince, id)
			node.retain = true
		} else if ctx.Err() == nil {
			since, found := c.failedSince[id]
			if !found {
				since = now
				c.failedSince[id] = since
			}
			node.retain = now.Sub(since) < c.opts.HeartbeatTimeout
		}
		nodes[id] = node
	}
	return nodes
}

func (c *Controller) dispatch(ctx context.Context, term uint64, nodes map[string]nodeObservation, desired map[string][]ContainerSpec) error {
	var wg sync.WaitGroup
	errs := make([]error, len(c.nodeIDs))
	for i, id := range c.nodeIDs {
		if !nodes[id].reachable {
			continue
		}
		wg.Add(1)
		go func(i int, id string) {
			defer wg.Done()
			if !c.leadsTerm(term) {
				errs[i] = consensus.ErrNotLeader
				return
			}
			call, cancel := context.WithTimeout(ctx, c.opts.ApplyTimeout)
			defer cancel()
			if err := c.agents[id].Apply(call, term, desired[id]); err != nil {
				errs[i] = fmt.Errorf("apply desired state on %s: %w", id, err)
			}
		}(i, id)
	}
	wg.Wait()
	return errors.Join(errs...)
}
