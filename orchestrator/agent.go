package orchestrator

import "context"

// ContainerSpec describes one desired replica on the agent's node.
type ContainerSpec struct {
	ReplicaID
	Image          string        `json:"image"`
	Resources      ResourceHints `json:"resources"`
	RestartVersion uint64        `json:"restart_version,omitempty"`
}

// ContainerState is the agent's observation of a managed container.
type ContainerState struct {
	ContainerSpec
	ContainerID string           `json:"container_id"`
	Status      AssignmentStatus `json:"status"`
}

// NodeAgent is the scheduler's execution boundary. An agent only observes and
// manages containers owned by this cluster. Observe failing marks the node
// unhealthy. Apply receives the full desired set for this node and must be
// idempotent, remove obsolete managed containers, and reject terms older than
// the highest one it has accepted. The controller sends at most one Apply per
// agent at a time. Calls must honor context cancellation.
type NodeAgent interface {
	Observe(context.Context) (map[ReplicaID]ContainerState, error)
	Apply(ctx context.Context, term uint64, desired []ContainerSpec) error
}
