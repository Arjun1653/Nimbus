// Package orchestrator reconciles workload specifications against node agents.
package orchestrator

import (
	"context"
	"errors"
	"math"
	"regexp"
	"strings"

	"github.com/distribution/reference"
)

var (
	ErrWorkloadNotFound  = errors.New("orchestrator: workload not found")
	ErrContainerNotFound = errors.New("orchestrator: assigned container not found")
	ErrNoRollbackImage   = errors.New("orchestrator: no previously verified image to roll back to")
	ErrInactiveWorkload  = errors.New("orchestrator: workload has no active replicas")
	ErrInvalidSpec       = errors.New("orchestrator: invalid workload specification")
)

type DesiredState string

const (
	Running DesiredState = "running"
	Stopped DesiredState = "stopped"
)

type ResourceHints struct {
	CPUMillis   uint64 `json:"cpu_millis,omitempty"`
	MemoryBytes uint64 `json:"memory_bytes,omitempty"`
}

type WorkloadSpec struct {
	ID            string        `json:"workload_id"`
	Image         string        `json:"image"`
	ReplicaCount  int           `json:"replica_count"`
	ResourceHints ResourceHints `json:"resource_hints"`
	DesiredState  DesiredState  `json:"desired_state"`
}

type AssignmentStatus string

const (
	Pending AssignmentStatus = "pending"
	Ready   AssignmentStatus = "running"
	Failed  AssignmentStatus = "failed"
)

// ReplicaID identifies a slot in a workload across container replacements.
type ReplicaID struct {
	WorkloadID string `json:"workload_id"`
	Slot       int    `json:"slot"`
}

type Assignment struct {
	ReplicaID
	NodeID      string           `json:"node_id,omitempty"`
	ContainerID string           `json:"container_id,omitempty"`
	Status      AssignmentStatus `json:"status"`
}

type WorkloadStatus struct {
	Spec        WorkloadSpec `json:"spec"`
	Assignments []Assignment `json:"assignments"`
}

// Workloads is the workload submission and status subset of ControlAPI.
type Workloads interface {
	SubmitWorkload(context.Context, WorkloadSpec) error
	GetWorkloadStatus(context.Context, string) (WorkloadStatus, error)
}

// ControlAPI is the workload and remediation surface for higher layers.
type ControlAPI interface {
	Workloads
	Restart(ctx context.Context, containerID string) error
	Reschedule(ctx context.Context, workloadID string) error
	RollBack(ctx context.Context, workloadID string) error
}

var workloadIDPattern = regexp.MustCompile(`^[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?$`)

const maxReplicas = 64

func (spec WorkloadSpec) validate() error {
	if err := spec.validateStored(); err != nil {
		return err
	}
	if _, err := reference.ParseAnyReference(spec.Image); err != nil {
		return errors.New("orchestrator: invalid Docker image reference")
	}
	return nil
}

// Older controllers accepted malformed image references. Keep those records
// readable so an operator can correct them and other workloads can reconcile.
func (spec WorkloadSpec) validateStored() error {
	if !workloadIDPattern.MatchString(spec.ID) {
		return errors.New("orchestrator: workload ID must be a lowercase DNS label")
	}
	if len(spec.Image) == 0 || len(spec.Image) > 512 || strings.ContainsAny(spec.Image, " \t\r\n\x00") {
		return errors.New("orchestrator: invalid Docker image reference")
	}
	if spec.ReplicaCount < 0 || spec.ReplicaCount > maxReplicas {
		return errors.New("orchestrator: replica count must be between 0 and 64")
	}
	if spec.ResourceHints.CPUMillis > math.MaxInt64/1_000_000 || spec.ResourceHints.MemoryBytes > math.MaxInt64 {
		return errors.New("orchestrator: resource hints exceed supported limits")
	}
	if spec.DesiredState != Running && spec.DesiredState != Stopped {
		return errors.New("orchestrator: desired state must be running or stopped")
	}
	return nil
}
