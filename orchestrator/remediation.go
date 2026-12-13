package orchestrator

import (
	"context"
	"math"
)

// Restart queues replacement of one currently assigned container.
func (c *Controller) Restart(ctx context.Context, containerID string) error {
	if containerID == "" {
		return ErrContainerNotFound
	}
	if err := c.acquire(ctx); err != nil {
		return err
	}
	defer c.release()
	term := c.store.ClusterStatus().Term
	workloads, err := c.workloads(ctx)
	if err != nil {
		return err
	}
	for _, w := range workloads {
		if w.Spec.DesiredState != Running {
			continue
		}
		for i, slot := range w.Assignments {
			if slot.ContainerID != containerID || slot.Slot < 0 || slot.Slot >= w.Spec.ReplicaCount {
				continue
			}
			if w.RestartVersions == nil {
				w.RestartVersions = make(map[int]uint64)
			}
			if w.RestartVersions[slot.Slot] == math.MaxUint64 {
				return ErrInactiveWorkload
			}
			w.RestartVersions[slot.Slot]++
			w.Assignments[i].ContainerID, w.Assignments[i].Status = "", Pending
			return c.save(ctx, term, w)
		}
	}
	return ErrContainerNotFound
}

// Reschedule requests a different healthy node for every currently assigned
// replica. A request stays pending while no alternative is healthy.
func (c *Controller) Reschedule(ctx context.Context, workloadID string) error {
	return c.updateWorkload(ctx, workloadID, func(w *workloadRecord) error {
		if w.Spec.DesiredState != Running || w.Spec.ReplicaCount == 0 {
			return ErrInactiveWorkload
		}
		w.MoveFrom = make(map[int]string)
		for _, slot := range w.Assignments {
			if slot.NodeID != "" && slot.Slot < w.Spec.ReplicaCount {
				w.MoveFrom[slot.Slot] = slot.NodeID
			}
		}
		if len(w.MoveFrom) == 0 {
			return ErrInactiveWorkload
		}
		return nil
	})
}

// RollBack requests the most recently verified image different from the
// current desired image. Replica count and resource hints are preserved.
func (c *Controller) RollBack(ctx context.Context, workloadID string) error {
	return c.updateWorkload(ctx, workloadID, func(w *workloadRecord) error {
		image := w.GoodImage
		if image == w.Spec.Image {
			image = w.PreviousGoodImage
		}
		if image == "" || image == w.Spec.Image {
			return ErrNoRollbackImage
		}
		spec := w.Spec
		spec.Image = image
		w.setSpec(spec)
		return nil
	})
}

func (c *Controller) updateWorkload(ctx context.Context, id string, change func(*workloadRecord) error) error {
	if err := c.acquire(ctx); err != nil {
		return err
	}
	defer c.release()
	term := c.store.ClusterStatus().Term
	w, err := c.load(ctx, id)
	if err != nil {
		return err
	}
	if err := change(&w); err != nil {
		return err
	}
	return c.save(ctx, term, w)
}
