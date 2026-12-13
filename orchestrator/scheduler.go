package orchestrator

func (c *Controller) plan(workloads []workloadRecord, nodes map[string]nodeObservation) ([][]Assignment, map[string][]ContainerSpec) {
	assignments := make([][]Assignment, len(workloads))
	load := make(map[string]int)
	desired := make(map[string][]ContainerSpec)

	// Retain healthy placements before filling gaps, so an earlier workload
	// cannot hide load already placed by a later workload.
	for i, workload := range workloads {
		if workload.Spec.DesiredState != Running {
			continue
		}
		assignments[i] = make([]Assignment, workload.Spec.ReplicaCount)
		for slot := range assignments[i] {
			assignments[i][slot] = Assignment{
				ReplicaID: ReplicaID{WorkloadID: workload.Spec.ID, Slot: slot}, Status: Pending,
			}
		}
		for _, current := range workload.Assignments {
			if current.WorkloadID == workload.Spec.ID && current.Slot >= 0 &&
				current.Slot < len(assignments[i]) && nodes[current.NodeID].retain {
				if from := workload.MoveFrom[current.Slot]; from == current.NodeID && c.leastLoaded(nodes, load, from) != "" {
					continue
				}
				slot := &assignments[i][current.Slot]
				if slot.NodeID == "" {
					slot.NodeID = current.NodeID
					load[current.NodeID]++
				}
			}
		}
	}

	for i, workload := range workloads {
		valid := workload.Spec.validate() == nil
		for j := range assignments[i] {
			slot := &assignments[i][j]
			if !valid {
				slot.Status = Failed
				continue
			}
			if slot.NodeID == "" {
				slot.NodeID = c.leastLoaded(nodes, load, workload.MoveFrom[slot.Slot])
				if slot.NodeID == "" {
					slot.NodeID = c.leastLoaded(nodes, load, "")
				}
				if slot.NodeID == "" {
					continue
				}
				load[slot.NodeID]++
			}
			spec := ContainerSpec{
				ReplicaID: slot.ReplicaID, Image: workload.Spec.Image, Resources: workload.Spec.ResourceHints,
				RestartVersion: workload.RestartVersions[slot.Slot],
			}
			node := nodes[slot.NodeID]
			if !node.reachable {
				continue
			}
			desired[slot.NodeID] = append(desired[slot.NodeID], spec)
			actual, found := node.containers[slot.ReplicaID]
			if found && actual.ContainerSpec == spec && actual.ContainerID != "" {
				slot.ContainerID = actual.ContainerID
				if actual.Status == Ready || actual.Status == Failed {
					slot.Status = actual.Status
				}
			}
		}
	}
	return assignments, desired
}

func (c *Controller) leastLoaded(nodes map[string]nodeObservation, load map[string]int, exclude string) string {
	var best string
	for _, id := range c.nodeIDs {
		if id != exclude && nodes[id].reachable && (best == "" || load[id] < load[best]) {
			best = id
		}
	}
	return best
}
