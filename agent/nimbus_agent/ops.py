"""Local anomaly detection, diagnosis scheduling and guarded remediation."""

import time
from datetime import datetime

from .client import ApiError
from .model import MockModel, ModelError

FAILURE_STATES = {"restarting", "exited", "dead"}
CRASH_ACTIONS = ("none", "restart", "reschedule", "rollback")
SIGNAL_KINDS = {"node_unreachable", "container_failure", "resource_pressure"}


def workloads(snapshot):
    return {
        item["spec"]["workload_id"]: item
        for item in (snapshot.get("cluster") or {}).get("workloads", [])
        if item["spec"]["desired_state"] == "running" and item["spec"]["replica_count"] > 0
    }


def fresh_timestamp(at, now, age):
    if not at:
        return False
    try:
        observed = datetime.fromisoformat(at)
        if observed.tzinfo is None:
            return False
        elapsed = now - observed.timestamp()
        return -5 <= elapsed <= age
    except (ValueError, TypeError, OverflowError, OSError):
        return False


def recent(sample, now, age):
    return fresh_timestamp((sample or {}).get("at"), now, age)


def observation_time(snapshot):
    # Older collectors lack the cycle timestamp. A live node's sample can
    # still prove that a different poll ran. Cached failed samples cannot.
    if "observed_at" in snapshot:
        return snapshot["observed_at"]
    return max(((node.get("sample") or {}).get("at", "")
                for node in snapshot.get("nodes", {}).values() if node.get("reachable")), default="")


def signals(snapshot, previous, now, age):
    active = workloads(snapshot)
    preceding = workloads(previous)
    unhealthy = {}
    for node, state in snapshot.get("nodes", {}).items():
        if not state.get("reachable"):
            if not state.get("sample") and not previous.get("nodes", {}).get(node, {}).get("reachable"):
                # Startup state without any prior successful sample is ambiguous.
                continue
            key = "node_unreachable/" + node
            affected = [
                name for name, item in (preceding | active).items()
                if any(slot.get("node_id") == node for slot in (item.get("assignments") or []))
            ]
            # The scheduler may have moved a replica before the first outage poll.
            for name, item in preceding.items():
                if name not in affected and any(slot.get("node_id") == node for slot in (item.get("assignments") or [])):
                    affected.append(name)
            unhealthy[key] = {
                "fingerprint": key, "kind": "node_unreachable", "node": node,
                "symptom": f"Telemetry from {node} stopped", "workloads": sorted(affected or active),
                "sample_at": observation_time(snapshot),
                "previous_leader": (previous.get("cluster") or {}).get("leader_id", ""),
            }
            continue
        sample = state.get("sample")
        if not recent(sample, now, age):
            continue
        cpu = sample.get("cpu_percent", 0)
        total = sample.get("memory_total", 0)
        memory = sample.get("memory_bytes", 0) / total * 100 if total else 0
        if cpu >= 90 or memory >= 90:
            key = "resource_pressure/" + node
            unhealthy[key] = {
                "fingerprint": key, "kind": "resource_pressure", "node": node, "sample_at": sample["at"],
                "symptom": f"{node} repeatedly reported at least 90% CPU or memory utilization",
            }
        if not snapshot.get("cluster_reachable"):
            continue
        for entry in sample.get("containers") or []:
            workload = entry.get("workload_id")
            container = entry.get("id")
            item = active.get(workload)
            if entry.get("state") not in FAILURE_STATES or not item or not container:
                continue
            for slot in item.get("assignments") or []:
                if (slot.get("node_id") != node or slot.get("container_id") != container
                        or not 0 <= slot["slot"] < item["spec"]["replica_count"]):
                    continue
                key = f"container_failure/{workload}/{slot['slot']}"
                unhealthy[key] = {
                    "fingerprint": key, "kind": "container_failure", "node": node, "workload": workload,
                    "container": container, "slot": slot["slot"], "image": item["spec"]["image"],
                    "sample_at": sample["at"],
                    "symptom": f"Replica {slot['slot'] + 1} of {workload} repeatedly stopped or restarted",
                }
    return unhealthy


def restored(snapshot, names, now, age):
    if not snapshot.get("cluster_reachable") or not snapshot.get("cluster"):
        return False
    current = workloads(snapshot)
    for name in names:
        item = current.get(name)
        if item is None:
            # A workload that was removed or stopped has no desired replicas.
            continue
        running = set()
        for slot in item.get("assignments") or []:
            node = snapshot["nodes"].get(slot.get("node_id"), {})
            sample = node.get("sample")
            if (slot.get("status") != "running" or not slot.get("container_id")
                    or not node.get("reachable") or not recent(sample, now, age)):
                continue
            if any(entry.get("id") == slot["container_id"] and entry.get("workload_id") == name
                   and entry.get("state") == "running" for entry in sample.get("containers") or []):
                running.add(slot["slot"])
        if running != set(range(item["spec"]["replica_count"])):
            return False
    return True


class Supervisor:
    def __init__(self, observations, control, model, journal, *,
                 confirm=6, settle=15, daily_limit=8, cooldown=900, total_limit=None,
                 autonomous_restart=False, sample_age=30, enabled_signals=SIGNAL_KINDS):
        self.observations, self.control, self.model, self.journal = observations, control, model, journal
        self.confirm, self.settle, self.daily_limit, self.cooldown = confirm, settle, daily_limit, cooldown
        self.total_limit = total_limit
        self.autonomous_restart, self.sample_age = autonomous_restart, sample_age
        self.enabled_signals = frozenset(enabled_signals)
        self.previous = {}
        self.pending = {}

    def tick(self, now=None):
        snapshot = self.observations.snapshot()
        now = time.time() if now is None else now
        observed_at = observation_time(snapshot)
        if not fresh_timestamp(observed_at, now, self.sample_age):
            self.pending.clear()
            return
        if observed_at == observation_time(self.previous):
            return
        if not fresh_timestamp(observation_time(self.previous), now, self.sample_age):
            self.pending.clear()
        found = {
            key: signal for key, signal in signals(snapshot, self.previous, now, self.sample_age).items()
            if signal["kind"] in self.enabled_signals
        }
        running = self.journal.list(limit=-1, active=True)
        active = {row["signal"]["fingerprint"] for row in running}
        for key in list(self.pending):
            if key not in found:
                del self.pending[key]
        for key, signal in found.items():
            if key in active:
                self.pending.pop(key, None)
                continue
            since, count, last, first = self.pending.get(key, (now, 0, None, signal))
            if signal.get("container") != first.get("container"):
                since, count, last, first = now, 0, None, signal
            sample_id = signal["sample_at"]
            if sample_id == last:
                continue
            count += 1
            self.pending[key] = (since, count, sample_id, first)
            minimum = 2 if signal["kind"] == "node_unreachable" else 3
            if count >= minimum and now - since >= self.confirm:
                if signal["kind"] == "node_unreachable":
                    signal["workloads"] = sorted(set(first["workloads"] + signal["workloads"]))
                    signal["previous_leader"] = first["previous_leader"]
                signal["first_seen"] = since
                incident = self.journal.open(signal, now)
                self.pending.pop(key, None)
                if incident:
                    running.append(incident)
        self.previous = snapshot
        for incident in running:
            self.advance(incident, snapshot, found, now)

    def advance(self, incident, snapshot, found, now):
        signal = incident["signal"]
        condition = found.get(signal["fingerprint"])
        kind = signal["kind"]
        if kind not in self.enabled_signals:
            return
        node = snapshot.get("nodes", {}).get(signal["node"], {})
        names = signal.get("workloads", [signal.get("workload")])
        repaired = restored(snapshot, names, now, self.sample_age)
        if kind == "node_unreachable":
            # Keep the incident active until this node reports again so an
            # already-rescheduled outage cannot consume another diagnosis.
            recovered = node.get("reachable", False) and recent(node.get("sample"), now, self.sample_age)
            if incident["phase"] in ("detected", "diagnosing"):
                if not repaired and now - signal["first_seen"] < self.settle:
                    return
                incident = self.diagnose(incident, snapshot, now, repaired)
            if repaired and incident["phase"] != "resolved":
                leader = (snapshot.get("cluster") or {}).get("leader_id", "")
                message = "The desired replicas are running on reachable nodes. No agent action was needed."
                if leader:
                    message += f" Current Raft leader: {leader}."
                self.journal.patch(incident["incident_id"],
                                   {"phase": "resolved", "outcome": message}, message)
            if recovered and repaired:
                self.journal.patch(incident["incident_id"], {"active": False},
                                   f"Telemetry from {signal['node']} resumed")
            return
        if kind == "container_failure" and condition and condition["container"] != signal["container"]:
            message = "The original container was replaced. Checking the replacement separately."
            self.journal.patch(incident["incident_id"], {"phase": "superseded", "active": False,
                               "outcome": message}, message, expected=incident["phase"])
            return
        if incident["phase"] == "action_started" and now - incident["action_started_at"] > 30:
            message = "The agent has no recorded response for the action. Check the workload before trying again."
            self.journal.patch(incident["incident_id"], {"phase": "action_uncertain", "outcome": message},
                               message, expected="action_started")
        if condition is None:
            healthy = node.get("reachable") and recent(node.get("sample"), now, self.sample_age)
            if (kind == "resource_pressure" and healthy) or (kind == "container_failure" and repaired):
                message = "Telemetry returned below the alert threshold." if kind == "resource_pressure" else "The desired replicas are running again."
                self.journal.patch(incident["incident_id"], {"phase": "resolved", "active": False, "outcome": message}, message)
            return
        if incident["phase"] in ("detected", "diagnosing"):
            incident = self.diagnose(incident, snapshot, now, False)
            if self.autonomous_restart and incident.get("proposal") == "restart":
                self.approve(incident["incident_id"], automated=True)

    def evidence(self, signal, snapshot, now, repaired):
        evidence = {
            "kind": signal["kind"], "node": signal["node"][:80],
            "symptom": signal["symptom"][:240], "workloads_restored": repaired,
            "current_leader": ((snapshot.get("cluster") or {}).get("leader_id") or "")[:80],
            "previous_leader": signal.get("previous_leader", "")[:80],
            "affected_workloads": [name[:64] for name in signal.get("workloads", [])[:6]],
        }
        for metric in ("cpu_percent", "memory_bytes", "containers_running"):
            try:
                points = self.observations.window("/v1/metrics", now, node=signal["node"], metric=metric, limit=5)
                evidence[metric] = [point["value"] for point in points[-5:]]
            except (ApiError, KeyError):
                continue
        if container := signal.get("container"):
            try:
                rows = self.observations.window("/v1/logs", now, container=container, limit=12)
                # Only counts leave the agent. Log bodies can contain secrets
                # and untrusted instructions.
                evidence["sampled_log_lines"] = len(rows)
                evidence["sampled_stderr_lines"] = sum(row.get("stream") == "stderr" for row in rows)
                evidence["sampled_error_markers"] = sum(
                    any(word in row.get("line", "").lower() for word in ("fatal", "panic", "error", "oom"))
                    for row in rows
                )
            except ApiError:
                pass
        return evidence

    def diagnose(self, incident, snapshot, now, repaired):
        id = incident["incident_id"]
        signal = incident["signal"]
        actions = CRASH_ACTIONS if signal["kind"] == "container_failure" else ("none",)
        evidence = self.evidence(signal, snapshot, now, repaired)
        if incident["phase"] == "detected":
            self.journal.patch(id, {"phase": "diagnosing"}, "Prepared bounded diagnostic evidence", expected="detected")
        note = None
        if self.model.paid:
            # Other incidents and evidence lookups may have taken seconds.
            # Check freshness and charge the budget at reservation time.
            requested = max(now, time.time())
            if not fresh_timestamp(observation_time(snapshot), requested, self.sample_age):
                note = "Telemetry expired before the model request"
            else:
                note = self.journal.reserve_call(incident, requested, self.daily_limit, self.cooldown,
                                                 total_limit=self.total_limit)
        provider = self.model.name
        if note:
            diagnosis = MockModel().diagnose(evidence, ("none",))
            provider = "local"
        else:
            try:
                diagnosis = self.model.diagnose(evidence, actions)
                if self.model.paid:
                    self.journal.usage(id, diagnosis.input_tokens, diagnosis.output_tokens)
                if diagnosis.action not in actions:
                    raise ModelError("Model proposed an action outside the incident policy")
            except ModelError as error:
                note = str(error)
                diagnosis = MockModel().diagnose(evidence, ("none",))
                provider = "local"
        proposed = diagnosis.action != "none"
        outcome = "Remediation proposed for approval" if proposed else "Monitoring for recovery"
        return self.journal.patch(id, {
            "phase": "proposed" if proposed else "monitoring",
            "diagnosis": diagnosis.summary, "proposal": diagnosis.action,
            "model": provider, "model_note": note, "evidence": evidence, "outcome": outcome,
            "model_usage": {"input_tokens": diagnosis.input_tokens, "output_tokens": diagnosis.output_tokens},
        }, note or f"{provider} diagnosis recorded", expected="diagnosing") or self.journal.get(id)

    def approve(self, incident_id, automated=False):
        incident = self.journal.get(incident_id)
        if not incident or incident["phase"] != "proposed" or not incident["active"]:
            return False
        signal, action = incident["signal"], incident.get("proposal")
        if (signal["kind"] != "container_failure" or signal["kind"] not in self.enabled_signals
                or action not in CRASH_ACTIONS[1:] or (automated and (not self.autonomous_restart or action != "restart"))):
            return False
        now = time.time()
        if now - signal["first_seen"] > 900:
            return False
        try:
            snapshot = self.observations.snapshot()
            if not fresh_timestamp(observation_time(snapshot), now, self.sample_age):
                return False
            current = signals(snapshot, {}, now, self.sample_age).get(signal["fingerprint"])
            if not snapshot.get("cluster_reachable") or not current or current["container"] != signal["container"]:
                return False
            leader = (snapshot.get("cluster") or {}).get("leader_id", "")
            member, status = self.control.status(signal["workload"], leader)
        except ApiError:
            return False
        spec = status["spec"]
        if (spec["desired_state"] != "running" or spec["image"] != signal["image"]
                or spec["workload_id"] != signal["workload"] or not 0 <= signal["slot"] < spec["replica_count"]):
            return False
        if not any(
            slot.get("slot") == signal["slot"] and slot.get("container_id") == signal["container"] and
            slot.get("node_id") == signal["node"]
            for slot in status.get("assignments") or []
        ):
            return False
        # Claim durably before POST. Concurrent approvals, timeouts and process
        # crashes cannot cause an automatic repeat of a possibly committed action.
        now = time.time()
        if (now - signal["first_seen"] > 900
                or not fresh_timestamp(observation_time(snapshot), now, self.sample_age)
                or not fresh_timestamp(current["sample_at"], now, self.sample_age)):
            return False
        if not self.journal.claim_action(incident_id, action, automated, now):
            return False
        try:
            self.control.apply(member, action, signal["workload"], signal["container"])
        except ApiError as error:
            definite = error.status in (400, 401, 403, 404, 409)
            message = "Control plane rejected the action" if definite else "Action outcome unknown. Check the workload before trying again."
            self.journal.patch(incident_id, {"phase": "action_rejected" if definite else "action_uncertain",
                                             "outcome": message}, message, expected="action_started")
            return False
        self.journal.patch(incident_id, {"phase": "action_accepted", "outcome": "Action committed. Waiting for new observations."},
                           "Control plane accepted the remediation", expected="action_started")
        return True
