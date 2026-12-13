import json
import tempfile
import time
import unittest
from http.client import IncompleteRead
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from unittest.mock import patch

from nimbus_agent.client import ApiError, Client
from nimbus_agent.journal import Journal, stamp
from nimbus_agent.model import ClaudeModel, Diagnosis, MockModel, ModelError
from nimbus_agent.ops import Supervisor


class Observations:
    def __init__(self):
        self.state = {}

    def snapshot(self):
        return self.state

    def window(self, path, now, **params):
        if path == "/v1/logs":
            return [{"stream": "stderr", "line": "panic: PRIVATE-LOG-CONTENT"}]
        return [{"value": 10}]


class Controller:
    def __init__(self, observations, fail=False):
        self.observations = observations
        self.fail = fail
        self.applied = []

    def status(self, workload, leader):
        return "b", self.observations.state["cluster"]["workloads"][0]

    def apply(self, member, action, workload, container):
        self.applied.append((member, action, workload, container))
        if self.fail:
            raise ApiError("response lost")


class CountingModel:
    name, paid = "test-paid-provider", True

    def __init__(self):
        self.calls = []

    def diagnose(self, evidence, actions):
        self.calls.append(evidence)
        return Diagnosis("Observed failure", "none", 101, 20)


def snapshot(now, *, down=False, moved=False, crashing=False, high=False):
    node_a = {"at": stamp(now), "cpu_percent": 99 if high else 10, "memory_total": 100,
              "memory_bytes": 40, "containers": []}
    node_b = {**node_a, "cpu_percent": 15}
    where = "b" if moved else "a"
    container = "two" if moved else "one"
    if crashing:
        (node_b if moved else node_a)["containers"] = [
            {"workload_id": "web", "id": container, "state": "restarting"},
        ]
    else:
        (node_b if moved else node_a)["containers"] = [
            {"workload_id": "web", "id": container, "state": "running"},
        ]
    return {
        "observed_at": stamp(now),
        "cluster_reachable": True,
        "cluster": {"leader_id": "b" if down else "a", "workloads": [{
            "spec": {"workload_id": "web", "image": "nginx:alpine", "desired_state": "running", "replica_count": 1},
            "assignments": [{"slot": 0, "node_id": where, "container_id": container,
                             "status": "failed" if crashing else "running"}],
        }]},
        "nodes": {"a": {"reachable": not down, "sample": node_a}, "b": {"reachable": True, "sample": node_b}},
    }


class AgentTest(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.path = Path(temp.name) / "test.sqlite3"
        self.journal = Journal(self.path)
        self.obs = Observations()
        self.control = Controller(self.obs)
        self.now = time.time()

    def supervisor(self, provider, **opts):
        return Supervisor(self.obs, self.control, provider, Journal(self.path), confirm=2, settle=5, **opts)

    def tick(self, runner, offset=0, **kwargs):
        now = self.now + offset
        self.obs.state = snapshot(now, **kwargs)
        runner.tick(now)

    def test_outage_narrated_once_and_no_mutation(self):
        model = CountingModel()
        runner = self.supervisor(model)
        self.tick(runner)
        self.tick(runner, 1, down=True)
        self.tick(runner, 3, down=True)
        self.assertEqual(len(model.calls), 0, "wait for orchestrator before spending")
        self.tick(runner, 4, down=True, moved=True)
        incident, = self.journal.list()
        self.assertEqual(incident["phase"], "resolved")
        self.assertIn("No agent action was needed", incident["outcome"])
        self.assertEqual(incident["model_usage"]["input_tokens"], 101)
        self.assertTrue(incident["active"])
        runner = self.supervisor(model)
        self.tick(runner, 5, down=True, moved=True)
        self.tick(runner, 6, moved=True)
        self.assertFalse(self.journal.list()[0]["active"])
        self.assertEqual(len(model.calls), 1)
        self.assertEqual(self.control.applied, [])

    def test_healthy_and_repeated_sample_cost_nothing(self):
        model = CountingModel()
        runner = self.supervisor(model)
        self.tick(runner)
        self.obs.state = snapshot(self.now, high=True)
        for offset in (1, 2, 4, 6):
            runner.tick(self.now + offset)
        self.tick(runner, 7)
        self.assertEqual(self.journal.list(), [])
        self.assertEqual(model.calls, [])

    def test_cached_outage_cannot_confirm_or_spend(self):
        model = CountingModel()
        runner = self.supervisor(model)
        self.tick(runner)
        self.tick(runner, 1, down=True, moved=True)
        for offset in (4, 6, 32):
            runner.tick(self.now + offset)
        self.assertEqual(model.calls, [])
        self.assertEqual(self.journal.list(), [])
        self.tick(runner, 33, down=True, moved=True)
        self.assertEqual(self.journal.list(), [], "stale polls must break the confirmation period")

    def test_running_assignment_without_actual_container_is_not_recovery(self):
        runner = self.supervisor(MockModel())
        self.tick(runner)
        self.tick(runner, 1, down=True)
        self.obs.state = snapshot(self.now + 4, down=True, moved=True)
        self.obs.state["nodes"]["b"]["sample"]["containers"] = []
        runner.tick(self.now + 4)
        incident, = self.journal.list()
        self.assertNotEqual(incident["phase"], "resolved")
        self.tick(runner, 6, down=True, moved=True)
        self.assertEqual(self.journal.list()[0]["phase"], "resolved")

    def test_container_confirmation_and_approval_are_target_specific(self):
        runner = self.supervisor(MockModel())
        self.tick(runner, 0, crashing=True)
        self.tick(runner, 1, crashing=True)
        self.tick(runner, 2, crashing=True, moved=True)
        self.assertEqual(self.journal.list(), [])
        self.tick(runner, 3, crashing=True, moved=True)
        self.tick(runner, 4, crashing=True, moved=True)
        incident, = self.journal.list()
        with patch("nimbus_agent.ops.time.time", return_value=self.now + 4):
            self.assertFalse(runner.approve(incident["incident_id"], automated=True))
            self.obs.state["observed_at"] = stamp(self.now - 90)
            self.assertFalse(runner.approve(incident["incident_id"]))
        self.assertFalse(self.control.applied)

    def test_incomplete_http_response_is_contained(self):
        class Opener:
            def open(self, request, timeout):
                raise IncompleteRead(b"partial")

        client = Client.__new__(Client)
        client._opener = Opener()
        with self.assertRaises(ApiError):
            client.request("https://example.invalid", "/v1/overview")
        with self.assertRaises(ModelError):
            ClaudeModel("test", "fake-key", Opener()).diagnose({}, ("none",))

    def test_age_is_rechecked_after_slow_evidence_and_approval_reads(self):
        model = CountingModel()
        runner = self.supervisor(model)
        self.tick(runner, high=True)
        self.tick(runner, 1, high=True)
        with patch("nimbus_agent.ops.time.time", return_value=self.now + 40):
            self.tick(runner, 2, high=True)
        self.assertEqual(model.calls, [])
        self.assertIn("expired", self.journal.list()[0]["model_note"])

        runner = self.supervisor(MockModel())
        for offset in (3, 4, 5):
            self.tick(runner, offset, crashing=True)
        incident = self.journal.list()[0]
        with patch("nimbus_agent.ops.time.time", side_effect=[self.now + 6, self.now + 901]):
            self.assertFalse(runner.approve(incident["incident_id"]))
        self.assertEqual(self.control.applied, [])

    def test_automated_restart_once_and_only_if_enabled(self):
        runner = self.supervisor(MockModel(), autonomous_restart=True)
        for offset in (0, 1, 2, 3):
            with patch("nimbus_agent.ops.time.time", return_value=self.now + offset):
                self.tick(runner, offset, crashing=True)
        self.assertEqual(self.control.applied, [("b", "restart", "web", "one")])
        self.assertEqual(self.journal.list()[0]["phase"], "action_accepted")
        self.tick(runner, 4)
        self.assertEqual(self.journal.list()[0]["phase"], "resolved")
        for offset in (5, 6, 7):
            with patch("nimbus_agent.ops.time.time", return_value=self.now + offset):
                self.tick(runner, offset, crashing=True)
        self.assertEqual(len(self.control.applied), 1, "restart cooldown is per replica")

    def test_demo_budget_does_not_reset_at_utc_midnight(self):
        first = self.journal.open({"fingerprint": "a", "symptom": "first"}, self.now)
        second = self.journal.open({"fingerprint": "b", "symptom": "second"}, self.now + 86400)
        self.assertIsNone(self.journal.reserve_call(first, self.now, 1, 0, total_limit=1))
        self.assertIn("budget", Journal(self.path).reserve_call(second, self.now + 86400, 1, 0, total_limit=1))

    def test_persistent_daily_budget_and_cooldown(self):
        first = self.journal.open({"fingerprint": "a", "symptom": "example"}, self.now)
        self.assertIsNone(self.journal.reserve_call(first, self.now, 1, 900))
        reopened = Journal(self.path)
        second = reopened.open({"fingerprint": "b", "symptom": "example"}, self.now + 1)
        self.assertIn("budget", reopened.reserve_call(second, self.now + 1, 1, 900))
        self.assertIn("already", reopened.reserve_call(first, self.now + 1, 3, 900))
        reopened.patch(first["incident_id"], {"active": False}, "Recovered")
        third = reopened.open({"fingerprint": "a", "symptom": "new occurrence"}, self.now + 2)
        self.assertIn("cooldown", reopened.reserve_call(third, self.now + 2, 3, 900))
        self.assertIsNone(reopened.reserve_call(second, self.now + 86400, 1, 900))

    def test_overlapping_attempts_share_the_same_budget(self):
        first = self.journal.open({"fingerprint": "a", "symptom": "first"}, self.now)
        second = self.journal.open({"fingerprint": "b", "symptom": "second"}, self.now)
        with ThreadPoolExecutor(max_workers=2) as workers:
            outcomes = list(workers.map(lambda row: self.journal.reserve_call(row, self.now, 1, 0), (first, second)))
        self.assertEqual(outcomes.count(None), 1)
        self.assertEqual(outcomes.count("Daily model call budget reached"), 1)

    def test_mock_proposal_revalidated_and_never_retried_after_timeout(self):
        runner = self.supervisor(MockModel())
        self.control.fail = True
        for offset in (0, 1, 2):
            self.tick(runner, offset, crashing=True)
        incident, = self.journal.list()
        self.assertEqual(incident["phase"], "proposed")
        self.assertEqual(self.control.applied, [])
        self.assertNotIn("PRIVATE-LOG-CONTENT", json.dumps(incident))
        with patch("nimbus_agent.ops.time.time", return_value=self.now + 3):
            self.obs.state = snapshot(self.now + 3, moved=True, crashing=True)
            self.assertFalse(runner.approve(incident["incident_id"]))
            self.obs.state = snapshot(self.now + 3, crashing=True)
            self.assertFalse(runner.approve(incident["incident_id"]))
            self.assertFalse(runner.approve(incident["incident_id"]))
        self.assertEqual(self.control.applied, [("b", "restart", "web", "one")])
        self.assertEqual(self.journal.get(incident["incident_id"])["phase"], "action_uncertain")

    def test_failed_provider_attempt_is_not_retried(self):
        class Broken(CountingModel):
            def diagnose(self, evidence, actions):
                self.calls.append(evidence)
                raise ModelError("incomplete response")

        model = Broken()
        runner = self.supervisor(model)
        for offset in (0, 1, 2, 3, 4):
            self.tick(runner, offset, crashing=True)
        self.assertEqual(len(model.calls), 1)
        incident, = self.journal.list()
        self.assertEqual(incident["model"], "local")
        self.assertEqual(incident["proposal"], "none")

    def test_claude_adapter_bounds_and_parses_single_request(self):
        class Response:
            def __enter__(self):
                return self

            def __exit__(self, *args):
                return None

            def read(self, _):
                return json.dumps({
                    "stop_reason": "end_turn", "content": [{"type": "text", "text": '{"summary":"checked","action":"none"}'}],
                    "usage": {"input_tokens": 10, "output_tokens": 8},
                }).encode()

        class Opener:
            requests = []

            def open(self, request, timeout):
                self.requests.append((request, timeout))
                return Response()

        opener = Opener()
        model = ClaudeModel("claude-haiku-5-5", "fake-key", opener)
        diagnosis = model.diagnose({"kind": "node_unreachable"}, ("none",))
        self.assertEqual(diagnosis.output_tokens, 8)
        request, _ = opener.requests[0]
        self.assertEqual(json.loads(request.data)["max_tokens"], 320)
        self.assertEqual(json.loads(request.data)["output_config"]["effort"], "low")
        with self.assertRaises(ModelError):
            model.diagnose({"oversized": "X" * 5001}, ("none",))
        self.assertEqual(len(opener.requests), 1)


if __name__ == "__main__":
    unittest.main()
