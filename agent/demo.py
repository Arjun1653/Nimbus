"""Run the local Nimbus node-failure incident demo with isolated state."""

import argparse
import hashlib
import json
import os
import shutil
import socket
import subprocess
import sys
import tempfile
import time
import uuid
from contextlib import ExitStack
from pathlib import Path

from nimbus_agent.client import ApiError, Client, Observations

ROOT = Path(__file__).resolve().parents[1]
NODES = ("node-a", "node-b", "node-c")
WORKLOAD = "web"


def run(args, *, cwd=None, env=None, timeout=90):
    return subprocess.run(args, cwd=cwd, env=env, capture_output=True, text=True,
                          check=True, timeout=timeout).stdout.strip()


def ports(count):
    with ExitStack() as stack:
        sockets = [stack.enter_context(socket.socket(socket.AF_INET, socket.SOCK_STREAM)) for _ in range(count)]
        for sock in sockets:
            sock.bind(("127.0.0.1", 0))
        return [f"127.0.0.1:{sock.getsockname()[1]}" for sock in sockets]


def certificates(openssl, root, env):
    def certificate_path(name):
        return str(root / (name + ".pem"))

    def key_path(name):
        return str(root / (name + ".key"))

    def openssl_run(*args):
        run([openssl, *args], cwd=root, env=env)

    ca, ca_key = certificate_path("root"), key_path("root")
    openssl_run("req", "-x509", "-newkey", "ec", "-pkeyopt", "ec_paramgen_curve:prime256v1",
                "-nodes", "-days", "1", "-subj", "/CN=Nimbus Local Demo CA",
                "-addext", "basicConstraints=critical,CA:TRUE", "-addext", "keyUsage=critical,keyCertSign",
                "-keyout", ca_key, "-out", ca)
    extensions = root / "san.cnf"
    request = root / "request.csr"
    for index, name in enumerate((*NODES, "collector", "operator", "ops", "dashboard"), start=2):
        extensions.write_text(f"subjectAltName=DNS:{name},IP:127.0.0.1\nextendedKeyUsage=serverAuth,clientAuth\n", encoding="ascii")
        openssl_run("req", "-new", "-newkey", "ec", "-pkeyopt", "ec_paramgen_curve:prime256v1", "-nodes",
                    "-subj", "/CN=" + name, "-keyout", key_path(name), "-out", str(request))
        openssl_run("x509", "-req", "-in", str(request), "-CA", ca, "-CAkey", ca_key, "-set_serial", str(index),
                    "-days", "1", "-extfile", str(extensions), "-out", certificate_path(name))
    return (lambda name: (ca, certificate_path(name), key_path(name)))


def wait_for(description, check, timeout=40):
    end = time.monotonic() + timeout
    while time.monotonic() < end:
        try:
            result = check()
            if result:
                return result
        except ApiError:
            pass
        time.sleep(0.35)
    raise RuntimeError("Timed out waiting for " + description)


class Demo:
    def __init__(self, path, env):
        self.path, self.env = path, env
        self.processes, self.logs = {}, {}
        self.cluster_id = "ops-demo-" + uuid.uuid4().hex[:12]
        self.started_agents = set()

    def start(self, name, command, cwd, env=None):
        log = self.path / (f"{name}-{len(self.logs.get(name, []))}.log")
        with log.open("wb") as output:
            self.processes[name] = subprocess.Popen(
                command, cwd=cwd, env=env if env is not None else self.env,
                stdout=output, stderr=subprocess.STDOUT,
                creationflags=subprocess.CREATE_NO_WINDOW if os.name == "nt" else 0,
            )
        self.logs.setdefault(name, []).append(log)

    def stop(self, name):
        process = self.processes.pop(name, None)
        if process is not None:
            if process.poll() is None:
                process.kill()
            process.wait(timeout=10)

    def cleanup(self):
        for name in list(self.processes):
            self.stop(name)
        for node in self.started_agents:
            owner = hashlib.sha256(f"{self.cluster_id}/{node}".encode()).hexdigest()[:24]
            ids = run(["docker", "ps", "-aq", "--filter", f"label=io.nimbus.owner={owner}"], env=self.env, timeout=20).split()
            if ids:
                if any(len(id) < 12 or set(id) - set("0123456789abcdef") for id in ids):
                    raise RuntimeError("Docker returned an invalid test container ID")
                run(["docker", "rm", "-f", "--", *ids], env=self.env, timeout=25)

    def json_file(self, name, payload):
        path = self.path / (name + ".json")
        path.write_text(json.dumps(payload), encoding="utf-8")
        return str(path)

    def build(self, module, name):
        path = self.path / (name + (".exe" if os.name == "nt" else ""))
        run(["go", "build", "-p", "2", "-o", str(path), "./cmd/" + name],
            cwd=ROOT / module, env=self.env)
        return str(path)

    def execute(self, args, certs, live_key):
        if not (ROOT / "dashboard" / "dist" / "index.html").is_file():
            raise RuntimeError("Build the dashboard first with npm --prefix dashboard run build")
        run(["docker", "image", "inspect", args.image], env=self.env)
        control = self.build("orchestrator", "controlplane")
        agent = self.build("orchestrator", "nodeagent")
        collector = self.build("observability", "collector")
        bind = ports(11)
        raft = {node: bind[i * 3] for i, node in enumerate(NODES)}
        agents = {node: "https://" + bind[i * 3 + 1] for i, node in enumerate(NODES)}
        controls = {node: "https://" + bind[i * 3 + 2] for i, node in enumerate(NODES)}
        observe, ops = ("https://" + value for value in bind[9:])

        def credentials(id):
            return dict(zip(("ca", "cert", "key"), certs(id)))

        def start_agent(node):
            ca, cert, key = certs(node)
            self.start(node + "-agent", [
                agent, "-id", node, "-listen", agents[node].removeprefix("https://"),
                "-cluster", self.cluster_id, "-data", str(self.path / (node + "-agent")),
                "-ca", ca, "-cert", cert, "-key", key, "-controllers", ",".join(NODES),
                "-telemetry-readers", "collector",
            ], self.path)
            self.started_agents.add(node)

        for node in NODES:
            start_agent(node)
            cfg = self.json_file(node, {
                **credentials(node), "id": node, "listen": controls[node].removeprefix("https://"),
                "data_dir": str(self.path / (node + "-raft")), "raft_members": raft, "agents": agents,
                "operators": ["operator"], "remediators": ["ops"], "telemetry_readers": ["collector"],
                "reconcile_interval": "300ms", "heartbeat_timeout": "2500ms",
            })
            self.start(node, [control, "-config", cfg], self.path)
        collector_cfg = self.json_file("collector", {
            **credentials("collector"), "listen": bind[9], "data_dir": str(self.path / "telemetry"),
            "agents": agents, "control_planes": list(controls.values()), "readers": ["ops"],
            "interval": "1s",
        })
        self.start("collector", [collector, "-config", collector_cfg], self.path)
        agent_cfg = self.json_file("ops", {
            **credentials("ops"), "listen": bind[10], "observability": observe, "control_planes": controls,
            "readers": ["dashboard"], "journal": str(self.path / "incidents.sqlite3"),
            "dashboard_dir": str(ROOT / "dashboard" / "dist"), "poll_seconds": 1, "confirm_seconds": 2,
            "settle_seconds": 12, "enabled_signals": ["node_unreachable"], "daily_call_limit": 1,
            "total_call_limit": 1,
        })
        agent_env = self.env | ({"ANTHROPIC_API_KEY": live_key} if live_key else {})
        agent_command = [sys.executable, "-m", "nimbus_agent", "--config", agent_cfg, "--provider", args.provider]
        self.start("ops", agent_command, ROOT / "agent", agent_env)

        viewer = Client(*certs("dashboard"))
        observation = Observations(viewer, ops)
        operator = Client(*certs("operator"))
        def confirmed_cluster():
            view = observation.snapshot()
            if view.get("cluster_reachable") and sum(node["reachable"] for node in view["nodes"].values()) == 3:
                return view["cluster"]
            return None

        leader = wait_for("three online nodes and leader", confirmed_cluster)["leader_id"]
        # Use the normal authenticated operator route. GET/POST-only client
        # used by the deployed incident agent has no workload submission method.
        submit_workload(operator, controls[leader], args.image)
        def fully_running():
            cluster = confirmed_cluster()
            if cluster and cluster["workloads"]:
                slots = cluster["workloads"][0].get("assignments") or []
                if len(slots) == 3 and all(slot["status"] == "running" for slot in slots):
                    return cluster
            return None

        leader = wait_for("three running replicas", fully_running)["leader_id"]
        time.sleep(1.5)
        if viewer.request(ops, "/v1/incidents")["items"]:
            raise RuntimeError("Healthy bootstrap should not create incidents")
        self.stop(leader)
        self.stop(leader + "-agent")
        print(f"Killed {leader}'s controller and Docker agent.", flush=True)

        def resolved():
            entries = viewer.request(ops, "/v1/incidents")["items"]
            if len(entries) != 1 or entries[0]["phase"] != "resolved":
                return None
            return entries[0]

        record = wait_for("the incident to report restored replicas", resolved)
        view = observation.snapshot()
        new_leader = view["cluster"]["leader_id"]
        slots = view["cluster"]["workloads"][0]["assignments"]
        if (new_leader == leader or len(slots) != 3 or any(slot["node_id"] == leader or slot["status"] != "running" for slot in slots)
                or record["action_taken"] != "none" or "No agent action was needed" not in record["outcome"]):
            raise RuntimeError("Incident outcome did not match the observed workload recovery")
        if args.provider == "mock" and record["model"] != "mock":
            raise RuntimeError("The incident did not use the mock provider")
        if args.provider == "claude" and (record["model"] in ("mock", "local") or not record["model_usage"]["output_tokens"]):
            raise RuntimeError("Live diagnosis did not complete: " + (record.get("model_note") or "no model usage"))
        print(f"{new_leader} took over. Incident {record['incident_id']} recorded using {record['model']}.", flush=True)
        print(record["outcome"], flush=True)
        if args.browser:
            ca, cert, key = certs("dashboard")
            run(["node", str(ROOT / "dashboard" / "scripts" / "check-incidents.mjs"), ops, cert, key, args.browser],
                env=self.env, timeout=60)
            print("Dashboard rendered the resolved incident in Chrome.", flush=True)
        start_agent(leader)
        wait_for("failed agent to return", lambda: observation.snapshot()["nodes"].get(leader, {}).get("reachable"))
        self.stop("ops")
        self.start("ops", agent_command, ROOT / "agent", agent_env)
        reopened = wait_for("the persistent journal after agent restart", resolved)
        if reopened["incident_id"] != record["incident_id"]:
            raise RuntimeError("The incident did not persist across agent restart")
        print("Incident survived an agent process restart.", flush=True)


def submit_workload(client, base, image):
    # This test fixture uses an operator certificate. Production L5 never
    # constructs a submission request.
    from urllib.request import Request

    request = Request(base + "/v1/workloads/" + WORKLOAD, data=json.dumps({
        "image": image, "replica_count": 3,
    }).encode(), method="PUT", headers={"Content-Type": "application/json"})
    with client._opener.open(request, timeout=5) as response:
        if response.status != 202:
            raise RuntimeError("Operator workload submission failed")


def main():
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("--provider", choices=("mock", "claude"), default="mock")
    cli.add_argument("--image", default="nginx:alpine")
    cli.add_argument("--browser")
    cli.add_argument("--openssl", default=shutil.which("openssl"))
    args = cli.parse_args()
    if not args.openssl:
        candidate = Path("C:/Program Files/Git/usr/bin/openssl.exe")
        args.openssl = str(candidate) if candidate.is_file() else None
    if not args.openssl:
        cli.error("OpenSSL is needed to generate temporary demo certificates. Set --openssl.")
    env = os.environ.copy()
    # OpenSSL also inherits the parent environment. Only pass the key to the
    # live monitor, never to certificate generation, Docker, builds or Chrome.
    key = env.pop("ANTHROPIC_API_KEY", "")
    if args.provider != "claude":
        key = ""
    if args.provider == "claude" and not key.strip():
        cli.error("Set ANTHROPIC_API_KEY in the current shell for the live demo.")
    if not env.get("DOCKER_HOST"):
        env["DOCKER_HOST"] = run(["docker", "context", "inspect", "--format", "{{.Endpoints.docker.Host}}"], env=env)
    with tempfile.TemporaryDirectory(prefix="nimbus-ops-") as tmp:
        path = Path(tmp)
        demo = Demo(path, env)
        try:
            demo.execute(args, certificates(args.openssl, path, env), key)
        except Exception as error:
            if isinstance(error, subprocess.CalledProcessError):
                print((error.stderr or "")[-2500:], file=sys.stderr)
            for name, paths in demo.logs.items():
                for log in paths:
                    contents = log.read_text(encoding="utf-8", errors="replace").strip()
                    if contents:
                        print(f"{name}: {contents[-1200:]}", file=sys.stderr)
            raise
        finally:
            demo.cleanup()


if __name__ == "__main__":
    main()
