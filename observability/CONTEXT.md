# observability/ — Layer 4: Observability Pipeline

**Status: Implemented and demoed with Docker Desktop and Chrome.**

The collector pulls node CPU and memory, Docker container resource counters and
status, and bounded log windows over mutual TLS. It polls the active control plane
for Raft leadership and workload placement. It writes metrics and logs through
Layer 1's `storage.KV` and serves read-only queries and the React dashboard. See
`docs/INTERFACES.md` for the L4 → L5 query contract.

## Run the Phase 4 demo

From the repository root in PowerShell, with Docker Desktop running and a local
`nginx:alpine` image:

```powershell
npm --prefix dashboard ci
npm --prefix dashboard run build
cd observability
$env:DOCKER_HOST = docker context inspect --format '{{.Endpoints.docker.Host}}'
$env:NIMBUS_DOCKER_TEST_IMAGE = 'nginx:alpine'
$env:NIMBUS_DASHBOARD_BROWSER = 'C:\Program Files\Google\Chrome\Application\chrome.exe'
go test -run '^TestObservableFailover$' -count=1 -v ./cmd/collector
```

Set `NIMBUS_DASHBOARD_BROWSER` to an installed Chromium, Chrome or Edge executable.
With it unset, the test verifies data and assets through HTTPS without a browser.
The demo starts three control planes, three node agents and one collector. It
kills the leader and its paired agent, checks the data for leader, node health
and workload placement changes, verifies real resource samples and Docker logs,
and restarts the failed agent. The browser check watches the same page through
failover. The test shuts down its processes and removes its containers.

The demo uses three logical nodes on one Docker host. Host CPU and memory
measurements all reflect that host. Container stats, logs, placements and
individual agent failures remain distinct.

## Run the collector

Build the dashboard and `go build ./cmd/collector`, then run
`collector -config collector.json`. Example with existing control planes and agents:

```json
{
  "listen": "127.0.0.1:8448",
  "data_dir": "telemetry-data",
  "ca": "ca.pem",
  "cert": "collector.pem",
  "key": "collector.key",
  "agents": {
    "node-a": "https://127.0.0.1:7443",
    "node-b": "https://127.0.0.1:7444",
    "node-c": "https://127.0.0.1:7445"
  },
  "control_planes": ["https://127.0.0.1:8441", "https://127.0.0.1:8442", "https://127.0.0.1:8443"],
  "readers": ["dashboard"],
  "dashboard_dir": "../dashboard/dist",
  "interval": "3s"
}
```

The collector's certificate needs the dashboard's DNS name or IP address as a
server SAN, and the identity accepted by agents and controllers as a DNS SAN.
Give it client and server authentication usages. Configure its identity via
`-telemetry-readers` on node agents and `telemetry_readers` on control planes.
Open the dashboard with the private CA trusted and an allowlisted client
certificate installed in the browser.

## Storage profiling and limits

`go test -bench 'BenchmarkTelemetry' -benchtime=1s` measures a durable metric
write and a one-hour query over 1,200 points on one of three nodes. Metrics and
logs persist locally through the WAL. The store has no automatic retention or
WAL compaction. Bounded Docker log polling can miss entries during sustained
bursts, rotation or downtime. Recent overview events live in memory. The longer
term storage choice remains open pending a sustained log-heavy profile.

## Session log

- 2026-12-13 — Implemented the collector, indexed time-range queries for node,
  workload and container telemetry, and the dashboard. Added a process-failure
  demo and initial KV benchmarks. The Chrome check confirmed that the same open
  dashboard updated through the outage and replica restoration.
- 2026-12-13 — Added the optional `observed_at` overview field with Arjun's
  approval. It identifies a collection cycle even if every node probe fails.
  Container and workload CPU deltas skip the gap across an outage. Log pulls
  share a two-second deadline and at most eight workers. An oversized window
  retries with fewer lines and reports incomplete coverage. Explicit zero
  query limits are invalid. Chrome verified failover, log selection and a
  stale overview. Retention and the long-term storage choice remain open.
