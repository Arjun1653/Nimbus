# agent/ — Layer 5: AI Ops Agent

**Status: Phase 5 mock demo passed on Docker Desktop and Chrome. Live Claude verification requires a key.**

## What this module will be

Python (not Go — LLM/agent tooling ecosystem). Watches Layer 4 for anomalies, reasons about root
cause using an LLM, either proposes or autonomously executes remediation (restart / reschedule /
roll back) **through the Layer 3 control API only — never touching infrastructure directly.**
Logs every diagnosis + action + outcome to a persistent incident log. Directly extends the
author's prior autonomous-coding-agent project patterns.

## Before starting this module

1. Read `docs/PROJECT_BRIEF.md` and `docs/INTERFACES.md`.
2. Confirm `observability/` Phase 4 demo has passed.
3. The action set is deliberately restricted — FR-AGENT-5: restart, reschedule, roll back to
   last-known-good image, and *nothing else*. Do not add new action types without updating
   `docs/INTERFACES.md`'s L3→L4 control API and flagging it — this is a safety boundary, not
   just a scope boundary.

## Requirements (SRS §3.5, FR-AGENT-1..5)

Periodically evaluate metrics/logs for anomalies (crash-looping, sustained high resource use,
unreachable nodes); use an LLM to reason about likely root cause with relevant recent history;
propose-for-approval or (if autonomous mode configured) execute directly via the orchestrator's
control API; record every diagnosis + action + reasoning trail in a persistent incident log;
never act outside the predefined safe set.

## Phase 5 demo target

Full kill-a-node scenario, narrated end-to-end by the agent's incident log (plain-English note:
what happened, what it did, confirmation no further action needed).

## Run the demo

From the repository root, with Docker Desktop running and `nginx:alpine`
already present locally:

```powershell
npm --prefix dashboard ci
npm --prefix dashboard run build
cd agent
python -m unittest discover -s tests -v
python demo.py --provider mock --browser 'C:\Program Files\Google\Chrome\Application\chrome.exe'
```

`demo.py` builds the Go binaries, creates a temporary CA and cluster, submits
three replicas, and kills the leader and its paired node agent. It checks the
incident against the replacement leader and running replicas, restarts the
agent, and verifies persistence. It removes its processes and test containers.
OpenSSL is needed for the demo certificates. It can be found on PATH or supplied
with `--openssl`. Omit `--browser` for an API-only check.

Set a workspace-scoped Claude Developer API key as `ANTHROPIC_API_KEY` only
in the shell that runs the live demo. For an organization-scoped key, also set
`ANTHROPIC_WORKSPACE_ID`. The live demo requests at most one diagnosis and
reports a failure if it gets only the local fallback.

```powershell
$nimbusClaudeKey = Read-Host 'Claude Developer API key' -AsSecureString
try {
  $env:ANTHROPIC_API_KEY = [System.Net.NetworkCredential]::new('', $nimbusClaudeKey).Password
  python demo.py --provider claude --browser 'C:\Program Files\Google\Chrome\Application\chrome.exe'
} finally {
  Remove-Item Env:ANTHROPIC_API_KEY -ErrorAction SilentlyContinue
  Remove-Variable nimbusClaudeKey
}
```

## Deploy the monitor

The three arguments `ca`, `cert`, and `key` refer to PEM files. The agent
certificate needs client authentication and a DNS SAN allowed by the
collector's `readers` and the control plane's `remediators`. It also needs
server authentication and a SAN matching its dashboard URL. The dashboard
session uses its own certificate and a trusted private CA.

```json
{
  "listen": "127.0.0.1:8450",
  "ca": "ca.pem",
  "cert": "ops.pem",
  "key": "ops.key",
  "readers": ["dashboard"],
  "observability": "https://127.0.0.1:8448",
  "control_planes": {
    "node-a": "https://127.0.0.1:8441",
    "node-b": "https://127.0.0.1:8442",
    "node-c": "https://127.0.0.1:8443"
  },
  "dashboard_dir": "../dashboard/dist",
  "journal": "state/incidents.sqlite3",
  "poll_seconds": 3,
  "confirm_seconds": 6,
  "settle_seconds": 15,
  "daily_call_limit": 8,
  "cooldown_seconds": 900,
  "autonomous_restart": false
}
```

Run `python -m nimbus_agent --config agent.json` for mock mode, or add
`--provider claude` for live diagnosis. The API key is only read in live
mode. Use one monitoring process per SQLite journal. Keep the journal for
both incident and budget continuity.

`--list` prints recent incidents. `--approve INCIDENT_ID` rechecks an
unexpired proposal against fresh L4 observations and the current L3 workload
before committing the allowlisted action. The optional autonomous policy
permits restart only, with a 15-minute cooldown per replica. Reschedule and
rollback require operator approval. A possibly accepted action is never
automatically repeated after a timeout.

## Claude usage

- Local rules confirm anomalies over multiple observations. The agent lets
  Raft and scheduling recover node failures before requesting a diagnosis
  when possible. Routine polling and incident closure never call Claude.
- One paid attempt is reserved per incident in SQLite. A cooldown suppresses
  repeated signals and a UTC daily cap limits attempts across restarts. Calls
  count against the cap even if there is no response. There are no automatic
  retries. A cap of zero uses local summaries. The optional `total_call_limit`
  also caps attempts across all days in the same journal. The demo sets it to
  one and uses a new temporary journal for each invocation.
- The default model is Claude Haiku 5.5 at low effort. Each call uses one
  bounded packet of up to 5,000 bytes of serialized evidence, with at most
  five points per series and up to 320 output tokens. Only counts and error
  markers derived from recent logs are sent. Raw container logs stay local.
  Reported input and output token counts are journaled on successful responses.
- The local cap applies to this journal. Use Claude Console controls for a
  shared account-wide budget. See [Claude Haiku 5.5](https://platform.claude.com/docs/en/models/haiku-5-5/overview).

## Session log

- 2026-12-13 — Ran the mock failover demo. After killing node-c's controller
  and agent, node-a became leader and all three desired replicas were running
  on reachable nodes. The monitor recorded that no action was needed. Chrome
  displayed the resolved incident, the journal survived a monitor restart,
  and Docker confirmed the test containers were removed. Seven Python tests
  passed, including concurrent budget reservations and unknown action outcomes.
- 2026-12-13 — Fourteen tests pass after the project review. The monitor skips
  cached or stale polls, confirms failures on the same container and verifies
  running containers against node samples before reporting recovery. It rechecks
  freshness after slow evidence and approval reads. The demo restricts the
  API key to the live monitor process. The mock demo verified recovery and
  journal persistence again. No paid API call was made.
