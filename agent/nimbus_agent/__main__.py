"""Run the mock or live Nimbus incident monitor."""

import argparse
import json
import logging
import signal
import sys
from pathlib import Path
from threading import Event, Thread

from .client import ApiError, Client, Control, Observations
from .journal import Journal
from .model import DEFAULT_CLAUDE_MODEL, ClaudeModel, MockModel, ModelError
from .ops import SIGNAL_KINDS, Supervisor
from .web import dashboard_server


def bounded(cfg, name, default, low, high):
    value = cfg.get(name, default)
    if type(value) is not int or not low <= value <= high:
        raise ValueError(f"{name} must be an integer between {low} and {high}")
    return value


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--config", required=True, type=Path)
    parser.add_argument("--provider", choices=("mock", "claude"), default="mock")
    commands = parser.add_mutually_exclusive_group()
    commands.add_argument("--approve", metavar="INCIDENT_ID")
    commands.add_argument("--list", action="store_true")
    args = parser.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")
    try:
        cfg = json.loads(args.config.read_text(encoding="utf-8"))
        journal = Journal(cfg["journal"])
        if args.list:
            print(json.dumps({"items": journal.list()}, indent=2))
            return 0
        tls_files = (cfg["ca"], cfg["cert"], cfg["key"])
        client = Client(*tls_files)
        observations = Observations(client, cfg["observability"])
        controller = Control(client, cfg["control_planes"])
        model = MockModel()
        if args.provider == "claude" and not args.approve:
            model = ClaudeModel(cfg.get("claude_model", DEFAULT_CLAUDE_MODEL))
        interval = bounded(cfg, "poll_seconds", 3, 1, 3600)
        confirm = bounded(cfg, "confirm_seconds", 6, 1, 3600)
        settle = bounded(cfg, "settle_seconds", 15, confirm, 3600)
        if type(cfg.get("autonomous_restart", False)) is not bool:
            raise ValueError("autonomous_restart must be true or false")
        enabled_signals = cfg.get("enabled_signals", sorted(SIGNAL_KINDS))
        if not isinstance(enabled_signals, list) or not enabled_signals or any(
            not isinstance(kind, str) or kind not in SIGNAL_KINDS for kind in enabled_signals
        ):
            raise ValueError("enabled_signals must list known anomaly types")
        supervisor = Supervisor(
            observations, controller, model, journal, confirm=confirm, settle=settle,
            daily_limit=bounded(cfg, "daily_call_limit", 8, 0, 100),
            total_limit=bounded(cfg, "total_call_limit", 0, 0, 1_000_000) if "total_call_limit" in cfg else None,
            cooldown=bounded(cfg, "cooldown_seconds", 900, 0, 86400),
            autonomous_restart=cfg.get("autonomous_restart", False),
            sample_age=bounded(cfg, "max_sample_age_seconds", 30, 2, 3600),
            enabled_signals=enabled_signals,
        )
        if args.approve:
            if supervisor.approve(args.approve):
                print("Remediation committed. Check the incident log for the observed outcome.")
                return 0
            print("No remediation was confirmed. Check the incident state and current workload.", file=sys.stderr)
            return 1
        with dashboard_server(cfg["listen"], *tls_files, cfg["readers"],
                              observations, journal, cfg.get("dashboard_dir")) as server:
            threading = Thread(target=server.serve_forever, daemon=True)
            threading.start()
            stop = Event()
            for name in ("SIGINT", "SIGTERM"):
                signal.signal(getattr(signal, name), lambda *_: stop.set())
            logging.info("Nimbus incident monitor listening on %s with provider %s", cfg["listen"], model.name)
            try:
                while not stop.is_set():
                    try:
                        supervisor.tick()
                    except ApiError as error:
                        supervisor.pending.clear()
                        logging.warning("Telemetry poll unavailable: %s", error)
                    stop.wait(interval)
            finally:
                server.shutdown()
                threading.join()
        return 0
    except (OSError, KeyError, ValueError, ModelError) as error:
        print(f"Nimbus agent: {error}", file=sys.stderr)
        return 2


if __name__ == "__main__":
    sys.exit(main())
