"""Durable incident state and a shared budget for paid requests."""

import json
import sqlite3
import time
import uuid
from contextlib import closing, contextmanager
from datetime import datetime, timezone
from pathlib import Path


def stamp(value=None):
    return datetime.fromtimestamp(time.time() if value is None else value, timezone.utc).isoformat()


class Journal:
    def __init__(self, path):
        self.path = Path(path)
        self.path.parent.mkdir(parents=True, exist_ok=True)
        with closing(self.connect()) as db:
            db.executescript("""
                PRAGMA journal_mode=WAL;
                CREATE TABLE IF NOT EXISTS incident (
                    id TEXT PRIMARY KEY, fingerprint TEXT NOT NULL,
                    created REAL NOT NULL, active INTEGER NOT NULL, body TEXT NOT NULL
                );
                CREATE UNIQUE INDEX IF NOT EXISTS incident_active
                    ON incident(fingerprint) WHERE active = 1;
                CREATE TABLE IF NOT EXISTS paid_call (
                    incident_id TEXT PRIMARY KEY, fingerprint TEXT NOT NULL,
                    requested REAL NOT NULL, input_tokens INTEGER, output_tokens INTEGER
                );
                CREATE INDEX IF NOT EXISTS paid_call_time ON paid_call(requested);
                CREATE INDEX IF NOT EXISTS paid_call_target ON paid_call(fingerprint, requested);
                CREATE TABLE IF NOT EXISTS action_attempt (
                    incident_id TEXT PRIMARY KEY, fingerprint TEXT NOT NULL, requested REAL NOT NULL
                );
            """)

    def connect(self):
        return sqlite3.connect(self.path, timeout=5)

    @contextmanager
    def transaction(self):
        with closing(self.connect()) as db, db:
            db.execute("BEGIN IMMEDIATE")
            yield db

    def open(self, signal, now):
        with self.transaction() as db:
            exists = db.execute(
                "SELECT id FROM incident WHERE fingerprint=? AND active=1",
                (signal["fingerprint"],),
            ).fetchone()
            if exists:
                return None
            incident = {
                "incident_id": uuid.uuid4().hex,
                "timestamp": stamp(now),
                "signal": signal,
                "phase": "detected",
                "active": True,
                "action_taken": "none",
                "outcome": "Awaiting diagnosis",
                "events": [{"at": stamp(now), "message": signal["symptom"]}],
            }
            db.execute(
                "INSERT INTO incident VALUES (?, ?, ?, 1, ?)",
                (incident["incident_id"], signal["fingerprint"], now, json.dumps(incident)),
            )
            return incident

    def list(self, limit=50, active=None):
        with closing(self.connect()) as db:
            if active is None:
                rows = db.execute("SELECT body FROM incident ORDER BY created DESC LIMIT ?", (limit,))
            else:
                rows = db.execute(
                    "SELECT body FROM incident WHERE active=? ORDER BY created DESC LIMIT ?",
                    (int(active), limit),
                )
            return [json.loads(row[0]) for row in rows]

    def get(self, incident_id):
        with closing(self.connect()) as db:
            row = db.execute("SELECT body FROM incident WHERE id=?", (incident_id,)).fetchone()
            return json.loads(row[0]) if row else None

    def patch(self, incident_id, changes, message, *, expected=None, active=None):
        with self.transaction() as db:
            row = db.execute("SELECT body FROM incident WHERE id=?", (incident_id,)).fetchone()
            if row is None:
                return None
            incident = json.loads(row[0])
            if expected is not None and incident["phase"] != expected:
                return None
            if active is not None and incident["active"] != active:
                return None
            incident.update(changes)
            incident["events"].append({"at": stamp(), "message": message})
            db.execute(
                "UPDATE incident SET body=?, active=? WHERE id=?",
                (json.dumps(incident), int(incident["active"]), incident_id),
            )
            return incident

    def reserve_call(self, incident, now, daily_limit, cooldown, *, total_limit=None):
        """Count attempts before I/O, including requests with an unknown outcome."""
        day = int(now // 86400) * 86400
        fingerprint = incident["signal"]["fingerprint"]
        with self.transaction() as db:
            if db.execute("SELECT 1 FROM paid_call WHERE incident_id=?", (incident["incident_id"],)).fetchone():
                return "A model call was already reserved for this incident"
            if total_limit is not None and db.execute("SELECT count(*) FROM paid_call").fetchone()[0] >= total_limit:
                return "Total model call budget reached for this journal"
            if db.execute("SELECT count(*) FROM paid_call WHERE requested >= ?", (day,)).fetchone()[0] >= daily_limit:
                return "Daily model call budget reached"
            if cooldown and db.execute(
                "SELECT 1 FROM paid_call WHERE fingerprint=? AND requested > ?",
                (fingerprint, now - cooldown),
            ).fetchone():
                return "Repeated signal is within the model cooldown"
            db.execute(
                "INSERT INTO paid_call (incident_id, fingerprint, requested) VALUES (?, ?, ?)",
                (incident["incident_id"], fingerprint, now),
            )
            return None

    def usage(self, incident_id, input_tokens, output_tokens):
        with self.transaction() as db:
            db.execute(
                "UPDATE paid_call SET input_tokens=?, output_tokens=? WHERE incident_id=?",
                (input_tokens, output_tokens, incident_id),
            )

    def claim_action(self, incident_id, action, automated, now):
        with self.transaction() as db:
            row = db.execute("SELECT body FROM incident WHERE id=? AND active=1", (incident_id,)).fetchone()
            if row is None:
                return False
            incident = json.loads(row[0])
            if incident["phase"] != "proposed" or incident["proposal"] != action:
                return False
            fingerprint = incident["signal"]["fingerprint"]
            if automated and db.execute(
                "SELECT 1 FROM action_attempt WHERE fingerprint=? AND requested > ?",
                (fingerprint, now - 900),
            ).fetchone():
                return False
            db.execute("INSERT INTO action_attempt VALUES (?, ?, ?)", (incident_id, fingerprint, now))
            incident.update(phase="action_started", action_taken=action,
                            action_started_at=now, outcome="Action attempt recorded")
            incident["events"].append({
                "at": stamp(now), "message": "Autonomous restart requested" if automated else "Operator approved remediation",
            })
            db.execute("UPDATE incident SET body=? WHERE id=?", (json.dumps(incident), incident_id))
            return True
