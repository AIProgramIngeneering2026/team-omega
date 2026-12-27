"""SQLite-backed Repository for durable jobs and atomic idempotency claims."""

import json
import sqlite3
from contextlib import contextmanager
from datetime import datetime
from pathlib import Path
from typing import Callable, Iterable
from uuid import UUID

from .advice import AdviceDecision, AdviceEvidence, AdviceProposal, DecisionChoice, JobAdvice
from .job import BookingRequest, DomainError, Error, ErrorDetail, Interval, Job, JobState, error
from .repository import InMemoryRepository, Room


class SQLiteRepository(InMemoryRepository):
    """Repository that persists its job state in SQLite.

    The room catalog remains configuration supplied by the application. Every
    state-changing operation is serialized by SQLite's write transaction.
    """

    def __init__(self, database: str | Path, rooms: Iterable[Room] = ()):
        self.database = str(database)
        self._rooms = tuple(rooms)
        super().__init__(self._rooms)
        self._migrate()
        self._load()

    @contextmanager
    def _connect(self):
        connection = sqlite3.connect(self.database, timeout=10, isolation_level=None)
        connection.row_factory = sqlite3.Row
        connection.execute("PRAGMA foreign_keys = ON")
        try:
            yield connection
        finally:
            connection.close()

    def _migrate(self):
        with self._connect() as db:
            migrations = Path(__file__).parent / "migrations"
            migration_files = [migrations / "001_initial.sql"] + sorted(migrations.glob("0[0-9][0-9]_sqlite.sql"))
            for migration in migration_files:
                db.executescript(migration.read_text(encoding="utf-8"))

    def _decode(self, row):
        reason = json.loads(row["error_json"]) if row["error_json"] else None
        err = Error(reason["code"], reason["message"], tuple(ErrorDetail(**d) for d in reason["details"])) if reason else None
        interval = Interval(datetime.fromisoformat(row["interval_start"]), datetime.fromisoformat(row["interval_end"])) if row["interval_start"] else None
        return Job(UUID(row["id"]), row["owner"], row["idem_key"], BookingRequest(row["room_id"], row["start_at"], row["end_at"]), JobState(row["state"]), interval, err)

    def _load(self):
        with self._connect() as db:
            self._jobs = {UUID(row["id"]): self._decode(row) for row in db.execute("SELECT * FROM jobs")}
            self._keys = {(j.owner_id, j.idempotency_key): j.id for j in self._jobs.values()}
            self._advice = {
                UUID(row["job_id"]): self._decode_advice(row)
                for row in db.execute("SELECT * FROM job_advice")
            }

    def _decode_advice(self, row):
        evidence = json.loads(row["evidence_json"])
        decision = None
        if row["decision"] is not None:
            decision = AdviceDecision(
                DecisionChoice(row["decision"]), row["decision_comment"],
                datetime.fromisoformat(row["decided_at"]),
            )
        return JobAdvice(
            UUID(row["id"]), UUID(row["job_id"]), row["action"], row["reason"],
            tuple(AdviceEvidence(**item) for item in evidence), row["confidence"],
            datetime.fromisoformat(row["created_at"]), decision,
        )

    def _persist(self, db, jobs):
        for j in jobs:
            e = None if j.error is None else json.dumps({"code": j.error.code, "message": j.error.message, "details": [d.__dict__ for d in j.error.details]})
            db.execute("""INSERT INTO jobs VALUES (?,?,?,?,?,?,?,?,?,?) ON CONFLICT(id) DO UPDATE SET
                state=excluded.state, interval_start=excluded.interval_start,
                interval_end=excluded.interval_end, error_json=excluded.error_json""",
                (str(j.id), j.owner_id, j.idempotency_key, j.request.room_id, j.request.start_at,
                 j.request.end_at, j.state.value, j.interval.start.isoformat() if j.interval else None,
                 j.interval.end.isoformat() if j.interval else None, e))

    def _persist_advice(self, db):
        for advice in self._advice.values():
            decision = advice.decision
            db.execute("""INSERT INTO job_advice
                (id, job_id, action, reason, evidence_json, confidence, created_at,
                 decision, decision_comment, decided_at)
                VALUES (?,?,?,?,?,?,?,?,?,?) ON CONFLICT(job_id) DO UPDATE SET
                decision=excluded.decision, decision_comment=excluded.decision_comment,
                decided_at=excluded.decided_at""",
                (str(advice.id), str(advice.job_id), advice.action, advice.reason,
                 json.dumps([item.__dict__ for item in advice.evidence], separators=(",", ":")),
                 advice.confidence, advice.created_at.isoformat(),
                 decision.choice.value if decision else None,
                 decision.comment if decision else None,
                 decision.decided_at.isoformat() if decision else None))

    def _write(self, method, *args):
        with self._connect() as db:
            db.execute("BEGIN IMMEDIATE")
            self._jobs = {UUID(r["id"]): self._decode(r) for r in db.execute("SELECT * FROM jobs")}
            self._keys = {(j.owner_id, j.idempotency_key): j.id for j in self._jobs.values()}
            self._advice = {
                UUID(r["job_id"]): self._decode_advice(r)
                for r in db.execute("SELECT * FROM job_advice")
            }
            result = method(*args)
            self._persist(db, self._jobs.values())
            self._persist_advice(db)
            db.commit()
            return result

    def claim(self, *args): return self._write(super().claim, *args)
    def start(self, *args): return self._write(super().start, *args)
    def reject(self, *args): return self._write(super().reject, *args)
    def fail(self, *args): return self._write(super().fail, *args)
    def confirm(self, *args): return self._write(super().confirm, *args)
    def cancel(self, *args): return self._write(super().cancel, *args)
    def get_for_owner(self, *args): return self._write(super().get_for_owner, *args)
    def recover(self): return self._write(super().recover)
    def busy_rooms(self, *args):
        self._load()
        return super().busy_rooms(*args)

    def create_advice(self, *args): return self._write(super().create_advice, *args)
    def decide_advice(self, *args): return self._write(super().decide_advice, *args)

    def get_advice(self, job_id):
        with self._connect() as db:
            row = db.execute("SELECT * FROM job_advice WHERE job_id = ?", (str(job_id),)).fetchone()
            if row is None:
                raise DomainError(error("ADVICE_NOT_FOUND", "job_id", "Совет для Job не найден"))
            return self._decode_advice(row)

