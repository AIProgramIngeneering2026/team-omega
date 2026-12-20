"""PostgreSQL-backed repository for durable jobs and idempotency claims."""

import json
from contextlib import contextmanager
from datetime import datetime
from pathlib import Path
from typing import Callable, Iterable
from uuid import UUID

import psycopg
from psycopg.rows import dict_row
from psycopg.types.json import Jsonb

from .job import BookingRequest, DomainError, Error, ErrorDetail, Interval, Job, JobState, error
from .repository import InMemoryRepository, Room


class PostgresRepository(InMemoryRepository):
    """Persist Job state in PostgreSQL; room catalog remains application configuration."""

    def __init__(self, dsn: str, rooms: Iterable[Room] = ()):
        if not dsn:
            raise ValueError("PostgreSQL DSN must not be empty")
        self.dsn = dsn
        self._rooms = tuple(rooms)
        super().__init__(self._rooms)
        self._migrate()
        self._load()

    @contextmanager
    def _connect(self):
        with psycopg.connect(self.dsn, row_factory=dict_row) as connection:
            yield connection

    def is_ready(self) -> bool:
        """Check that the Job table is accessible through a fresh connection."""
        try:
            with psycopg.connect(self.dsn, connect_timeout=2) as db:
                db.execute("SET LOCAL statement_timeout = '2s'")
                db.execute("SELECT 1 FROM jobs LIMIT 1")
        except psycopg.Error:
            return False
        return True

    def _migrate(self):
        migration = Path(__file__).parent / "migrations" / "001_postgres.sql"
        with self._connect() as db:
            for statement in migration.read_text(encoding="utf-8").split(";"):
                if statement.strip():
                    db.execute(statement)

    def _decode(self, row):
        reason = row["error_json"]
        if isinstance(reason, str):
            reason = json.loads(reason)
        err = Error(reason["code"], reason["message"], tuple(ErrorDetail(**d) for d in reason["details"])) if reason else None
        interval = Interval(datetime.fromisoformat(row["interval_start"]), datetime.fromisoformat(row["interval_end"])) if row["interval_start"] else None
        return Job(UUID(str(row["id"])), row["owner"], row["idem_key"], BookingRequest(row["room_id"], row["start_at"], row["end_at"]), JobState(row["state"]), interval, err)

    def _load(self):
        with self._connect() as db:
            self._jobs = {UUID(str(row["id"])): self._decode(row) for row in db.execute("SELECT * FROM jobs").fetchall()}
            self._keys = {(job.owner_id, job.idempotency_key): job.id for job in self._jobs.values()}

    def _persist(self, db, jobs):
        for job in jobs:
            reason = None if job.error is None else Jsonb({
                "code": job.error.code, "message": job.error.message,
                "details": [detail.__dict__ for detail in job.error.details],
            })
            db.execute("""INSERT INTO jobs (id, owner, idem_key, room_id, start_at, end_at, state,
                interval_start, interval_end, error_json) VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)
                ON CONFLICT (id) DO UPDATE SET state=EXCLUDED.state,
                interval_start=EXCLUDED.interval_start, interval_end=EXCLUDED.interval_end,
                error_json=EXCLUDED.error_json""",
                (job.id, job.owner_id, job.idempotency_key, job.request.room_id,
                 job.request.start_at, job.request.end_at, job.state.value,
                 job.interval.start.isoformat() if job.interval else None,
                 job.interval.end.isoformat() if job.interval else None, reason))

    def _write(self, method, *args):
        with self._connect() as db:
            # Serialize state transitions across application processes.
            db.execute("SELECT pg_advisory_xact_lock(7242026)")
            self._jobs = {UUID(str(row["id"])): self._decode(row) for row in db.execute("SELECT * FROM jobs").fetchall()}
            self._keys = {(job.owner_id, job.idempotency_key): job.id for job in self._jobs.values()}
            result = method(*args)
            self._persist(db, self._jobs.values())
            return result

    def claim(self, *args): return self._write(super().claim, *args)
    def start(self, *args): return self._write(super().start, *args)
    def reject(self, *args): return self._write(super().reject, *args)
    def fail(self, *args): return self._write(super().fail, *args)
    def confirm(self, *args): return self._write(super().confirm, *args)
    def cancel(self, *args): return self._write(super().cancel, *args)
    def get_for_owner(self, *args): return self._write(super().get_for_owner, *args)
    def recover(self): return self._write(super().recover)

    def busy_rooms(self, room_ids: set[str], interval: Interval) -> set[str]:
        self._load()
        return super().busy_rooms(room_ids, interval)
