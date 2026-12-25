import json
import sqlite3
import tempfile
import unittest
from contextlib import closing
from datetime import datetime, timezone
from pathlib import Path
from uuid import UUID

from omega_rooms.advice import AdviceEvidence, AdviceProposal, DecisionChoice
from omega_rooms.job import BookingRequest, DomainError, Interval, Job, JobState, error
from omega_rooms.repository import InMemoryRepository, Room
from omega_rooms.sqlite_repository import SQLiteRepository


class AdviceRepositoryTests(unittest.TestCase):
    def setUp(self):
        self.now = datetime(2026, 12, 25, 10, 30, tzinfo=timezone.utc)
        self.clock = lambda: self.now
        self.proposal = AdviceProposal(
            action="review_schedule",
            reason="Проверьте состояние расписания перед ручным решением по брони.",
            evidence=(AdviceEvidence("error.code", "SCHEDULE_INVALID_RESPONSE"),),
            confidence=0.8,
        )

    def _failed_job(self, job_id):
        return Job(
            UUID(job_id), "operator-1", f"key-{job_id}", BookingRequest("A-301", "start", "end"),
            JobState.FAILED, error=error("SCHEDULE_INVALID_RESPONSE", "schedule", "Invalid response"),
        )

    def _create_old_sqlite_database(self, path, job):
        migration = Path(__file__).parents[1] / "omega_rooms" / "migrations" / "001_initial.sql"
        with closing(sqlite3.connect(path)) as connection, connection as db:
            db.executescript(migration.read_text(encoding="utf-8"))
            db.execute(
                """INSERT INTO jobs
                (id, owner, idem_key, room_id, start_at, end_at, state,
                 interval_start, interval_end, error_json)
                VALUES (?, ?, ?, ?, ?, ?, ?, NULL, NULL, ?)""",
                (str(job.id), job.owner_id, job.idempotency_key, job.request.room_id,
                 job.request.start_at, job.request.end_at, job.state.value,
                 json.dumps({
                     "code": job.error.code, "message": job.error.message,
                     "details": [detail.__dict__ for detail in job.error.details],
                 })),
            )
            old_client_row = tuple(db.execute("SELECT * FROM jobs WHERE id = ?", (str(job.id),)).fetchone())
        return old_client_row

    def test_sqlite_migrates_existing_job_and_survives_restart(self):
        job = self._failed_job("65b6fd45-f52c-4ba3-a855-65f3895e7ef8")
        with tempfile.TemporaryDirectory() as directory:
            database = Path(directory) / "p8.sqlite3"
            old_client_before = self._create_old_sqlite_database(database, job)

            repository = SQLiteRepository(database, [Room("A-301", "Room A-301", 30)])
            with closing(sqlite3.connect(database)) as connection, connection as db:
                self.assertEqual([1, 2], [row[0] for row in db.execute(
                    "SELECT version FROM schema_migrations ORDER BY version"
                )])
            with self.assertRaises(DomainError) as no_advice:
                repository.get_advice(job.id)
            self.assertEqual("ADVICE_NOT_FOUND", no_advice.exception.code)

            old_job = repository.get_for_owner(job.owner_id, job.id, self.clock)
            self.assertEqual(job.state, old_job.state)
            self.assertEqual(job.error, old_job.error)
            advice = repository.create_advice(job.id, self.proposal, self.clock)
            self.assertIsNone(advice.decision)
            decided = repository.decide_advice(
                advice.id, DecisionChoice.ACCEPT, "Сверю ответ расписания вручную.", self.clock,
            )
            self.assertEqual(self.now, decided.decision.decided_at)

            restarted = SQLiteRepository(database, [Room("A-301", "Room A-301", 30)])
            restored = restarted.get_advice(job.id)
            self.assertEqual(decided, restored)
            self.assertEqual(old_job, restarted.get_for_owner(job.owner_id, job.id, self.clock))
            self.assertEqual(
                decided,
                restarted.decide_advice(
                    advice.id, DecisionChoice.ACCEPT, "Сверю ответ расписания вручную.",
                    lambda: datetime(2027, 1, 1, tzinfo=timezone.utc),
                ),
            )
            with self.assertRaises(DomainError) as conflict:
                restarted.decide_advice(advice.id, DecisionChoice.REJECT, "Другое решение", self.clock)
            self.assertEqual("ADVICE_DECISION_CONFLICT", conflict.exception.code)

            with closing(sqlite3.connect(database)) as connection, connection as db:
                old_client_after = tuple(db.execute("SELECT * FROM jobs WHERE id = ?", (str(job.id),)).fetchone())
            self.assertEqual(old_client_before, old_client_after)

    def test_only_one_advice_is_created_for_a_job(self):
        job = self._failed_job("1d3c0a82-10e8-4780-9c95-c6f142b6500d")
        repository = InMemoryRepository([Room("A-301", "Room A-301", 30)], saved_jobs=[job])
        first = repository.create_advice(job.id, self.proposal, self.clock)
        second = repository.create_advice(job.id, AdviceProposal(
            "different_action", "Another response", self.proposal.evidence, 0.2,
        ), self.clock)
        self.assertEqual(first, second)

    def test_unfinished_job_cannot_receive_advice(self):
        job = Job(
            UUID("1d3c0a82-10e8-4780-9c95-c6f142b6500e"), "operator-1", "key-running",
            BookingRequest("A-301", "start", "end"), JobState.CHECKING,
        )
        repository = InMemoryRepository([Room("A-301", "Room A-301", 30)], saved_jobs=[job])
        with self.assertRaises(DomainError) as unfinished:
            repository.create_advice(job.id, self.proposal, self.clock)
        self.assertEqual("JOB_NOT_FINISHED", unfinished.exception.code)

    def test_decision_requires_existing_advice_and_nonempty_comment(self):
        job = self._failed_job("1d3c0a82-10e8-4780-9c95-c6f142b6500f")
        repository = InMemoryRepository([Room("A-301", "Room A-301", 30)], saved_jobs=[job])
        with self.assertRaises(DomainError) as missing:
            repository.decide_advice(job.id, DecisionChoice.ACCEPT, "ok", self.clock)
        self.assertEqual("ADVICE_NOT_FOUND", missing.exception.code)

        advice = repository.create_advice(job.id, self.proposal, self.clock)
        with self.assertRaises(DomainError) as blank:
            repository.decide_advice(advice.id, DecisionChoice.ACCEPT, "  ", self.clock)
        self.assertEqual("INVALID_ADVICE_DECISION", blank.exception.code)

    def test_invalid_proposal_is_not_saved(self):
        job = self._failed_job("1d3c0a82-10e8-4780-9c95-c6f142b65010")
        repository = InMemoryRepository([Room("A-301", "Room A-301", 30)], saved_jobs=[job])
        for proposal in (
            AdviceProposal(" ", "reason", self.proposal.evidence, 0.5),
            AdviceProposal("review_schedule", "reason", (), 0.5),
            AdviceProposal("review_schedule", "reason", self.proposal.evidence, 1.01),
        ):
            with self.subTest(proposal=proposal), self.assertRaises(DomainError) as invalid:
                repository.create_advice(job.id, proposal, self.clock)
            self.assertEqual("INVALID_ADVICE", invalid.exception.code)
            with self.assertRaises(DomainError):
                repository.get_advice(job.id)

    def test_naive_clock_values_are_rejected(self):
        job = self._failed_job("1d3c0a82-10e8-4780-9c95-c6f142b65011")
        repository = InMemoryRepository([Room("A-301", "Room A-301", 30)], saved_jobs=[job])
        with self.assertRaises(ValueError):
            repository.create_advice(job.id, self.proposal, lambda: datetime(2026, 12, 25, 10, 30))
        advice = repository.create_advice(job.id, self.proposal, self.clock)
        with self.assertRaises(ValueError):
            repository.decide_advice(
                advice.id, DecisionChoice.ACCEPT, "Сверю расписание.",
                lambda: datetime(2026, 12, 25, 10, 30),
            )

    def test_sqlite_room_reads_still_use_existing_repository_path(self):
        with tempfile.TemporaryDirectory() as directory:
            repository = SQLiteRepository(Path(directory) / "rooms.sqlite3", [Room("A-301", "Room A-301", 30)])
            interval = Interval(datetime(2026, 12, 25, 10, tzinfo=timezone.utc),
                                datetime(2026, 12, 25, 11, tzinfo=timezone.utc))
            self.assertEqual(set(), repository.busy_rooms({"A-301"}, interval))


if __name__ == "__main__":
    unittest.main()
