import tempfile
import unittest
from datetime import datetime, timezone
from pathlib import Path
from unittest.mock import patch

from fastapi.testclient import TestClient

from omega_rooms.api import create_app
from omega_rooms.dispatcher import Dispatcher, Registry
from omega_rooms.job import DomainError, error
from omega_rooms.repository import Room
from omega_rooms.sqlite_repository import SQLiteRepository
from omega_rooms.tools import BookingTool, InMemorySchedule


class ApiDatabaseIntegrationTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.db_path = Path(self.temp.name) / "integration.sqlite3"
        self.room = Room("A-301", "A-301", 30, ("projector",))
        self.repo = SQLiteRepository(self.db_path, [self.room])
        clock = lambda: datetime(2026, 12, 1, 8, tzinfo=timezone.utc)
        tool = BookingTool(self.repo, InMemorySchedule(), clock)
        self.client = TestClient(create_app(Dispatcher(self.repo, Registry([tool]), clock), {"token": "alice"}))
        self.headers = {"Authorization": "Bearer token", "Idempotency-Key": "booking-1"}
        self.body = {"room_id": "A-301", "start_at": "2026-12-01T10:00:00Z", "end_at": "2026-12-01T11:00:00Z"}

    def tearDown(self):
        self.temp.cleanup()

    def test_migrations_create_schema_on_empty_database(self):
        with self.repo._connect() as db:
            self.assertEqual(db.execute("SELECT version FROM schema_migrations").fetchall()[0][0], 1)
            self.assertEqual(db.execute("SELECT COUNT(*) FROM jobs").fetchone()[0], 0)

    def test_api_create_then_read_persists_job(self):
        created = self.client.post("/jobs", headers=self.headers, json=self.body)
        self.assertEqual(created.status_code, 201)
        job_id = created.json()["id"]
        restarted = SQLiteRepository(self.db_path, [self.room])
        clock = lambda: datetime(2026, 12, 1, 8, tzinfo=timezone.utc)
        app = create_app(Dispatcher(restarted, Registry([BookingTool(restarted, InMemorySchedule(), clock)]), clock), {"token": "alice"})
        read = TestClient(app).get(f"/jobs/{job_id}", headers=self.headers)
        self.assertEqual(read.status_code, 200)
        self.assertEqual(read.json()["state"], "confirmed")
        self.assertEqual(read.json()["id"], job_id)

    def test_api_idempotency_and_error_responses(self):
        first = self.client.post("/jobs", headers=self.headers, json=self.body)
        replay = self.client.post("/jobs", headers=self.headers, json=self.body)
        self.assertEqual((first.status_code, replay.status_code), (201, 200))
        self.assertEqual(first.json()["id"], replay.json()["id"])
        changed = {**self.body, "room_id": "A-302"}
        conflict = self.client.post("/jobs", headers=self.headers, json=changed)
        self.assertEqual(conflict.status_code, 409)
        self.assertEqual(conflict.json()["code"], "IDEMPOTENCY_KEY_REUSED")
        errors = [self.client.get("/jobs/not-a-uuid", headers=self.headers), self.client.get("/jobs/00000000-0000-0000-0000-000000000000", headers=self.headers), self.client.post("/jobs", headers={**self.headers, "Content-Type":"text/plain"}, content="not json")]
        self.assertEqual([r.status_code for r in errors], [422,404,415])
        for response in errors:
            self.assertEqual(set(response.json()), {"code", "message", "details"})


    def test_api_replays_saved_schedule_failure_after_restart_until_key_changes(self):
        outage = DomainError(error("SCHEDULE_UNAVAILABLE", "$", "Источник расписания недоступен"))
        with patch.object(InMemorySchedule, "busy_rooms", side_effect=outage):
            failed = self.client.post("/jobs", headers=self.headers, json=self.body)

        self.assertEqual(failed.status_code, 201)
        failed_job = failed.json()
        self.assertEqual(failed_job["state"], "failed")
        self.assertEqual(failed_job["error"]["code"], "SCHEDULE_UNAVAILABLE")

        repository = SQLiteRepository(self.db_path, [self.room])
        schedule = InMemorySchedule()
        clock = lambda: datetime(2026, 12, 1, 8, tzinfo=timezone.utc)
        tool = BookingTool(repository, schedule, clock)
        app = create_app(Dispatcher(repository, Registry([tool]), clock), {"token": "alice"})
        with (
            TestClient(app) as client,
            patch.object(schedule, "busy_rooms", wraps=schedule.busy_rooms) as lookup,
        ):
            replay = client.post("/jobs", headers=self.headers, json=self.body)
            self.assertEqual(replay.status_code, 200)
            self.assertEqual(replay.json()["id"], failed_job["id"])
            self.assertEqual(replay.json()["state"], "failed")
            self.assertEqual(replay.json()["error"], failed_job["error"])
            lookup.assert_not_called()

            retry_headers = {**self.headers, "Idempotency-Key": "booking-2"}
            retry = client.post("/jobs", headers=retry_headers, json=self.body)

        self.assertEqual(retry.status_code, 201)
        self.assertNotEqual(retry.json()["id"], failed_job["id"])
        self.assertEqual(retry.json()["state"], "confirmed")
        self.assertNotIn("error", retry.json())


if __name__ == "__main__":
    unittest.main()
