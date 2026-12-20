import json
import unittest
from datetime import datetime, timezone

from fastapi.testclient import TestClient

from omega_rooms.api import create_app
from omega_rooms.dispatcher import Dispatcher, Registry
from omega_rooms.repository import InMemoryRepository, Room
from omega_rooms.tools import BookingTool, InMemorySchedule


class ApiCorrelationTests(unittest.TestCase):
    def setUp(self):
        now = datetime(2026, 12, 13, 8, tzinfo=timezone.utc)
        repository = InMemoryRepository([Room("A-301", "A-301", 30)])
        tool = BookingTool(repository, InMemorySchedule(), lambda: now)
        dispatcher = Dispatcher(repository, Registry([tool]), lambda: now)
        self.client = TestClient(create_app(dispatcher, {"header-secret-for-test": "alice"}))
        self.headers = {
            "Authorization": "Bearer header-secret-for-test",
            "Idempotency-Key": "correlation-test",
        }

    def test_create_and_read_are_correlated_without_logging_secrets(self):
        with self.assertLogs(level="INFO") as captured:
            created = self.client.post("/jobs", headers=self.headers, json={
                "room_id": "A-301", "start_at": "2026-12-13T10:00:00Z",
                "end_at": "2026-12-13T11:00:00Z",
            })
            self.assertEqual(created.status_code, 201)
            job_id = created.json()["id"]
            create_correlation_id = created.headers["X-Correlation-ID"]

            read = self.client.get(f"/jobs/{job_id}", headers=self.headers)
            self.assertEqual(read.status_code, 200)
            read_correlation_id = read.headers["X-Correlation-ID"]

        self.assertNotEqual(create_correlation_id, read_correlation_id)
        events = [json.loads(record.getMessage()) for record in captured.records if record.getMessage().startswith("{")]
        job_events = [event for event in events if event.get("event") in {"job.started", "job.finished"}]
        self.assertEqual([event["event"] for event in job_events], ["job.started", "job.finished"])
        for event in job_events:
            self.assertEqual(event["job_id"], job_id)
            self.assertEqual(event["correlation_id"], create_correlation_id)

        request_events = [event for event in events if event.get("event") == "http.request.completed"]
        self.assertEqual(len(request_events), 2)
        self.assertEqual(request_events[0]["correlation_id"], create_correlation_id)
        self.assertEqual(request_events[1]["correlation_id"], read_correlation_id)
        self.assertEqual(request_events[0]["job_id"], job_id)
        self.assertEqual(request_events[1]["job_id"], job_id)
        self.assertNotIn("header-secret-for-test", "\n".join(record.getMessage() for record in captured.records))


if __name__ == "__main__":
    unittest.main()
