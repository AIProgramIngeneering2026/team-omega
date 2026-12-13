import json
import threading
import unittest
from collections import defaultdict
from datetime import datetime, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from time import monotonic, sleep
from unittest.mock import patch
from urllib.parse import urlsplit

from fastapi.testclient import TestClient

from omega_rooms.api import create_app
from omega_rooms.dispatcher import Dispatcher, Registry
from omega_rooms.job import BookingRequest, DomainError, Interval, JobState
from omega_rooms.repository import InMemoryRepository, Room
from omega_rooms.schedule_adapter import HttpScheduleAdapter
from omega_rooms.tools import BookingTool


NOW = datetime(2026, 11, 21, 8, tzinfo=timezone.utc)


class _ScheduleHandler(BaseHTTPRequestHandler):
    def do_GET(self):
        busy_rooms = ["A-301", "A-301"] if self.path.startswith("/duplicate?") else []
        body = json.dumps({"busy_rooms": busy_rooms}).encode("utf-8")
        self.server.received_path = self.path
        try:
            if self.path.startswith("/stall?"):
                sleep(3)
            route = urlsplit(self.path).path
            if route == "/temporary-status" and not self.server.responses[route]:
                status = 503
            else:
                status = {"/bad-status": 503, "/permanent-status": 401}.get(route, 200)
            self.send_response(status)
            if not self.path.startswith("/bad-content-type?"):
                self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            if self.path.startswith("/slow?"):
                for byte in body:
                    self.wfile.write(bytes([byte]))
                    sleep(0.1)
            else:
                self.wfile.write(body)
        except (BrokenPipeError, ConnectionResetError, ConnectionAbortedError):
            # The client may close the connection while the fake is still sending.
            pass

    def log_request(self, code="-", size="-"):
        route = urlsplit(self.path).path
        self.server.responses[route].append(code)
        self.server.last_response = (route, code)

    def log_message(self, format, *args):
        pass


class ScheduleAdapterTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.server = ThreadingHTTPServer(("127.0.0.1", 0), _ScheduleHandler)
        cls.server.responses = defaultdict(list)
        cls.thread = threading.Thread(target=cls.server.serve_forever, daemon=True)
        cls.thread.start()
        cls.url = f"http://127.0.0.1:{cls.server.server_port}"

    @classmethod
    def tearDownClass(cls):
        cls.server.shutdown()
        cls.server.server_close()
        cls.thread.join()

    def setUp(self):
        self.server.responses.clear()

    def book(self, url):
        repository = InMemoryRepository([Room("A-301", "А-301", 30, ())])
        dispatcher = Dispatcher(
            repository,
            Registry([BookingTool(repository, HttpScheduleAdapter(url), lambda: NOW)]),
            lambda: NOW,
        )

        job = dispatcher.book(
            "BookingTool", "alice", "request-1",
            BookingRequest("A-301", "2026-11-21T15:00:00+05:00", "2026-11-21T16:00:00+05:00"),
        )
        return job, repository

    def test_successful_external_call_confirms_booking(self):
        job, _ = self.book(f"{self.url}/availability")
        self.assertEqual(job.state, JobState.CONFIRMED)
        self.assertIn("room_id=A-301", self.server.received_path)
        self.assertIn("start_at=2026-11-21T10%3A00%3A00%2B00%3A00", self.server.received_path)

    def test_duplicate_busy_room_fails_booking(self):
        job, repository = self.book(f"{self.url}/duplicate")

        self.assertEqual(job.state, JobState.FAILED)
        self.assertEqual(job.error.code, "SCHEDULE_INVALID_RESPONSE")
        self.assertEqual(repository.busy_rooms({"A-301"}, _interval()), set())

    def test_stalled_response_exhausts_attempt_timeout(self):
        started = monotonic()
        job, repository = self.book(f"{self.url}/stall")
        elapsed = monotonic() - started

        self.assertEqual(job.state, JobState.FAILED)
        self.assertEqual(job.error.code, "SCHEDULE_TIMEOUT")
        self.assertLess(elapsed, 2.8)
        self.assertEqual(repository.busy_rooms({"A-301"}, _interval()), set())

    def test_slow_body_exhausts_total_budget_before_attempt_timeout(self):
        with patch("omega_rooms.tools._SCHEDULE_TIMEOUT", 0.4):
            started = monotonic()
            job, repository = self.book(f"{self.url}/slow")
            elapsed = monotonic() - started

        self.assertEqual(job.state, JobState.FAILED)
        self.assertEqual(job.error.code, "SCHEDULE_TIMEOUT")
        self.assertLess(elapsed, 1.2)
        self.assertEqual(repository.busy_rooms({"A-301"}, _interval()), set())

    def test_retry_after_temporary_status_confirms_booking(self):
        job, _ = self.book(f"{self.url}/temporary-status")

        self.assertEqual(self.server.responses["/temporary-status"], [503, 200])
        self.assertEqual(job.state, JobState.CONFIRMED)

    def test_retry_policy_treats_permanent_status_as_terminal(self):
        job, repository = self.book(f"{self.url}/permanent-status")

        self.assertEqual(self.server.responses["/permanent-status"], [401])
        self.assertEqual(job.state, JobState.FAILED)
        self.assertEqual(job.error.code, "SCHEDULE_INVALID_RESPONSE")
        self.assertEqual(repository.busy_rooms({"A-301"}, _interval()), set())

    def test_retry_limit_returns_failure_after_two_temporary_responses(self):
        job, repository = self.book(f"{self.url}/bad-status")

        self.assertEqual(self.server.responses["/bad-status"], [503, 503])
        self.assertEqual(job.state, JobState.FAILED)
        self.assertEqual(job.error.code, "SCHEDULE_INVALID_RESPONSE")
        self.assertEqual(repository.busy_rooms({"A-301"}, _interval()), set())

    def test_retry_does_not_start_when_budget_is_exhausted(self):
        def clock():
            return 5.0 if self.server.responses.get("/bad-status") else 0.0

        with patch("omega_rooms.schedule_adapter.monotonic", side_effect=clock):
            job, repository = self.book(f"{self.url}/bad-status")

        self.assertEqual(self.server.responses["/bad-status"], [503])
        self.assertEqual(job.state, JobState.FAILED)
        self.assertEqual(job.error.code, "SCHEDULE_TIMEOUT")
        self.assertEqual(repository.busy_rooms({"A-301"}, _interval()), set())

    def test_schedule_http_failure_is_visible_in_job_events(self):
        repository = InMemoryRepository([Room("A-301", "А-301", 30, ())])
        adapter = HttpScheduleAdapter(f"{self.url}/bad-status")
        dispatcher = Dispatcher(
            repository, Registry([BookingTool(repository, adapter, lambda: NOW)]), lambda: NOW,
        )
        app = create_app(dispatcher, {"synthetic-demo-token": "demo-owner"})
        self.server.last_response = None

        with TestClient(app) as client, self.assertLogs("omega_rooms.dispatcher", "INFO") as logs:
            response = client.post(
                "/jobs",
                headers={"Authorization": "Bearer synthetic-demo-token", "Idempotency-Key": "demo-key"},
                json={
                    "room_id": "A-301", "start_at": "2026-11-21T10:00:00Z",
                    "end_at": "2026-11-21T11:00:00Z",
                },
            )

        self.assertEqual(self.server.last_response, ("/bad-status", 503))
        self.assertEqual(response.status_code, 201)
        job = response.json()
        self.assertEqual(job["state"], "failed")
        self.assertEqual(job["error"]["code"], "SCHEDULE_INVALID_RESPONSE")
        events = [json.loads(record.getMessage()) for record in logs.records]
        job_events = [event for event in events if event["job_id"] == job["id"]]
        self.assertEqual([event["event"] for event in job_events], ["job.started", "job.finished"])
        self.assertEqual(job_events[1]["outcome"], "failed")
        self.assertEqual(job_events[1]["error_code"], "SCHEDULE_INVALID_RESPONSE")
        self.assertNotIn("synthetic-demo-token", "\n".join(logs.output))

    def test_rejects_bad_http_contract_after_reading_response_body(self):
        adapter = HttpScheduleAdapter(f"{self.url}/bad-content-type")
        with patch.object(adapter, "_validate_response", wraps=adapter._validate_response) as validate:
            with self.assertRaises(DomainError) as caught:
                adapter.busy_rooms({"A-301"}, _interval(), timeout=2)

        self.assertEqual(validate.call_args.args[2], b'{"busy_rooms": []}')
        self.assertEqual(caught.exception.code, "SCHEDULE_INVALID_RESPONSE")

    def test_rejects_non_success_http_status(self):
        adapter = HttpScheduleAdapter(f"{self.url}/bad-status")
        with self.assertRaises(DomainError) as caught:
            adapter.busy_rooms({"A-301"}, _interval(), timeout=2)

        self.assertEqual(caught.exception.code, "SCHEDULE_INVALID_RESPONSE")


def _interval():
    return Interval(
        datetime(2026, 11, 21, 10, tzinfo=timezone.utc),
        datetime(2026, 11, 21, 11, tzinfo=timezone.utc),
    )


if __name__ == "__main__":
    unittest.main()
