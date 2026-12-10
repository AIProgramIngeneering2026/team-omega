import json
import threading
import unittest
from datetime import datetime, timezone
from email.message import Message
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from unittest.mock import patch

from omega_rooms.dispatcher import Dispatcher, Registry
from omega_rooms.job import BookingRequest, DomainError, Interval, JobState
from omega_rooms.repository import InMemoryRepository, Room
from omega_rooms.schedule_adapter import HttpScheduleAdapter
from omega_rooms.tools import BookingTool


NOW = datetime(2026, 11, 21, 8, tzinfo=timezone.utc)


class _ScheduleHandler(BaseHTTPRequestHandler):
    def do_GET(self):
        body = json.dumps({"busy_rooms": []}).encode("utf-8")
        self.server.received_path = self.path
        self.send_response(200)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, format, *args):
        pass


class ScheduleAdapterTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.server = ThreadingHTTPServer(("127.0.0.1", 0), _ScheduleHandler)
        cls.thread = threading.Thread(target=cls.server.serve_forever, daemon=True)
        cls.thread.start()
        cls.url = f"http://127.0.0.1:{cls.server.server_port}/availability"

    @classmethod
    def tearDownClass(cls):
        cls.server.shutdown()
        cls.server.server_close()
        cls.thread.join()

    def test_successful_external_call_confirms_booking(self):
        repository = InMemoryRepository([Room("A-301", "А-301", 30, ())])
        dispatcher = Dispatcher(
            repository,
            Registry([BookingTool(repository, HttpScheduleAdapter(self.url), lambda: NOW)]),
            lambda: NOW,
        )

        job = dispatcher.book(
            "BookingTool", "alice", "request-1",
            BookingRequest("A-301", "2026-11-21T15:00:00+05:00", "2026-11-21T16:00:00+05:00"),
        )

        self.assertEqual(job.state, JobState.CONFIRMED)
        self.assertIn("room_id=A-301", self.server.received_path)
        self.assertIn("start_at=2026-11-21T10%3A00%3A00%2B00%3A00", self.server.received_path)

    def test_rejects_bad_http_contract_after_reading_response_body(self):
        class FakeResponse:
            status = 200
            headers = Message()
            body_read = False

            def __enter__(self):
                return self

            def __exit__(self, *args):
                return False

            def read(self):
                self.body_read = True
                return b'{"busy_rooms": []}'

        response = FakeResponse()
        with patch("omega_rooms.schedule_adapter.urlopen", return_value=response):
            with self.assertRaises(DomainError) as caught:
                HttpScheduleAdapter(self.url).busy_rooms(set(), _interval(), timeout=1)

        self.assertTrue(response.body_read)
        self.assertEqual(caught.exception.code, "SCHEDULE_INVALID_RESPONSE")

    def test_rejects_non_success_http_status(self):
        class FakeResponse:
            status = 204
            headers = Message()
            headers["Content-Type"] = "application/json"

            def __enter__(self):
                return self

            def __exit__(self, *args):
                return False

            def read(self):
                return b'{"busy_rooms": []}'

        with patch("omega_rooms.schedule_adapter.urlopen", return_value=FakeResponse()):
            with self.assertRaises(DomainError) as caught:
                HttpScheduleAdapter(self.url).busy_rooms(set(), _interval(), timeout=1)

        self.assertEqual(caught.exception.code, "SCHEDULE_INVALID_RESPONSE")


def _interval():
    return Interval(
        datetime(2026, 11, 21, 10, tzinfo=timezone.utc),
        datetime(2026, 11, 21, 11, tzinfo=timezone.utc),
    )


if __name__ == "__main__":
    unittest.main()
