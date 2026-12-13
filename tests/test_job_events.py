import json
from datetime import datetime, timezone
from unittest import TestCase

from omega_rooms.dispatcher import Dispatcher, Registry
from omega_rooms.job import BookingRequest, JobState
from omega_rooms.repository import InMemoryRepository, Room
from omega_rooms.tools import BookingTool, InMemorySchedule


NOW = datetime(2026, 12, 13, 8, tzinfo=timezone.utc)


class JobEventsTest(TestCase):
    def setUp(self):
        repository = InMemoryRepository([Room("A-301", "А-301", 30, ())])
        tool = BookingTool(repository, InMemorySchedule(), lambda: NOW)
        self.dispatcher = Dispatcher(repository, Registry([tool]), lambda: NOW)

    def book_and_check_events(self, room_id, state, level, error_code):
        request = BookingRequest(room_id, "2026-12-13T10:00:00Z", "2026-12-13T11:00:00Z")
        with self.assertLogs("omega_rooms.dispatcher", "INFO") as logs:
            job = self.dispatcher.book("BookingTool", "test-owner", "test-key", request)

        self.assertEqual(job.state, state)
        events = [json.loads(record.getMessage()) for record in logs.records]
        self.assertEqual([event["event"] for event in events], ["job.started", "job.finished"])
        for event, record in zip(events, logs.records):
            self.assertEqual(event["job_id"], str(job.id))
            self.assertEqual(event["operation"], "BookingTool")
            self.assertEqual(event["level"], record.levelname)
            self.assertEqual(datetime.fromisoformat(event["timestamp"]).tzinfo, timezone.utc)
        self.assertEqual(events[0]["level"], "INFO")
        self.assertEqual(events[1]["level"], level)
        self.assertEqual(events[1]["outcome"], state.value)
        self.assertEqual(events[1].get("error_code"), error_code)

    def test_confirmed_job_logs_start_and_success(self):
        self.book_and_check_events("A-301", JobState.CONFIRMED, "INFO", None)

    def test_rejected_job_logs_start_and_error_code(self):
        self.book_and_check_events("missing", JobState.REJECTED, "WARNING", "ROOM_NOT_FOUND")
