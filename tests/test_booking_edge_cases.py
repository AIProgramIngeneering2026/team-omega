from dataclasses import replace
from datetime import datetime, timedelta, timezone
from unittest import TestCase
from unittest.mock import patch

from omega_rooms.dispatcher import Dispatcher, Registry
from omega_rooms.job import BookingRequest, DomainError, Interval, JobState
from omega_rooms.repository import InMemoryRepository, Room
from omega_rooms.tools import BookingTool, InMemorySchedule


NOW = datetime(2026, 11, 21, 8, tzinfo=timezone.utc)
SLOT = Interval(NOW + timedelta(hours=2), NOW + timedelta(hours=3))
ROOM_A = Room("A-301", "А-301", 30)
ROOM_B = Room("B-201", "Б-201", 40)
REQUEST = BookingRequest(ROOM_A.id, SLOT.start.isoformat(), SLOT.end.isoformat())


class BookingEdgeCaseTests(TestCase):
    def setUp(self):
        self.repository = InMemoryRepository([ROOM_A, ROOM_B])
        self.schedule = InMemorySchedule()
        self.tool = BookingTool(self.repository, self.schedule, lambda: NOW)
        self.dispatcher = Dispatcher(self.repository, Registry([self.tool]), lambda: NOW)
        monotonic = patch("omega_rooms.tools.monotonic", return_value=0)
        monotonic.start()
        self.addCleanup(monotonic.stop)

    def test_booking_with_same_key_for_different_owners_creates_independent_jobs(self):
        other_request = replace(REQUEST, room_id=ROOM_B.id)

        first, first_claimed = self.dispatcher.book_with_status(self.tool.name, "alice", "key", REQUEST)
        second, second_claimed = self.dispatcher.book_with_status(
            self.tool.name, "bob", "key", other_request,
        )

        self.assertTrue(first_claimed)
        self.assertTrue(second_claimed)
        self.assertNotEqual(first.id, second.id)
        self.assertEqual((first.owner_id, first.request, first.state), ("alice", REQUEST, JobState.CONFIRMED))
        self.assertEqual(
            (second.owner_id, second.request, second.state), ("bob", other_request, JobState.CONFIRMED),
        )

    def test_booking_while_original_is_checking_rejects_changed_body(self):
        # Both strings denote SLOT.start, but ADR-0002 compares request fields as sent.
        changed = replace(
            REQUEST, start_at=SLOT.start.astimezone(timezone(timedelta(hours=5))).isoformat(),
        )
        execute_booking = self.tool.execute
        observed_states = []
        conflicts = []

        def retry_before_confirmation(work):
            observed_states.append(self.repository.get(work.job_id).state)
            try:
                self.dispatcher.book_with_status(self.tool.name, "alice", "key", changed)
            except DomainError as exc:
                conflicts.append(exc)
            return execute_booking(work)

        with patch.object(self.tool, "execute", side_effect=retry_before_confirmation) as execute:
            original = self.dispatcher.book(self.tool.name, "alice", "key", REQUEST)

        self.assertEqual(observed_states, [JobState.CHECKING])
        self.assertEqual([conflict.code for conflict in conflicts], ["IDEMPOTENCY_KEY_REUSED"])
        self.assertEqual(conflicts[0].details[0].field, "Idempotency-Key")
        self.assertEqual(execute.call_count, 1)
        self.assertEqual(original.state, JobState.CONFIRMED)
        self.assertEqual(original.request, REQUEST)
        self.assertEqual(self.dispatcher.get("alice", original.id), original)

    def test_booking_when_start_equals_current_time_confirms_job(self):
        request = replace(REQUEST, start_at=NOW.isoformat())

        job = self.dispatcher.book(self.tool.name, "alice", "key", request)

        self.assertEqual(job.state, JobState.CONFIRMED)
        self.assertEqual(job.interval, Interval(NOW, SLOT.end))

    def test_booking_when_schedule_returns_list_fails_without_reserving_room(self):
        with patch.object(self.schedule, "busy_rooms", return_value=[]):
            job = self.dispatcher.book(self.tool.name, "alice", "key", REQUEST)

        self.assertEqual(job.state, JobState.FAILED)
        self.assertEqual(job.error.code, "SCHEDULE_INVALID_RESPONSE")
        self.assertEqual(self.repository.busy_rooms({ROOM_A.id}, SLOT), set())
