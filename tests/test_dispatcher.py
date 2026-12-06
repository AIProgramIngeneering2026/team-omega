from datetime import datetime, timezone
from unittest import TestCase
from unittest.mock import Mock, sentinel

from omega_rooms.dispatcher import BookingWork, Dispatcher, Registry, Tool
from omega_rooms.job import BookingRequest, DomainError, Interval, JobState, error
from omega_rooms.repository import InMemoryRepository


NOW = datetime(2026, 11, 21, 8, tzinfo=timezone.utc)
SLOT = Interval(NOW.replace(hour=10), NOW.replace(hour=11))


class DispatcherTest(TestCase):
    def setUp(self):
        self.repo = InMemoryRepository()
        self.tool = Mock(spec=Tool)
        self.tool.name = "registered"
        self.dispatcher = Dispatcher(self.repo, Registry([self.tool]), lambda: NOW)

    def test_dispatcher_execute_for_registered_operation_returns_tool_result(self):
        self.tool.execute.return_value = sentinel.result

        result = self.dispatcher.execute("registered", sentinel.params)

        self.assertIs(result, sentinel.result)
        self.tool.execute.assert_called_once_with(sentinel.params)

    def test_dispatcher_execute_when_tool_raises_domain_error_preserves_reason(self):
        reason = error("VALIDATION_ERROR", "participants", "Укажите целое число от 1")
        self.tool.execute.side_effect = DomainError(reason)

        with self.assertRaises(DomainError) as caught:
            self.dispatcher.execute("registered", sentinel.params)

        self.assertEqual(caught.exception.reason, reason)

    def test_dispatcher_execute_when_tool_crashes_hides_error_details(self):
        self.tool.execute.side_effect = RuntimeError("private implementation detail")

        with self.assertRaises(DomainError) as caught:
            self.dispatcher.execute("registered", sentinel.params)

        self.assertEqual(caught.exception.code, "INTERNAL_ERROR")
        self.assertEqual(caught.exception.details[0].field, "$")
        self.assertNotIn("private implementation detail", str(caught.exception))

    def test_dispatcher_booking_when_tool_returns_unexpected_result_fails_job(self):
        request = BookingRequest("A-301", SLOT.start.isoformat(), SLOT.end.isoformat())
        self.tool.execute.return_value = sentinel.unexpected_outcome

        job, claimed = self.dispatcher.book_with_status("registered", "alice", "key", request)

        self.assertTrue(claimed)
        self.assertEqual(job.state, JobState.FAILED)
        self.assertEqual(job.error.code, "INTERNAL_ERROR")
        self.assertEqual(self.repo.get(job.id), job)
        self.tool.execute.assert_called_once_with(BookingWork(job.id, request))

    def test_dispatcher_booking_when_request_repeats_reuses_confirmed_job(self):
        request = BookingRequest("A-301", SLOT.start.isoformat(), SLOT.end.isoformat())
        self.tool.execute.side_effect = lambda work: self.repo.confirm(work.job_id, SLOT)
        first, first_claimed = self.dispatcher.book_with_status("registered", "alice", "key", request)

        replay, replay_claimed = self.dispatcher.book_with_status(
            "registered", "alice", "key", request,
        )

        self.assertTrue(first_claimed)
        self.assertEqual(first.state, JobState.CONFIRMED)
        self.assertFalse(replay_claimed)
        self.assertEqual(replay, first)
        self.tool.execute.assert_called_once_with(BookingWork(first.id, request))
