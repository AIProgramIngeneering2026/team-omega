from dataclasses import replace
from datetime import datetime, timedelta, timezone
from unittest import TestCase
from uuid import UUID

from omega_rooms.job import BookingRequest, DomainError, Interval, Job, JobState, error


START = datetime(2026, 11, 21, 10, tzinfo=timezone.utc)
END = START + timedelta(hours=1)
TICK = timedelta(microseconds=1)
SLOT = Interval(START, END)
REJECTION = error("ROOM_UNAVAILABLE", "room_id", "Аудитория занята")
FAILURE = error("SCHEDULE_TIMEOUT", "$", "Вышло время проверки")


class JobTransitionsTest(TestCase):
    def setUp(self):
        created = Job(
            id=UUID(int=1),
            owner_id="alice",
            idempotency_key="key",
            request=BookingRequest("A-301", START.isoformat(), END.isoformat()),
        )
        self.jobs = {
            JobState.CREATED: created,
            JobState.CHECKING: replace(created, state=JobState.CHECKING),
            JobState.CONFIRMED: replace(created, state=JobState.CONFIRMED, interval=SLOT),
            JobState.REJECTED: replace(created, state=JobState.REJECTED, error=REJECTION),
            JobState.FAILED: replace(created, state=JobState.FAILED, error=FAILURE),
            JobState.CANCELLED: replace(created, state=JobState.CANCELLED, interval=SLOT),
            JobState.COMPLETED: replace(created, state=JobState.COMPLETED, interval=SLOT),
        }

    def test_job_transition_from_allowed_state_returns_expected_snapshot(self):
        cases = (
            ("start", (), JobState.CREATED, JobState.CHECKING),
            ("confirm", (SLOT,), JobState.CHECKING, JobState.CONFIRMED),
            ("reject", (REJECTION,), JobState.CHECKING, JobState.REJECTED),
            ("fail", (FAILURE,), JobState.CHECKING, JobState.FAILED),
            ("cancel", (START - TICK,), JobState.CONFIRMED, JobState.CANCELLED),
            ("complete_if_due", (END,), JobState.CONFIRMED, JobState.COMPLETED),
            ("complete_if_due", (END + TICK,), JobState.CONFIRMED, JobState.COMPLETED),
        )
        for operation, args, source, target in cases:
            with self.subTest(operation=operation, args=args, source=source, target=target):
                job = self.jobs[source]
                expected = self.jobs[target]

                result = getattr(job, operation)(*args)

                self.assertEqual(result, expected)

    def test_job_transition_from_disallowed_state_raises_domain_error(self):
        cases = (
            ("start", (), JobState.CREATED),
            ("confirm", (SLOT,), JobState.CHECKING),
            ("reject", (REJECTION,), JobState.CHECKING),
            ("fail", (FAILURE,), JobState.CHECKING),
            ("cancel", (START - TICK,), JobState.CONFIRMED),
        )
        for operation, args, allowed in cases:
            for state, job in self.jobs.items():
                if state == allowed:
                    continue
                with self.subTest(operation=operation, state=state):
                    original = replace(job)

                    with self.assertRaises(DomainError) as caught:
                        getattr(job, operation)(*args)

                    self.assertEqual(caught.exception.code, "INVALID_JOB_TRANSITION")
                    self.assertEqual(caught.exception.details[0].field, "state")
                    self.assertEqual(job, original)

    def test_job_cancel_at_or_after_start_raises_domain_error(self):
        for now in (START, START + TICK):
            with self.subTest(now=now):
                job = self.jobs[JobState.CONFIRMED]

                with self.assertRaises(DomainError) as caught:
                    job.cancel(now)

                self.assertEqual(caught.exception.code, "CANCELLATION_TOO_LATE")
                self.assertEqual(caught.exception.details[0].field, "start_at")

    def test_job_completion_before_end_keeps_original_snapshot(self):
        job = self.jobs[JobState.CONFIRMED]
        original = replace(job)

        result = job.complete_if_due(END - TICK)

        self.assertEqual(result, original)

    def test_job_completion_from_nonconfirmed_state_keeps_original_snapshot(self):
        for state, job in self.jobs.items():
            if state == JobState.CONFIRMED:
                continue
            with self.subTest(state=state):
                original = replace(job)

                result = job.complete_if_due(END)

                self.assertEqual(result, original)
