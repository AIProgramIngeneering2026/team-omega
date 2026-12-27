import logging
from dataclasses import dataclass
from datetime import datetime, timezone
from threading import Lock
from typing import Callable, Iterable, Protocol
from uuid import UUID, uuid4

from .advice import AdviceDecision, AdviceProposal, DecisionChoice, JobAdvice
from .job import BookingRequest, DomainError, Error, Interval, Job, JobState, error


logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class Room:
    id: str
    name: str
    capacity: int
    equipment: tuple[str, ...] = ()


class Repository(Protocol):
    def claim(
        self, owner: str, key: str, request: BookingRequest, clock: Callable[[], datetime],
    ) -> tuple[Job, bool]: ...

    def start(self, job_id: UUID) -> Job: ...
    def reject(self, job_id: UUID, reason: Error) -> Job: ...
    def fail(self, job_id: UUID, reason: Error) -> Job: ...
    def release(self, job_id: UUID) -> None: ...
    def recover(self) -> tuple[Job, ...]: ...
    def get_for_owner(self, owner: str, job_id: UUID, clock: Callable[[], datetime]) -> Job: ...
    def cancel(self, owner: str, job_id: UUID, clock: Callable[[], datetime]) -> Job: ...
    def rooms(self) -> tuple[Room, ...]: ...
    def busy_rooms(self, room_ids: set[str], interval: Interval) -> set[str]: ...
    def confirm(self, job_id: UUID, interval: Interval) -> Job: ...
    def create_advice(
        self, job_id: UUID, proposal: AdviceProposal, clock: Callable[[], datetime],
    ) -> JobAdvice: ...
    def get_advice(self, job_id: UUID) -> JobAdvice: ...
    def decide_advice(
        self, advice_id: UUID, choice: DecisionChoice, comment: str,
        clock: Callable[[], datetime],
    ) -> JobAdvice: ...


class InMemoryRepository:
    def __init__(self, rooms: Iterable[Room] = (), *, saved_jobs: Iterable[Job] = ()):
        self._lock = Lock()
        self._rooms = tuple(rooms)
        self._jobs = {job.id: job for job in saved_jobs}
        self._advice: dict[UUID, JobAdvice] = {}
        self._keys = {(job.owner_id, job.idempotency_key): job.id for job in self._jobs.values()}
        self._active: set[UUID] = set()

    def _get(self, job_id: UUID) -> Job:
        job = self._jobs.get(job_id)
        if job is None:
            raise DomainError(error("JOB_NOT_FOUND", "job_id", "Заявка не найдена"))
        return job

    def _get_for_owner(self, owner: str, job_id: UUID) -> Job:
        job = self._get(job_id)
        if job.owner_id != owner:
            raise DomainError(error("JOB_NOT_FOUND", "job_id", "Заявка не найдена"))
        return job

    def _save(self, job: Job) -> Job:
        self._jobs[job.id] = job
        return job

    def claim(
        self, owner: str, key: str, request: BookingRequest, clock: Callable[[], datetime],
    ) -> tuple[Job, bool]:
        with self._lock:
            job_id = self._keys.get((owner, key))
            if job_id is not None:
                job = self._jobs[job_id]
                if job.request != request:
                    raise DomainError(error(
                        "IDEMPOTENCY_KEY_REUSED", "Idempotency-Key",
                        "Этот ключ уже использован с другими параметрами заявки",
                    ))
                return self._save(job.complete_if_due(clock())), False

            job = self._save(Job(uuid4(), owner, key, request))
            self._keys[owner, key] = job.id
            self._active.add(job.id)
            return job, True

    def start(self, job_id: UUID) -> Job:
        with self._lock:
            return self._save(self._get(job_id).start())

    def get(self, job_id: UUID) -> Job:
        with self._lock:
            return self._get(job_id)

    def get_for_owner(self, owner: str, job_id: UUID, clock: Callable[[], datetime]) -> Job:
        with self._lock:
            job = self._get_for_owner(owner, job_id)
            return self._save(job.complete_if_due(clock()))

    def confirm(self, job_id: UUID, interval: Interval) -> Job:
        with self._lock:
            job = self._get(job_id)
            try:
                confirmed = job.confirm(interval)
            except DomainError:
                logger.info("Отклонено подтверждение Job %s из состояния %s", job.id, job.state.value)
                raise
            if self._busy_rooms({job.request.room_id}, interval):
                return self._save(job.reject(error(
                    "ROOM_UNAVAILABLE", "room_id", "Интервал пересекается с подтверждённой бронью",
                )))
            return self._save(confirmed)

    def reject(self, job_id: UUID, reason: Error) -> Job:
        with self._lock:
            return self._save(self._get(job_id).reject(reason))

    def fail(self, job_id: UUID, reason: Error) -> Job:
        with self._lock:
            return self._save(self._get(job_id).fail(reason))

    def cancel(self, owner: str, job_id: UUID, clock: Callable[[], datetime]) -> Job:
        with self._lock:
            job = self._get_for_owner(owner, job_id)
            now = clock()
            job = self._save(job.complete_if_due(now))
            return self._save(job.cancel(now))

    def release(self, job_id: UUID) -> None:
        with self._lock:
            self._active.discard(job_id)

    def recover(self) -> tuple[Job, ...]:
        interruption = error("PROCESSING_INTERRUPTED", "$", "Проверка заявки прервана")
        with self._lock:
            recovered = []
            for job in self._jobs.values():
                if job.id in self._active:
                    continue
                if job.state == JobState.CREATED:
                    job = self._save(job.start())
                if job.state == JobState.CHECKING:
                    recovered.append(self._save(job.fail(interruption)))
            return tuple(recovered)

    def rooms(self) -> tuple[Room, ...]:
        return self._rooms

    def busy_rooms(self, room_ids: set[str], interval: Interval) -> set[str]:
        with self._lock:
            return self._busy_rooms(room_ids, interval)

    def _busy_rooms(self, room_ids: set[str], interval: Interval) -> set[str]:
        return {
            job.request.room_id
            for job in self._jobs.values()
            if job.state == JobState.CONFIRMED
            and job.request.room_id in room_ids
            and job.interval.overlaps(interval)
        }

    def create_advice(
        self, job_id: UUID, proposal: AdviceProposal, clock: Callable[[], datetime],
    ) -> JobAdvice:
        with self._lock:
            existing = self._advice.get(job_id)
            if existing is not None:
                return existing

            job = self._get(job_id)
            if job.state in (JobState.CREATED, JobState.CHECKING):
                raise DomainError(error(
                    "JOB_NOT_FINISHED", "job_id", "Совет можно сохранить только для завершённого Job",
                ))
            if (
                not proposal.action.strip() or not proposal.reason.strip() or not proposal.evidence
                or any(not item.field.strip() or not isinstance(item.value, str) for item in proposal.evidence)
            ):
                raise DomainError(error(
                    "INVALID_ADVICE", "advice", "Совет должен содержать действие, обоснование и evidence",
                ))
            if not 0 <= proposal.confidence <= 1:
                raise DomainError(error(
                    "INVALID_ADVICE", "confidence", "Уверенность должна быть от 0 до 1",
                ))

            created_at = clock()
            if created_at.utcoffset() is None:
                raise ValueError("Advice timestamps must include a timezone")
            created_at = created_at.astimezone(timezone.utc)
            advice = JobAdvice(
                id=uuid4(), job_id=job_id, action=proposal.action, reason=proposal.reason,
                evidence=proposal.evidence, confidence=proposal.confidence, created_at=created_at,
            )
            self._advice[job_id] = advice
            return advice

    def get_advice(self, job_id: UUID) -> JobAdvice:
        with self._lock:
            advice = self._advice.get(job_id)
            if advice is None:
                raise DomainError(error("ADVICE_NOT_FOUND", "job_id", "Совет для Job не найден"))
            return advice

    def decide_advice(
        self, advice_id: UUID, choice: DecisionChoice, comment: str,
        clock: Callable[[], datetime],
    ) -> JobAdvice:
        with self._lock:
            advice = next((item for item in self._advice.values() if item.id == advice_id), None)
            if advice is None:
                raise DomainError(error("ADVICE_NOT_FOUND", "advice_id", "Совет не найден"))
            if not comment.strip():
                raise DomainError(error(
                    "INVALID_ADVICE_DECISION", "comment", "Комментарий оператора не должен быть пустым",
                ))
            if advice.decision is not None:
                if advice.decision.choice == choice and advice.decision.comment == comment:
                    return advice
                raise DomainError(error(
                    "ADVICE_DECISION_CONFLICT", "decision", "Решение по совету уже сохранено",
                ))

            choice = DecisionChoice(choice)
            decided_at = clock()
            if decided_at.utcoffset() is None:
                raise ValueError("Advice timestamps must include a timezone")
            decided_at = decided_at.astimezone(timezone.utc)
            updated = JobAdvice(
                id=advice.id, job_id=advice.job_id, action=advice.action, reason=advice.reason,
                evidence=advice.evidence, confidence=advice.confidence, created_at=advice.created_at,
                decision=AdviceDecision(choice, comment, decided_at),
            )
            self._advice[advice.job_id] = updated
            return updated
