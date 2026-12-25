"""Persistable operator advice and decision value objects."""

from dataclasses import dataclass
from datetime import datetime
from enum import Enum
from uuid import UUID


class DecisionChoice(str, Enum):
    ACCEPT = "accept"
    REJECT = "reject"


@dataclass(frozen=True)
class AdviceEvidence:
    field: str
    value: str


@dataclass(frozen=True)
class AdviceProposal:
    action: str
    reason: str
    evidence: tuple[AdviceEvidence, ...]
    confidence: float


@dataclass(frozen=True)
class AdviceDecision:
    choice: DecisionChoice
    comment: str
    decided_at: datetime


@dataclass(frozen=True)
class JobAdvice:
    id: UUID
    job_id: UUID
    action: str
    reason: str
    evidence: tuple[AdviceEvidence, ...]
    confidence: float
    created_at: datetime
    decision: AdviceDecision | None = None
