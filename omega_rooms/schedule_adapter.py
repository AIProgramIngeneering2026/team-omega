"""HTTP-адаптер к сервису университетского расписания."""

import asyncio
import json
import os
from time import monotonic
from urllib.parse import urlencode

import httpx

from .job import DomainError, Interval, error


_ATTEMPT_TIMEOUT = 2.0
_MAX_ATTEMPTS = 2
_RETRYABLE_STATUSES = frozenset({502, 503, 504})


class HttpScheduleAdapter:
    """Возвращает занятые аудитории из настраиваемого HTTP-сервиса расписания.

    Контракт поставщика: ``GET <base_url>?room_id=...&start_at=...&end_at=...``,
    ответ ``200``, заголовок ``Content-Type: application/json`` и JSON-объект
    вида ``{"busy_rooms": ["A-301"]}``.
    """

    def __init__(self, base_url: str | None = None):
        self._base_url = (base_url or os.environ.get("OMEGA_SCHEDULE_URL", "")).strip()
        if not self._base_url:
            raise ValueError("Укажите URL расписания через OMEGA_SCHEDULE_URL или base_url")

    def busy_rooms(self, room_ids: set[str], interval: Interval, *, timeout: float) -> set[str]:
        deadline = monotonic() + timeout
        params = [
            ("room_id", room_id) for room_id in sorted(room_ids)
        ] + [
            ("start_at", interval.start.isoformat()),
            ("end_at", interval.end.isoformat()),
        ]
        separator = "&" if "?" in self._base_url else "?"
        url = f"{self._base_url}{separator}{urlencode(params)}"

        # Closing the loop does not wait for an outstanding OS DNS lookup.
        loop = asyncio.new_event_loop()
        try:
            for _ in range(_MAX_ATTEMPTS):
                remaining = deadline - monotonic()
                if remaining <= 0:
                    raise asyncio.TimeoutError
                response = loop.run_until_complete(
                    asyncio.wait_for(self._get(url), timeout=min(_ATTEMPT_TIMEOUT, remaining)),
                )
                if response.status_code not in _RETRYABLE_STATUSES:
                    break
        except (asyncio.TimeoutError, httpx.TimeoutException):
            raise DomainError(error(
                "SCHEDULE_TIMEOUT", "$", "Вышло время проверки расписания",
            )) from None
        except httpx.RequestError:
            raise DomainError(error(
                "SCHEDULE_UNAVAILABLE", "$", "Источник расписания недоступен",
            )) from None
        finally:
            loop.close()

        return self._validate_response(response.status_code, response.headers, response.content, room_ids)

    @staticmethod
    async def _get(url: str) -> httpx.Response:
        async with httpx.AsyncClient(timeout=None) as client:
            return await client.get(url, headers={"Accept": "application/json"})

    @staticmethod
    def _validate_response(status: int, headers, body: bytes, room_ids: set[str]) -> set[str]:
        content_type = headers.get("Content-Type", "").split(";", 1)[0].strip().lower()
        if status != 200 or content_type != "application/json":
            raise DomainError(error(
                "SCHEDULE_INVALID_RESPONSE", "$",
                "Ответ расписания не соответствует HTTP-контракту",
            ))
        try:
            payload = json.loads(body.decode("utf-8"))
        except (UnicodeDecodeError, json.JSONDecodeError):
            raise DomainError(error(
                "SCHEDULE_INVALID_RESPONSE", "$", "Некорректное тело ответа расписания",
            )) from None
        if not isinstance(payload, dict) or set(payload) != {"busy_rooms"}:
            raise DomainError(error(
                "SCHEDULE_INVALID_RESPONSE", "$", "Некорректное тело ответа расписания",
            ))
        busy = payload["busy_rooms"]
        if (
            not isinstance(busy, list)
            or any(not isinstance(room_id, str) for room_id in busy)
            or len(set(busy)) != len(busy)
            or not set(busy) <= room_ids
        ):
            raise DomainError(error(
                "SCHEDULE_INVALID_RESPONSE", "$", "Некорректное тело ответа расписания",
            ))
        return set(busy)
