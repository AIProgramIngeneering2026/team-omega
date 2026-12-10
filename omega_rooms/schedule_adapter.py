"""HTTP-адаптер к сервису университетского расписания."""

import json
import os
from urllib.error import HTTPError, URLError
from urllib.parse import urlencode
from urllib.request import Request, urlopen

from .job import DomainError, Interval, error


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
        params = [
            ("room_id", room_id) for room_id in sorted(room_ids)
        ] + [
            ("start_at", interval.start.isoformat()),
            ("end_at", interval.end.isoformat()),
        ]
        separator = "&" if "?" in self._base_url else "?"
        request = Request(
            f"{self._base_url}{separator}{urlencode(params)}",
            headers={"Accept": "application/json"},
            method="GET",
        )

        try:
            try:
                response = urlopen(request, timeout=timeout)
            except HTTPError as exc:
                # Считываем тело ошибки, но статус, отличный от 200, всё равно
                # нарушает контракт.
                body = exc.read()
                return self._validate_response(exc.code, exc.headers, body, room_ids)
            with response:
                body = response.read()
                return self._validate_response(response.status, response.headers, body, room_ids)
        except DomainError:
            raise
        except URLError as exc:
            if isinstance(exc.reason, (TimeoutError, OSError)) and (
                isinstance(exc.reason, TimeoutError)
                or getattr(exc.reason, "errno", None) in {60, 110, 10060}
            ):
                raise DomainError(error(
                    "SCHEDULE_TIMEOUT", "$", "Вышло время проверки расписания",
                )) from None
            raise DomainError(error(
                "SCHEDULE_UNAVAILABLE", "$", "Источник расписания недоступен",
            )) from None
        except (TimeoutError, OSError) as exc:
            if isinstance(exc, TimeoutError) or getattr(exc, "errno", None) in {60, 110, 10060}:
                raise DomainError(error(
                    "SCHEDULE_TIMEOUT", "$", "Вышло время проверки расписания",
                )) from None
            raise DomainError(error(
                "SCHEDULE_UNAVAILABLE", "$", "Источник расписания недоступен",
            )) from None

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
