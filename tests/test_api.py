import asyncio
import sqlite3
import tempfile
import unittest
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from uuid import uuid4

import httpx

from omega_rooms.api import create_app
from omega_rooms.dispatcher import Dispatcher, Registry
from omega_rooms.job import BookingRequest, DomainError, Interval, JobState, error
from omega_rooms.migrate import migrate
from omega_rooms.repository import Room
from omega_rooms.sqlite_repository import SQLiteRepository
from omega_rooms.tools import BookingTool, InMemorySchedule
from omega_rooms.tools import RoomSearchResult


@dataclass
class FakeJob:
    id: object
    request: BookingRequest
    state: JobState = JobState.CONFIRMED
    error: object = None
    created_at: datetime = datetime(2026, 1, 1, tzinfo=timezone.utc)
    updated_at: datetime = datetime(2026, 1, 1, tzinfo=timezone.utc)


class FakeDispatcher:
    def __init__(self):
        self.job = FakeJob(uuid4(), BookingRequest("A-301", "start", "end"))
        self.created = True
        self.rooms = (Room("A-301", "А-301", 30, ("projector",)),)

    def execute(self, operation, params):
        self.operation = operation
        self.params = params
        if hasattr(self, "unexpected_error"):
            raise self.unexpected_error
        return RoomSearchResult(self.rooms)

    def book_with_status(self, operation, owner, key, request):
        self.operation, self.owner, self.key = operation, owner, key
        self.job = FakeJob(self.job.id, request)
        created, self.created = self.created, False
        return self.job, created

    def get(self, owner, job_id):
        self.owner = owner
        return self.job

    def cancel(self, owner, job_id):
        self.owner = owner
        self.job.state = JobState.CANCELLED
        return self.job


class ASGITestClient:
    """Synchronous facade over HTTPX ASGITransport for the unittest suite."""

    def __init__(self, app, *, raise_server_exceptions=True):
        self.app = app
        self.raise_server_exceptions = raise_server_exceptions

    def request(self, method, url, **kwargs):
        async def send():
            transport = httpx.ASGITransport(
                app=self.app,
                raise_app_exceptions=self.raise_server_exceptions,
            )
            async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
                return await client.request(method, url, **kwargs)

        return asyncio.run(send())

    def get(self, url, **kwargs):
        return self.request("GET", url, **kwargs)

    def post(self, url, **kwargs):
        return self.request("POST", url, **kwargs)


class ApiTests(unittest.TestCase):
    def setUp(self):
        self.dispatcher = FakeDispatcher()
        self.client = ASGITestClient(create_app(self.dispatcher, {"test-token": "user-1"}))
        self.headers = {"Authorization": "Bearer test-token"}

    def test_search_routes_to_dispatcher(self):
        response = self.client.post("/rooms/search", headers=self.headers, json={
            "start_at": "2026-12-01T10:00:00Z",
            "end_at": "2026-12-01T11:00:00Z",
            "participants": 10,
            "equipment": ["projector"],
        })
        self.assertEqual(response.status_code, 200)
        self.assertEqual(response.json()["rooms"][0]["id"], "A-301")
        self.assertEqual(self.dispatcher.operation, "SearchRoomsTool")
        self.assertEqual(response.headers["cache-control"], "no-store")

    def test_create_and_replay_job_use_contract_statuses(self):
        headers = {**self.headers, "Idempotency-Key": "request-1"}
        body = {"room_id": "A-301", "start_at": "start", "end_at": "end"}
        created = self.client.post("/jobs", headers=headers, json=body)
        replay = self.client.post("/jobs", headers=headers, json=body)
        self.assertEqual(created.status_code, 201)
        self.assertEqual(replay.status_code, 200)
        self.assertEqual(created.headers["location"], f"/jobs/{self.dispatcher.job.id}")
        self.assertEqual(created.json()["state"], "confirmed")

    def test_get_job_and_cancel_use_authenticated_owner(self):
        job_id = str(self.dispatcher.job.id)
        self.assertEqual(self.client.get(f"/jobs/{job_id}", headers=self.headers).status_code, 200)
        cancelled = self.client.post(f"/jobs/{job_id}/cancel", headers=self.headers)
        self.assertEqual(cancelled.status_code, 200)
        self.assertEqual(cancelled.json()["state"], "cancelled")
        self.assertEqual(self.dispatcher.owner, "user-1")

    def test_missing_token_is_rejected(self):
        response = self.client.get(f"/jobs/{self.dispatcher.job.id}")
        self.assertEqual(response.status_code, 401)
        self.assertEqual(response.json()["code"], "UNAUTHORIZED")

    def test_http_errors_share_the_safe_error_envelope(self):
        cases = (
            ("GET", "/missing", {}, 404, "ROUTE_NOT_FOUND"),
            ("GET", "/jobs", self.headers, 405, "METHOD_NOT_ALLOWED"),
            ("GET", f"/jobs/{self.dispatcher.job.id}", {}, 401, "UNAUTHORIZED"),
        )
        for method, path, headers, status, code in cases:
            with self.subTest(code=code):
                response = self.client.request(method, path, headers=headers)
                body = response.json()
                self.assertEqual(response.status_code, status)
                self.assertEqual(set(body), {"code", "message", "details"})
                self.assertEqual(body["code"], code)
                self.assertTrue(body["message"])
                self.assertTrue(body["details"])
                self.assertEqual(response.headers["cache-control"], "no-store")

    def test_unexpected_errors_do_not_leak_internal_details(self):
        dispatcher = FakeDispatcher()
        dispatcher.unexpected_error = RuntimeError("/srv/omega/secret.sql: SELECT * FROM jobs")
        client = ASGITestClient(
            create_app(dispatcher, {"test-token": "user-1"}), raise_server_exceptions=False,
        )

        response = client.post("/rooms/search", headers=self.headers, json={
            "start_at": "2026-12-01T10:00:00Z",
            "end_at": "2026-12-01T11:00:00Z",
            "participants": 10,
            "equipment": ["projector"],
        })

        self.assertEqual(response.status_code, 500)
        self.assertEqual(set(response.json()), {"code", "message", "details"})
        self.assertEqual(response.json()["code"], "INTERNAL_ERROR")
        self.assertNotIn("secret.sql", response.text)
        self.assertNotIn("SELECT", response.text)

    def test_search_response_is_capped_at_1000_rooms(self):
        self.dispatcher.rooms = tuple(
            Room(f"R-{index:04}", f"Room {index}", 30, ("projector",))
            for index in range(1001)
        )
        response = self.client.post("/rooms/search", headers=self.headers, json={
            "start_at": "2026-12-01T10:00:00Z",
            "end_at": "2026-12-01T11:00:00Z",
            "participants": 10,
            "equipment": ["projector"],
        })
        self.assertEqual(response.status_code, 200)
        self.assertEqual(len(response.json()["rooms"]), 1000)

    def test_search_honors_custom_limit_and_rejects_out_of_range_values(self):
        self.dispatcher.rooms = tuple(
            Room(f"R-{index:04}", f"Room {index}", 30, ("projector",))
            for index in range(5)
        )
        body = {
            "start_at": "2026-12-01T10:00:00Z",
            "end_at": "2026-12-01T11:00:00Z",
            "participants": 10,
            "equipment": ["projector"],
        }
        limited = self.client.post(
            "/rooms/search", headers=self.headers, json={**body, "limit": 2},
        )
        self.assertEqual(limited.status_code, 200)
        self.assertEqual(len(limited.json()["rooms"]), 2)

        for limit in (0, 1001):
            with self.subTest(limit=limit):
                response = self.client.post(
                    "/rooms/search", headers=self.headers, json={**body, "limit": limit},
                )
                self.assertEqual(response.status_code, 422)
                self.assertEqual(response.json()["code"], "VALIDATION_ERROR")
                self.assertEqual(response.json()["details"][0]["field"], "limit")

    def test_search_rejects_client_supplied_job_state(self):
        response = self.client.post("/rooms/search", headers=self.headers, json={
            "start_at": "2026-12-01T10:00:00Z",
            "end_at": "2026-12-01T11:00:00Z",
            "participants": 10,
            "equipment": ["projector"],
            "state": "confirmed",
        })
        self.assertEqual(response.status_code, 422)
        self.assertEqual(response.json()["code"], "VALIDATION_ERROR")

    def test_search_rejects_nonpositive_participants(self):
        response = self.client.post("/rooms/search", headers=self.headers, json={
            "start_at": "2026-12-01T10:00:00Z",
            "end_at": "2026-12-01T11:00:00Z",
            "participants": 0,
            "equipment": [],
        })
        self.assertEqual(response.status_code, 422)
        self.assertEqual(response.json()["details"][0]["field"], "participants")


class SQLiteApiTests(unittest.TestCase):
    def setUp(self):
        self.temp_dir = tempfile.TemporaryDirectory()
        self.database = Path(self.temp_dir.name) / "omega.sqlite3"
        migrate(self.database)
        migrate(self.database)
        self.repository = SQLiteRepository(self.database)
        self.room = Room("A-301", "А-301", 30, ("projector",))
        self.repository.upsert_rooms((self.room,))
        registry = Registry([BookingTool(self.repository, InMemorySchedule())])
        dispatcher = Dispatcher(self.repository, registry)
        self.client = ASGITestClient(create_app(
            dispatcher, {"alice-token": "alice", "bob-token": "bob"},
        ))
        self.alice = {"Authorization": "Bearer alice-token"}
        self.bob = {"Authorization": "Bearer bob-token"}
        self.booking = {
            "room_id": self.room.id,
            "start_at": "2030-06-01T10:00:00Z",
            "end_at": "2030-06-01T11:00:00Z",
        }

    def tearDown(self):
        self.temp_dir.cleanup()

    def test_migrations_apply_to_empty_database_and_are_repeatable(self):
        with sqlite3.connect(self.database) as connection:
            self.assertEqual(connection.execute("SELECT version FROM schema_migrations").fetchall(), [(1,), (2,)])
            self.assertIsNotNone(connection.execute(
                "SELECT name FROM sqlite_master WHERE type='table' AND name='jobs'",
            ).fetchone())

    def test_job_lifecycle_and_owner_isolation_through_http_api(self):
        created = self.client.post(
            "/jobs", headers={**self.alice, "Idempotency-Key": "lifecycle"}, json=self.booking,
        )
        self.assertEqual(created.status_code, 201)
        self.assertEqual(created.json()["state"], "confirmed")
        job_id = created.json()["id"]

        fetched = self.client.get(f"/jobs/{job_id}", headers=self.alice)
        hidden_from_other_owner = self.client.get(f"/jobs/{job_id}", headers=self.bob)
        self.assertEqual(fetched.status_code, 200)
        self.assertEqual(fetched.json()["state"], "confirmed")
        self.assertEqual(hidden_from_other_owner.status_code, 404)
        self.assertEqual(hidden_from_other_owner.json()["code"], "JOB_NOT_FOUND")

    def test_same_key_replays_without_creating_a_second_job(self):
        first = self.client.post(
            "/jobs", headers={**self.alice, "Idempotency-Key": "one-click"}, json=self.booking,
        )
        replay = self.client.post(
            "/jobs", headers={**self.alice, "Idempotency-Key": "one-click"}, json=self.booking,
        )
        self.assertEqual(first.status_code, 201)
        self.assertEqual(replay.status_code, 200)
        self.assertEqual(replay.json()["id"], first.json()["id"])
        with sqlite3.connect(self.database) as connection:
            self.assertEqual(connection.execute("SELECT COUNT(*) FROM jobs").fetchone()[0], 1)

    def test_same_key_with_different_body_returns_conflict(self):
        first = self.client.post(
            "/jobs", headers={**self.alice, "Idempotency-Key": "reused"}, json=self.booking,
        )
        changed = {**self.booking, "room_id": "A-302"}
        replay = self.client.post(
            "/jobs", headers={**self.alice, "Idempotency-Key": "reused"}, json=changed,
        )
        self.assertEqual(first.status_code, 201)
        self.assertEqual(replay.status_code, 409)
        self.assertEqual(replay.json()["code"], "IDEMPOTENCY_KEY_REUSED")

    def test_result_and_timestamps_survive_app_recreation(self):
        dispatcher1 = Dispatcher(
            self.repository, Registry([BookingTool(self.repository, InMemorySchedule())]),
        )
        app1 = create_app(dispatcher1, {"alice-token": "alice"})
        headers = {**self.alice, "Idempotency-Key": "restart"}

        async def exercise_restart():
            async with app1.router.lifespan_context(app1):
                async with httpx.AsyncClient(
                    transport=httpx.ASGITransport(app=app1), base_url="http://test",
                ) as client:
                    created = await client.post("/jobs", headers=headers, json=self.booking)
                    self.assertEqual(created.status_code, 201)
                    original = created.json()

            repository2 = SQLiteRepository(self.database)
            dispatcher2 = Dispatcher(
                repository2, Registry([BookingTool(repository2, InMemorySchedule())]),
            )
            app2 = create_app(dispatcher2, {"alice-token": "alice"})
            async with app2.router.lifespan_context(app2):
                async with httpx.AsyncClient(
                    transport=httpx.ASGITransport(app=app2), base_url="http://test",
                ) as client:
                    fetched = await client.get(f"/jobs/{original['id']}", headers=self.alice)
                    replay = await client.post("/jobs", headers=headers, json=self.booking)
                    self.assertEqual(fetched.status_code, 200)
                    self.assertEqual(replay.status_code, 200)
                    self.assertEqual(fetched.json()["state"], "confirmed")
                    self.assertEqual(replay.json()["id"], original["id"])
                    for response in (fetched.json(), replay.json()):
                        self.assertEqual(response["created_at"], original["created_at"])
                        self.assertEqual(response["updated_at"], original["updated_at"])

            with sqlite3.connect(self.database) as connection:
                self.assertEqual(connection.execute("SELECT COUNT(*) FROM jobs").fetchone()[0], 1)

        asyncio.run(exercise_restart())

    def test_storage_failure_is_recovered_without_restarting_app(self):
        class ConfirmUnavailableRepository(SQLiteRepository):
            def confirm(self, job_id, interval):
                raise DomainError(error("STORAGE_UNAVAILABLE", "$", "Хранилище временно недоступно"))

        repository = ConfirmUnavailableRepository(self.database)
        dispatcher = Dispatcher(
            repository, Registry([BookingTool(repository, InMemorySchedule())]),
        )
        app = create_app(dispatcher, {"alice-token": "alice"})
        headers = {**self.alice, "Idempotency-Key": "temporary-storage-failure"}

        async def exercise_recovery():
            async with app.router.lifespan_context(app):
                async with httpx.AsyncClient(
                    transport=httpx.ASGITransport(app=app), base_url="http://test",
                ) as client:
                    failed_request = await client.post("/jobs", headers=headers, json=self.booking)
                    self.assertEqual(failed_request.status_code, 503)
                    with sqlite3.connect(self.database) as connection:
                        job_id, = connection.execute(
                            "SELECT id FROM jobs WHERE owner_id = 'alice' AND idempotency_key = ?",
                            ("temporary-storage-failure",),
                        ).fetchone()

                    recovered = None
                    for _ in range(40):
                        recovered = await client.get(f"/jobs/{job_id}", headers=self.alice)
                        if recovered.json()["state"] == "failed":
                            break
                        await asyncio.sleep(0.05)
                    self.assertEqual(recovered.status_code, 200)
                    self.assertEqual(recovered.json()["state"], "failed")
                    self.assertEqual(recovered.json()["error"]["code"], "PROCESSING_INTERRUPTED")

                    replay = await client.post("/jobs", headers=headers, json=self.booking)
                    self.assertEqual(replay.status_code, 200)
                    self.assertEqual(replay.json()["id"], job_id)
                    self.assertEqual(replay.json()["state"], "failed")

        asyncio.run(exercise_recovery())

    def test_client_cannot_set_job_state_on_creation(self):
        response = self.client.post(
            "/jobs",
            headers={**self.alice, "Idempotency-Key": "state-tampering"},
            json={**self.booking, "state": "confirmed"},
        )
        self.assertEqual(response.status_code, 422)
        self.assertEqual(response.json()["code"], "VALIDATION_ERROR")
        with sqlite3.connect(self.database) as connection:
            self.assertEqual(connection.execute("SELECT COUNT(*) FROM jobs").fetchone()[0], 0)

    def test_confirmation_transaction_rolls_back_state_and_interval_together(self):
        request = BookingRequest("A-301", "2030-06-01T10:00:00Z", "2030-06-01T11:00:00Z")
        job, _ = self.repository.claim("alice", "rollback", request, lambda: datetime.now(timezone.utc))
        self.repository.start(job.id)
        with sqlite3.connect(self.database) as connection:
            connection.execute("""
                CREATE TRIGGER reject_job_update BEFORE UPDATE ON jobs
                BEGIN SELECT RAISE(ABORT, 'injected update failure'); END
            """)

        interval = Interval(
            datetime(2030, 6, 1, 10, tzinfo=timezone.utc),
            datetime(2030, 6, 1, 11, tzinfo=timezone.utc),
        )
        with self.assertLogs("omega_rooms.sqlite_repository", level="ERROR"):
            with self.assertRaises(DomainError) as caught:
                self.repository.confirm(job.id, interval)
        self.assertEqual(caught.exception.code, "STORAGE_UNAVAILABLE")
        with sqlite3.connect(self.database) as connection:
            row = connection.execute(
                "SELECT state, interval_start, interval_end FROM jobs WHERE id = ?", (str(job.id),),
            ).fetchone()
        self.assertEqual(row, ("checking", None, None))

    def test_unknown_operation_has_internal_error_http_envelope(self):
        class UnknownOperationDispatcher(FakeDispatcher):
            def execute(self, operation, params):
                raise DomainError(error("UNKNOWN_OPERATION", "operation", "Неизвестная операция"))

        app = create_app(UnknownOperationDispatcher(), {"test-token": "user-1"})

        async def send_request():
            transport = httpx.ASGITransport(app=app)
            async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
                return await client.post("/rooms/search", headers={
                    "Authorization": "Bearer test-token",
                }, json={
                    "start_at": "2026-12-01T10:00:00Z",
                    "end_at": "2026-12-01T11:00:00Z",
                    "participants": 10,
                    "equipment": [],
                })

        response = asyncio.run(send_request())
        self.assertEqual(response.status_code, 500)
        self.assertEqual(set(response.json()), {"code", "message", "details"})
        self.assertEqual(response.json()["code"], "UNKNOWN_OPERATION")
        self.assertEqual(response.headers["cache-control"], "no-store")


if __name__ == "__main__":
    unittest.main()
