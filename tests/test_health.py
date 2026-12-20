from unittest import TestCase

from fastapi.testclient import TestClient

from omega_rooms.api import create_app
from omega_rooms.dispatcher import Dispatcher, Registry
from omega_rooms.repository import InMemoryRepository


class HealthTests(TestCase):
    def setUp(self):
        self.dispatcher = Dispatcher(InMemoryRepository(), Registry([]))

    def test_unconfigured_readiness_reports_unavailable(self):
        with TestClient(create_app(self.dispatcher, {})) as client:
            response = client.get("/health/ready")

        self.assertEqual(response.status_code, 503)
        self.assertEqual(response.json(), {"status": "not_ready"})

    def test_readiness_recovers_without_restarting_app_and_liveness_stays_ok(self):
        database_available = True

        def check_database():
            return database_available

        app = create_app(self.dispatcher, {}, readiness_check=check_database)
        with TestClient(app) as client:
            response = client.get("/health/ready")
            self.assertEqual(response.status_code, 200)
            self.assertEqual(response.json(), {"status": "ready"})
            self.assertEqual(response.headers["cache-control"], "no-store")

            database_available = False
            response = client.get("/health/ready")
            self.assertEqual(response.status_code, 503)
            self.assertEqual(response.json(), {"status": "not_ready"})
            response = client.get("/health/live")
            self.assertEqual(response.status_code, 200)
            self.assertEqual(response.json(), {"status": "alive"})

            database_available = True
            self.assertEqual(client.get("/health/ready").status_code, 200)
