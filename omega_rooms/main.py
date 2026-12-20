"""Runnable local API application configured by environment variables."""

import logging
import os

from .api import create_app
from .dispatcher import Dispatcher, Registry
from .postgres_repository import PostgresRepository
from .repository import Room
from .tools import BookingTool, InMemorySchedule, SearchRoomsTool


logging.basicConfig(level=logging.INFO, format="%(message)s")

database_url = os.environ["OMEGA_DATABASE_URL"]
demo_token = os.environ["OMEGA_DEMO_TOKEN"]
if not demo_token.strip():
    raise RuntimeError("OMEGA_DEMO_TOKEN must not be empty")

rooms = [Room("A-301", "А-301", 30, ("projector",))]
repository = PostgresRepository(database_url, rooms)
schedule = InMemorySchedule()
dispatcher = Dispatcher(repository, Registry([
    BookingTool(repository, schedule),
    SearchRoomsTool(repository, schedule),
]))
app = create_app(dispatcher, {demo_token: "demo-owner"}, readiness_check=repository.is_ready)
