"""Copy existing Omega Rooms Jobs from SQLite into PostgreSQL."""

import argparse
import json
import sqlite3
from uuid import UUID

import psycopg
from psycopg.types.json import Jsonb

from omega_rooms.postgres_repository import PostgresRepository


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("sqlite_path", help="Path to the existing SQLite database")
    parser.add_argument("--postgres-dsn", required=True, help="Target PostgreSQL DSN")
    args = parser.parse_args()

    # Initialize target schema through the same versioned migration as the app.
    PostgresRepository(args.postgres_dsn)
    with sqlite3.connect(args.sqlite_path) as source:
        source.row_factory = sqlite3.Row
        rows = source.execute("SELECT * FROM jobs ORDER BY id").fetchall()

    with psycopg.connect(args.postgres_dsn) as target:
        for row in rows:
            target.execute(
                """INSERT INTO jobs (id, owner, idem_key, room_id, start_at, end_at, state,
                    interval_start, interval_end, error_json) VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)
                    ON CONFLICT (id) DO UPDATE SET owner=EXCLUDED.owner, idem_key=EXCLUDED.idem_key,
                    room_id=EXCLUDED.room_id, start_at=EXCLUDED.start_at, end_at=EXCLUDED.end_at,
                    state=EXCLUDED.state, interval_start=EXCLUDED.interval_start,
                    interval_end=EXCLUDED.interval_end, error_json=EXCLUDED.error_json""",
                (UUID(row["id"]), row["owner"], row["idem_key"], row["room_id"], row["start_at"],
                 row["end_at"], row["state"], row["interval_start"], row["interval_end"],
                 Jsonb(json.loads(row["error_json"])) if row["error_json"] else None),
            )
        copied = target.execute("SELECT COUNT(*) AS count FROM jobs").fetchone()[0]
    print(f"Copied {len(rows)} jobs; PostgreSQL now contains {copied} jobs.")


if __name__ == "__main__":
    main()
