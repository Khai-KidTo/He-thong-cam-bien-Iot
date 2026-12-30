import sqlite3
from pathlib import Path


def initialize_database(database_path: str | Path) -> None:
    db_path = Path(database_path)
    db_path.parent.mkdir(parents=True, exist_ok=True)

    with sqlite3.connect(db_path) as connection:
        connection.execute("PRAGMA foreign_keys = ON")
        connection.executescript(
            """
            CREATE TABLE IF NOT EXISTS sensors (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                name TEXT NOT NULL,
                sensor_type TEXT NOT NULL,
                unit TEXT NOT NULL,
                alert_threshold REAL NOT NULL,
                location TEXT,
                created_at TEXT NOT NULL
            );
            CREATE TABLE IF NOT EXISTS readings (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                sensor_id INTEGER NOT NULL REFERENCES sensors(id),
                value REAL NOT NULL,
                measured_at TEXT NOT NULL,
                received_at TEXT NOT NULL,
                is_alert INTEGER NOT NULL DEFAULT 0
            );
            CREATE TABLE IF NOT EXISTS alert_outbox (
                reading_id INTEGER PRIMARY KEY REFERENCES readings(id),
                message TEXT NOT NULL,
                created_at TEXT NOT NULL,
                published_at TEXT
            );
            """
        )
        columns = {row[1] for row in connection.execute("PRAGMA table_info(readings)")}
        if "is_alert" not in columns:
            connection.execute(
                "ALTER TABLE readings ADD COLUMN is_alert INTEGER NOT NULL DEFAULT 0"
            )
        connection.executescript(
            """
            CREATE INDEX IF NOT EXISTS idx_readings_sensor_measured_at
                ON readings(sensor_id, measured_at DESC, id DESC);
            CREATE INDEX IF NOT EXISTS idx_readings_alert_id
                ON readings(is_alert, id);
            CREATE INDEX IF NOT EXISTS idx_alert_outbox_pending
                ON alert_outbox(published_at, reading_id);
            """
        )
