import sqlite3

import pytest
from fastapi.testclient import TestClient

from main import create_app
from messaging import QueueUnavailableError
from monitor_worker import MonitorWorker


@pytest.mark.parametrize(
    ("value", "expected_alert"),
    [(35, False), (35.1, True)],
)
def test_worker_persists_reading_and_checks_threshold(
    tmp_path, value, expected_alert
):
    database_path = tmp_path / "test.db"
    client = create_app(database_path, reading_publisher=lambda _: None)
    with TestClient(client) as api:
        sensor_response = api.post(
            "/sensors",
            json={
                "name": "Room temperature",
                "sensor_type": "temperature",
                "unit": "C",
                "alert_threshold": 35,
            },
        )
    sensor_id = sensor_response.json()["id"]
    worker = MonitorWorker(database_path=database_path)

    reading = worker.process_reading(
        {
            "sensor_id": sensor_id,
            "value": value,
            "measured_at": "2026-12-04T10:00:00Z",
            "received_at": "2026-12-04T10:00:01Z",
        }
    )

    assert reading["is_alert"] is expected_alert
    with sqlite3.connect(database_path) as connection:
        stored = connection.execute(
            "SELECT value, is_alert FROM readings WHERE id = ?", (reading["id"],)
        ).fetchone()
        outbox_count = connection.execute(
            "SELECT COUNT(*) FROM alert_outbox WHERE reading_id = ?",
            (reading["id"],),
        ).fetchone()[0]
    assert stored == (value, int(expected_alert))
    assert outbox_count == int(expected_alert)


def test_worker_rejects_reading_for_unknown_sensor(tmp_path):
    worker = MonitorWorker(database_path=tmp_path / "test.db")

    with pytest.raises(ValueError, match="does not exist"):
        worker.process_reading(
            {
                "sensor_id": 404,
                "value": 20,
                "measured_at": "2026-12-04T10:00:00Z",
                "received_at": "2026-12-04T10:00:01Z",
            }
        )


def test_worker_retries_alert_outbox_when_broker_is_unavailable(tmp_path):
    database_path = tmp_path / "test.db"
    with TestClient(
        create_app(database_path, reading_publisher=lambda _: None)
    ) as api:
        sensor = api.post(
            "/sensors",
            json={
                "name": "Room temperature",
                "sensor_type": "temperature",
                "unit": "C",
                "alert_threshold": 35,
            },
        ).json()

    def unavailable_publisher(_):
        raise QueueUnavailableError("RabbitMQ unavailable")

    worker = MonitorWorker(
        database_path=database_path,
        alert_publisher=unavailable_publisher,
    )
    reading = worker.process_reading(
        {
            "sensor_id": sensor["id"],
            "value": 36,
            "measured_at": "2026-12-04T10:00:00Z",
            "received_at": "2026-12-04T10:00:01Z",
        }
    )

    worker.publish_pending_alerts()
    with sqlite3.connect(database_path) as connection:
        pending = connection.execute(
            "SELECT published_at FROM alert_outbox WHERE reading_id = ?",
            (reading["id"],),
        ).fetchone()
    assert pending == (None,)

    published = []
    worker.publish_alert = published.append
    worker.publish_pending_alerts()

    assert published[0]["type"] == "alert"
    assert published[0]["id"] == reading["id"]
    with sqlite3.connect(database_path) as connection:
        delivered = connection.execute(
            "SELECT published_at FROM alert_outbox WHERE reading_id = ?",
            (reading["id"],),
        ).fetchone()
    assert delivered[0] is not None


def test_worker_migrates_existing_readings_table(tmp_path):
    database_path = tmp_path / "existing.db"
    with sqlite3.connect(database_path) as connection:
        connection.executescript(
            """
            CREATE TABLE sensors (
                id INTEGER PRIMARY KEY,
                name TEXT NOT NULL,
                sensor_type TEXT NOT NULL,
                unit TEXT NOT NULL,
                alert_threshold REAL NOT NULL,
                location TEXT,
                created_at TEXT NOT NULL
            );
            CREATE TABLE readings (
                id INTEGER PRIMARY KEY,
                sensor_id INTEGER NOT NULL REFERENCES sensors(id),
                value REAL NOT NULL,
                measured_at TEXT NOT NULL,
                received_at TEXT NOT NULL
            );
            """
        )

    MonitorWorker(database_path=database_path)

    with sqlite3.connect(database_path) as connection:
        columns = {row[1] for row in connection.execute("PRAGMA table_info(readings)")}
    assert "is_alert" in columns
