from __future__ import annotations

import os
import sqlite3
from collections.abc import Callable
from datetime import datetime, timezone
from pathlib import Path
from typing import Generator

from fastapi import Depends, FastAPI, HTTPException, status
from pydantic import BaseModel, Field

from messaging import QueueUnavailableError, RabbitMQReadingPublisher


class SensorCreate(BaseModel):
    name: str = Field(min_length=1, max_length=100)
    sensor_type: str = Field(min_length=1, max_length=50)
    unit: str = Field(min_length=1, max_length=20)
    alert_threshold: float = Field(allow_inf_nan=False)
    location: str | None = Field(default=None, max_length=150)


class ReadingCreate(BaseModel):
    value: float = Field(allow_inf_nan=False)
    measured_at: datetime | None = None


def create_app(
    database_path: str | Path | None = None,
    reading_publisher: Callable[[dict[str, object]], None] | None = None,
) -> FastAPI:
    db_path = Path(database_path or os.getenv("DATABASE_PATH", "iot_monitor.db"))
    db_path.parent.mkdir(parents=True, exist_ok=True)
    publish_reading = (
        reading_publisher
        if reading_publisher is not None
        else RabbitMQReadingPublisher().publish
    )

    def connect() -> Generator[sqlite3.Connection, None, None]:
        connection = sqlite3.connect(db_path)
        connection.row_factory = sqlite3.Row
        connection.execute("PRAGMA foreign_keys = ON")
        try:
            yield connection
        finally:
            connection.close()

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
                received_at TEXT NOT NULL
            );
            """
        )

    app = FastAPI(title="IoT Sensor Monitoring API", version="0.1.0")

    @app.post("/sensors", status_code=status.HTTP_201_CREATED)
    def register_sensor(
        payload: SensorCreate,
        connection: sqlite3.Connection = Depends(connect),
    ) -> dict[str, object]:
        created_at = datetime.now(timezone.utc).isoformat()
        cursor = connection.execute(
            """
            INSERT INTO sensors (name, sensor_type, unit, alert_threshold, location, created_at)
            VALUES (?, ?, ?, ?, ?, ?)
            """,
            (
                payload.name.strip(),
                payload.sensor_type.strip(),
                payload.unit.strip(),
                payload.alert_threshold,
                payload.location.strip() if payload.location else None,
                created_at,
            ),
        )
        connection.commit()
        return {
            "id": cursor.lastrowid,
            **payload.model_dump(),
            "created_at": created_at,
        }

    @app.post("/sensors/{sensor_id}/readings", status_code=status.HTTP_202_ACCEPTED)
    def receive_reading(
        sensor_id: int,
        payload: ReadingCreate,
        connection: sqlite3.Connection = Depends(connect),
    ) -> dict[str, object]:
        sensor = connection.execute(
            "SELECT id FROM sensors WHERE id = ?", (sensor_id,)
        ).fetchone()
        if sensor is None:
            raise HTTPException(status_code=404, detail="Sensor not found")

        measured_at = (payload.measured_at or datetime.now(timezone.utc)).isoformat()
        received_at = datetime.now(timezone.utc).isoformat()
        message = {
            "sensor_id": sensor_id,
            "value": payload.value,
            "measured_at": measured_at,
            "received_at": received_at,
        }
        try:
            publish_reading(message)
        except QueueUnavailableError as exc:
            raise HTTPException(
                status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
                detail="Reading queue is unavailable",
            ) from exc

        return {
            "sensor_id": sensor_id,
            "value": payload.value,
            "measured_at": measured_at,
            "received_at": received_at,
            "status": "queued",
        }

    return app


app = create_app()