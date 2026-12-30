from __future__ import annotations

import asyncio
import logging
import os
import sqlite3
import threading
from collections.abc import Callable
from contextlib import asynccontextmanager
from datetime import datetime, timezone
from pathlib import Path
from typing import Generator, Protocol

from fastapi import (
    Depends,
    FastAPI,
    HTTPException,
    Query,
    WebSocket,
    WebSocketDisconnect,
    status,
)
from pydantic import BaseModel, Field

from database import initialize_database
from messaging import (
    QueueUnavailableError,
    RabbitMQAlertConsumer,
    RabbitMQReadingPublisher,
)

LOGGER = logging.getLogger(__name__)


class SensorCreate(BaseModel):
    name: str = Field(min_length=1, max_length=100)
    sensor_type: str = Field(min_length=1, max_length=50)
    unit: str = Field(min_length=1, max_length=20)
    alert_threshold: float = Field(allow_inf_nan=False)
    location: str | None = Field(default=None, max_length=150)


class ReadingCreate(BaseModel):
    value: float = Field(allow_inf_nan=False)
    measured_at: datetime | None = None


class AlertConsumer(Protocol):
    def consume(
        self,
        on_alert: Callable[[dict[str, object]], None],
        stop_event: threading.Event,
        on_connected: Callable[[], None],
        on_error: Callable[[Exception], None],
    ) -> None: ...


class AlertHub:
    def __init__(self, consumer: RabbitMQAlertConsumer) -> None:
        self.consumer = consumer
        self.subscribers: set[asyncio.Queue[dict[str, object]]] = set()
        self.loop: asyncio.AbstractEventLoop | None = None
        self.thread: threading.Thread | None = None
        self.stop_event = threading.Event()
        self.ready_event = threading.Event()
        self.startup_error: Exception | None = None

    async def subscribe(self) -> asyncio.Queue[dict[str, object]]:
        subscriber: asyncio.Queue[dict[str, object]] = asyncio.Queue()
        self.subscribers.add(subscriber)
        if self.thread is None:
            self.loop = asyncio.get_running_loop()
            self.thread = threading.Thread(
                target=self._consume_alerts,
                name="rabbitmq-alert-consumer",
                daemon=True,
            )
            self.thread.start()

        connected = await asyncio.to_thread(self.ready_event.wait, 5)
        if not connected or self.startup_error is not None:
            self.subscribers.discard(subscriber)
            raise QueueUnavailableError(
                "Alert notification service is unavailable"
            ) from self.startup_error
        return subscriber

    def unsubscribe(self, subscriber: asyncio.Queue[dict[str, object]]) -> None:
        self.subscribers.discard(subscriber)

    async def stop(self) -> None:
        self.stop_event.set()
        if self.thread is not None:
            await asyncio.to_thread(self.thread.join, 2)
            if self.thread.is_alive():
                LOGGER.error("RabbitMQ alert consumer did not stop cleanly")

    def _consume_alerts(self) -> None:
        try:
            self.consumer.consume(
                on_alert=self._schedule_broadcast,
                stop_event=self.stop_event,
                on_connected=self._mark_connected,
                on_error=self._mark_error,
            )
        finally:
            if not self.ready_event.is_set():
                self.startup_error = RuntimeError(
                    "Alert consumer stopped before connecting to RabbitMQ"
                )
                self.ready_event.set()

    def _mark_connected(self) -> None:
        self.startup_error = None
        self.ready_event.set()

    def _mark_error(self, error: Exception) -> None:
        LOGGER.error("RabbitMQ alert consumer connection failed: %s", error)
        self.startup_error = error
        self.ready_event.set()

    def _schedule_broadcast(self, alert: dict[str, object]) -> None:
        if self.loop is not None:
            self.loop.call_soon_threadsafe(self._broadcast, alert)

    def _broadcast(self, alert: dict[str, object]) -> None:
        for subscriber in tuple(self.subscribers):
            subscriber.put_nowait(alert)


def _utc_iso(value: datetime) -> str:
    if value.tzinfo is None:
        value = value.replace(tzinfo=timezone.utc)
    return value.astimezone(timezone.utc).isoformat()


def create_app(
    database_path: str | Path | None = None,
    reading_publisher: Callable[[dict[str, object]], None] | None = None,
    alert_consumer: AlertConsumer | None = None,
) -> FastAPI:
    db_path = Path(database_path or os.getenv("DATABASE_PATH", "iot_monitor.db"))
    initialize_database(db_path)
    publish_reading = (
        reading_publisher
        if reading_publisher is not None
        else RabbitMQReadingPublisher().publish
    )
    alert_hub = AlertHub(alert_consumer or RabbitMQAlertConsumer())

    @asynccontextmanager
    async def lifespan(_: FastAPI):
        try:
            yield
        finally:
            await alert_hub.stop()

    def connect() -> Generator[sqlite3.Connection, None, None]:
        connection = sqlite3.connect(db_path)
        connection.row_factory = sqlite3.Row
        connection.execute("PRAGMA foreign_keys = ON")
        try:
            yield connection
        finally:
            connection.close()

    app = FastAPI(
        title="IoT Sensor Monitoring API",
        version="0.1.0",
        lifespan=lifespan,
    )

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

        measured_at = _utc_iso(payload.measured_at or datetime.now(timezone.utc))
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

    @app.get("/sensors")
    def list_sensors(
        connection: sqlite3.Connection = Depends(connect),
    ) -> list[dict[str, object]]:
        rows = connection.execute(
            "SELECT * FROM sensors ORDER BY id"
        ).fetchall()
        return [dict(row) for row in rows]

    @app.get("/sensors/{sensor_id}/readings/latest")
    def latest_reading(
        sensor_id: int,
        connection: sqlite3.Connection = Depends(connect),
    ) -> dict[str, object]:
        sensor = connection.execute(
            "SELECT id FROM sensors WHERE id = ?", (sensor_id,)
        ).fetchone()
        if sensor is None:
            raise HTTPException(status_code=404, detail="Sensor not found")

        reading = connection.execute(
            """
            SELECT r.id, r.sensor_id, r.value, r.measured_at, r.received_at,
                   r.is_alert, s.alert_threshold, s.unit
            FROM readings AS r
            JOIN sensors AS s ON s.id = r.sensor_id
            WHERE r.sensor_id = ?
            ORDER BY r.measured_at DESC, r.id DESC
            LIMIT 1
            """,
            (sensor_id,),
        ).fetchone()
        if reading is None:
            raise HTTPException(status_code=404, detail="No readings found")
        result = dict(reading)
        result["is_alert"] = bool(result["is_alert"])
        return result

    @app.get("/sensors/{sensor_id}/readings")
    def list_readings(
        sensor_id: int,
        start_time: datetime | None = None,
        end_time: datetime | None = None,
        limit: int = Query(default=100, ge=1, le=1000),
        offset: int = Query(default=0, ge=0),
        connection: sqlite3.Connection = Depends(connect),
    ) -> list[dict[str, object]]:
        sensor = connection.execute(
            "SELECT id FROM sensors WHERE id = ?", (sensor_id,)
        ).fetchone()
        if sensor is None:
            raise HTTPException(status_code=404, detail="Sensor not found")
        if (
            start_time is not None
            and end_time is not None
            and _utc_iso(start_time) > _utc_iso(end_time)
        ):
            raise HTTPException(
                status_code=400, detail="start_time must not be after end_time"
            )

        conditions = ["r.sensor_id = ?"]
        parameters: list[object] = [sensor_id]
        if start_time is not None:
            conditions.append("r.measured_at >= ?")
            parameters.append(_utc_iso(start_time))
        if end_time is not None:
            conditions.append("r.measured_at <= ?")
            parameters.append(_utc_iso(end_time))
        parameters.extend((limit, offset))

        rows = connection.execute(
            f"""
            SELECT r.id, r.sensor_id, r.value, r.measured_at, r.received_at,
                   r.is_alert, s.alert_threshold, s.unit
            FROM readings AS r
            JOIN sensors AS s ON s.id = r.sensor_id
            WHERE {" AND ".join(conditions)}
            ORDER BY r.measured_at DESC, r.id DESC
            LIMIT ? OFFSET ?
            """,
            parameters,
        ).fetchall()
        results = [dict(row) for row in rows]
        for result in results:
            result["is_alert"] = bool(result["is_alert"])
        return results

    @app.websocket("/ws/alerts")
    async def alert_stream(websocket: WebSocket) -> None:
        await websocket.accept()
        try:
            subscriber = await alert_hub.subscribe()
        except QueueUnavailableError:
            await websocket.close(
                code=1013,
                reason="Alert notification service is unavailable",
            )
            return

        async def wait_for_disconnect() -> None:
            while True:
                message = await websocket.receive()
                if message["type"] == "websocket.disconnect":
                    return

        disconnect_task = asyncio.create_task(wait_for_disconnect())
        try:
            while not disconnect_task.done():
                alert_task = asyncio.create_task(subscriber.get())
                done, _ = await asyncio.wait(
                    (alert_task, disconnect_task),
                    return_when=asyncio.FIRST_COMPLETED,
                )
                if disconnect_task in done:
                    alert_task.cancel()
                    await asyncio.gather(alert_task, return_exceptions=True)
                    return
                await websocket.send_json(alert_task.result())
        except WebSocketDisconnect:
            return
        finally:
            disconnect_task.cancel()
            await asyncio.gather(disconnect_task, return_exceptions=True)
            alert_hub.unsubscribe(subscriber)

    return app


app = create_app()