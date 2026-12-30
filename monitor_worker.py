from __future__ import annotations

import json
import logging
import math
import os
import sqlite3
from collections.abc import Callable
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import pika

from database import initialize_database
from messaging import QueueUnavailableError, RabbitMQAlertPublisher


LOGGER = logging.getLogger(__name__)


def _utc_iso(value: str) -> str:
    parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    return parsed.astimezone(timezone.utc).isoformat()


class MonitorWorker:
    def __init__(
        self,
        database_path: str | Path | None = None,
        amqp_url: str | None = None,
        queue_name: str = "sensor.readings",
        alert_publisher: Callable[[dict[str, object]], None] | None = None,
    ) -> None:
        self.database_path = Path(
            database_path or os.getenv("DATABASE_PATH", "iot_monitor.db")
        )
        self.amqp_url = amqp_url or os.getenv(
            "RABBITMQ_URL", "amqp://guest:guest@localhost:5672/%2F"
        )
        self.queue_name = queue_name
        self.publish_alert = (
            alert_publisher
            if alert_publisher is not None
            else RabbitMQAlertPublisher(self.amqp_url).publish
        )
        initialize_database(self.database_path)

    def process_reading(self, message: dict[str, Any]) -> dict[str, object]:
        try:
            sensor_id = int(message["sensor_id"])
            value = float(message["value"])
            measured_at = _utc_iso(str(message["measured_at"]))
            received_at = _utc_iso(str(message["received_at"]))
        except (KeyError, TypeError, ValueError, OverflowError) as exc:
            raise ValueError("Reading message has invalid or missing fields") from exc

        if not math.isfinite(value):
            raise ValueError("Reading value must be finite")

        with sqlite3.connect(self.database_path) as connection:
            connection.execute("PRAGMA foreign_keys = ON")
            connection.row_factory = sqlite3.Row
            sensor = connection.execute(
                """
                SELECT name, unit, alert_threshold
                FROM sensors
                WHERE id = ?
                """,
                (sensor_id,),
            ).fetchone()
            if sensor is None:
                raise ValueError(f"Sensor {sensor_id} does not exist")

            is_alert = value > sensor["alert_threshold"]
            cursor = connection.execute(
                """
                INSERT INTO readings
                    (sensor_id, value, measured_at, received_at, is_alert)
                VALUES (?, ?, ?, ?, ?)
                """,
                (sensor_id, value, measured_at, received_at, int(is_alert)),
            )
            reading_id = cursor.lastrowid
            alert_threshold = sensor["alert_threshold"]
            if is_alert:
                alert_message = {
                    "type": "alert",
                    "id": reading_id,
                    "sensor_id": sensor_id,
                    "sensor_name": sensor["name"],
                    "unit": sensor["unit"],
                    "value": value,
                    "alert_threshold": alert_threshold,
                    "measured_at": measured_at,
                    "is_alert": True,
                }
                connection.execute(
                    """
                    INSERT INTO alert_outbox (reading_id, message, created_at)
                    VALUES (?, ?, ?)
                    """,
                    (
                        reading_id,
                        json.dumps(alert_message, allow_nan=False),
                        datetime.now(timezone.utc).isoformat(),
                    ),
                )

        return {
            "id": reading_id,
            "sensor_id": sensor_id,
            "value": value,
            "measured_at": measured_at,
            "received_at": received_at,
            "alert_threshold": alert_threshold,
            "is_alert": is_alert,
        }

    def publish_pending_alerts(self) -> None:
        with sqlite3.connect(self.database_path) as connection:
            pending_alerts = connection.execute(
                """
                SELECT reading_id, message
                FROM alert_outbox
                WHERE published_at IS NULL
                ORDER BY reading_id
                LIMIT 100
                """
            ).fetchall()

        for reading_id, serialized_message in pending_alerts:
            message = json.loads(serialized_message)
            if not isinstance(message, dict):
                raise ValueError("Stored alert message must be a JSON object")
            try:
                self.publish_alert(message)
            except QueueUnavailableError as exc:
                LOGGER.warning(
                    "Alert %s remains in the outbox because RabbitMQ is unavailable: %s",
                    reading_id,
                    exc,
                )
                return

            with sqlite3.connect(self.database_path) as connection:
                connection.execute(
                    """
                    UPDATE alert_outbox
                    SET published_at = ?
                    WHERE reading_id = ? AND published_at IS NULL
                    """,
                    (datetime.now(timezone.utc).isoformat(), reading_id),
                )

    def run_forever(self) -> None:
        parameters = pika.URLParameters(self.amqp_url)
        with pika.BlockingConnection(parameters) as connection:
            channel = connection.channel()
            channel.queue_declare(queue=self.queue_name, durable=True)
            channel.basic_qos(prefetch_count=1)

            def flush_alert_outbox() -> None:
                try:
                    self.publish_pending_alerts()
                except sqlite3.Error:
                    LOGGER.exception("Could not publish pending alert outbox records")
                if connection.is_open:
                    connection.call_later(1.0, flush_alert_outbox)

            def handle_message(
                channel: Any, method: Any, _: Any, body: bytes
            ) -> None:
                try:
                    message = json.loads(body)
                    if not isinstance(message, dict):
                        raise ValueError("Reading message must be a JSON object")
                    self.process_reading(message)
                except (json.JSONDecodeError, UnicodeDecodeError, ValueError) as exc:
                    LOGGER.error("Discarding invalid reading message: %s", exc)
                    channel.basic_nack(delivery_tag=method.delivery_tag, requeue=False)
                except sqlite3.Error:
                    LOGGER.exception("Could not save reading; requeueing message")
                    channel.basic_nack(delivery_tag=method.delivery_tag, requeue=True)
                else:
                    channel.basic_ack(delivery_tag=method.delivery_tag)
                    try:
                        self.publish_pending_alerts()
                    except sqlite3.Error:
                        LOGGER.exception(
                            "Could not publish pending alert outbox records"
                        )

            channel.basic_consume(
                queue=self.queue_name,
                on_message_callback=handle_message,
            )
            flush_alert_outbox()
            LOGGER.info("Consuming readings from RabbitMQ queue %s", self.queue_name)
            channel.start_consuming()


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    MonitorWorker().run_forever()
