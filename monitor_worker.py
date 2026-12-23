from __future__ import annotations

import json
import logging
import math
import os
import sqlite3
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import pika

from database import initialize_database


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
    ) -> None:
        self.database_path = Path(
            database_path or os.getenv("DATABASE_PATH", "iot_monitor.db")
        )
        self.amqp_url = amqp_url or os.getenv(
            "RABBITMQ_URL", "amqp://guest:guest@localhost:5672/%2F"
        )
        self.queue_name = queue_name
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
                "SELECT alert_threshold FROM sensors WHERE id = ?", (sensor_id,)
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

        return {
            "id": reading_id,
            "sensor_id": sensor_id,
            "value": value,
            "measured_at": measured_at,
            "received_at": received_at,
            "alert_threshold": sensor["alert_threshold"],
            "is_alert": is_alert,
        }

    def run_forever(self) -> None:
        parameters = pika.URLParameters(self.amqp_url)
        with pika.BlockingConnection(parameters) as connection:
            channel = connection.channel()
            channel.queue_declare(queue=self.queue_name, durable=True)
            channel.basic_qos(prefetch_count=1)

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

            channel.basic_consume(
                queue=self.queue_name,
                on_message_callback=handle_message,
            )
            LOGGER.info("Consuming readings from RabbitMQ queue %s", self.queue_name)
            channel.start_consuming()


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    MonitorWorker().run_forever()
