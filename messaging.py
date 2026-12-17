from __future__ import annotations

import json
import os

import pika


class QueueUnavailableError(RuntimeError):
    pass


class RabbitMQReadingPublisher:
    def __init__(
        self,
        amqp_url: str | None = None,
        queue_name: str = "sensor.readings",
    ) -> None:
        self.amqp_url = amqp_url or os.getenv(
            "RABBITMQ_URL", "amqp://guest:guest@localhost:5672/%2F"
        )
        self.queue_name = queue_name

    def publish(self, message: dict[str, object]) -> None:
        try:
            with pika.BlockingConnection(
                pika.URLParameters(self.amqp_url)
            ) as connection:
                channel = connection.channel()
                channel.queue_declare(queue=self.queue_name, durable=True)
                channel.confirm_delivery()
                channel.basic_publish(
                    exchange="",
                    routing_key=self.queue_name,
                    body=json.dumps(message, allow_nan=False),
                    properties=pika.BasicProperties(
                        content_type="application/json",
                        delivery_mode=2,
                    ),
                    mandatory=True,
                )
        except (pika.exceptions.AMQPError, OSError) as exc:
            raise QueueUnavailableError("Could not publish reading to RabbitMQ") from exc
