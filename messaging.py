from __future__ import annotations

import json
import logging
import os
import socket
from collections.abc import Callable
from threading import Event
from typing import Protocol

import pika


LOGGER = logging.getLogger(__name__)
ALERT_EXCHANGE = "sensor.alerts"


class QueueUnavailableError(RuntimeError):
    pass


class AlertConsumer(Protocol):
    def consume(
        self,
        on_alert: Callable[[dict[str, object]], None],
        stop_event: Event,
        on_connected: Callable[[], None],
        on_error: Callable[[Exception], None],
    ) -> None: ...


class RabbitMQAlertPublisher:
    def __init__(self, amqp_url: str | None = None) -> None:
        self.amqp_url = amqp_url or os.getenv(
            "RABBITMQ_URL", "amqp://guest:guest@localhost:5672/%2F"
        )

    def publish(self, message: dict[str, object]) -> None:
        try:
            with pika.BlockingConnection(
                pika.URLParameters(self.amqp_url)
            ) as connection:
                channel = connection.channel()
                channel.exchange_declare(
                    exchange=ALERT_EXCHANGE,
                    exchange_type="fanout",
                    durable=True,
                )
                channel.confirm_delivery()
                channel.basic_publish(
                    exchange=ALERT_EXCHANGE,
                    routing_key="",
                    body=json.dumps(message, allow_nan=False),
                    properties=pika.BasicProperties(
                        content_type="application/json",
                        delivery_mode=2,
                    ),
                    mandatory=True,
                )
        except (pika.exceptions.AMQPError, OSError) as exc:
            raise QueueUnavailableError("Could not publish alert to RabbitMQ") from exc


class RabbitMQAlertConsumer:
    def __init__(
        self,
        amqp_url: str | None = None,
        queue_name: str | None = None,
    ) -> None:
        self.amqp_url = amqp_url or os.getenv(
            "RABBITMQ_URL", "amqp://guest:guest@localhost:5672/%2F"
        )
        self.queue_name = queue_name or os.getenv(
            "ALERT_QUEUE_NAME",
            f"sensor.alerts.notifications.{socket.gethostname()}",
        )

    def consume(
        self,
        on_alert: Callable[[dict[str, object]], None],
        stop_event: Event,
        on_connected: Callable[[], None],
        on_error: Callable[[Exception], None],
    ) -> None:
        while not stop_event.is_set():
            try:
                with pika.BlockingConnection(
                    pika.URLParameters(self.amqp_url)
                ) as connection:
                    channel = connection.channel()
                    channel.exchange_declare(
                        exchange=ALERT_EXCHANGE,
                        exchange_type="fanout",
                        durable=True,
                    )
                    channel.queue_declare(
                        queue=self.queue_name,
                        durable=True,
                    )
                    channel.queue_bind(
                        exchange=ALERT_EXCHANGE,
                        queue=self.queue_name,
                    )
                    channel.basic_qos(prefetch_count=10)

                    def handle_message(
                        channel: pika.adapters.blocking_connection.BlockingChannel,
                        method: pika.spec.Basic.Deliver,
                        _: pika.spec.BasicProperties,
                        body: bytes,
                    ) -> None:
                        try:
                            message = json.loads(body)
                            if not isinstance(message, dict) or message.get(
                                "type"
                            ) != "alert":
                                raise ValueError("Alert message must be an alert object")
                            on_alert(message)
                        except (
                            json.JSONDecodeError,
                            UnicodeDecodeError,
                            TypeError,
                            ValueError,
                        ) as exc:
                            LOGGER.error("Discarding invalid alert message: %s", exc)
                            channel.basic_nack(
                                delivery_tag=method.delivery_tag,
                                requeue=False,
                            )
                        else:
                            channel.basic_ack(delivery_tag=method.delivery_tag)

                    channel.basic_consume(
                        queue=self.queue_name,
                        on_message_callback=handle_message,
                    )
                    on_connected()
                    while not stop_event.is_set():
                        connection.process_data_events(time_limit=0.25)
            except (pika.exceptions.AMQPError, OSError) as exc:
                on_error(exc)
                stop_event.wait(1)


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
