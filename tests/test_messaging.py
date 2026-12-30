import json
from threading import Event
from unittest.mock import MagicMock, patch

import pika
import pytest

from messaging import (
    ALERT_EXCHANGE,
    QueueUnavailableError,
    RabbitMQAlertConsumer,
    RabbitMQAlertPublisher,
    RabbitMQReadingPublisher,
)


def test_publisher_declares_durable_queue_and_publishes_persistent_message():
    connection = MagicMock()
    connection.__enter__.return_value = connection
    channel = connection.channel.return_value
    message = {"sensor_id": 3, "value": 27.5}

    with patch("messaging.pika.BlockingConnection", return_value=connection):
        RabbitMQReadingPublisher("amqp://guest:guest@localhost/").publish(message)

    channel.queue_declare.assert_called_once_with(
        queue="sensor.readings", durable=True
    )
    channel.confirm_delivery.assert_called_once_with()
    publish_args = channel.basic_publish.call_args.kwargs
    assert publish_args["body"] == json.dumps(message, allow_nan=False)
    assert publish_args["properties"].delivery_mode == 2
    assert publish_args["mandatory"] is True


def test_publisher_reports_broker_connection_failure():
    with patch(
        "messaging.pika.BlockingConnection",
        side_effect=pika.exceptions.AMQPConnectionError,
    ):
        with pytest.raises(QueueUnavailableError):
            RabbitMQReadingPublisher("amqp://guest:guest@localhost/").publish(
                {"sensor_id": 3, "value": 27.5}
            )


def test_alert_publisher_uses_durable_fanout_exchange():
    connection = MagicMock()
    connection.__enter__.return_value = connection
    channel = connection.channel.return_value
    message = {"type": "alert", "id": 5, "sensor_id": 3, "value": 36}

    with patch("messaging.pika.BlockingConnection", return_value=connection):
        RabbitMQAlertPublisher(
            "amqp://guest:guest@localhost/"
        ).publish(message)

    channel.exchange_declare.assert_called_once_with(
        exchange=ALERT_EXCHANGE,
        exchange_type="fanout",
        durable=True,
    )
    channel.confirm_delivery.assert_called_once_with()
    publish_args = channel.basic_publish.call_args.kwargs
    assert publish_args["exchange"] == ALERT_EXCHANGE
    assert publish_args["routing_key"] == ""
    assert publish_args["body"] == json.dumps(message, allow_nan=False)
    assert publish_args["properties"].delivery_mode == 2
    assert publish_args["mandatory"] is True


def test_alert_consumer_uses_a_durable_instance_queue():
    connection = MagicMock()
    connection.__enter__.return_value = connection
    channel = connection.channel.return_value
    stop_event = Event()

    with patch("messaging.pika.BlockingConnection", return_value=connection):
        RabbitMQAlertConsumer(
            "amqp://guest:guest@localhost/",
            queue_name="sensor.alerts.notifications.test",
        ).consume(
            on_alert=lambda _: None,
            stop_event=stop_event,
            on_connected=stop_event.set,
            on_error=lambda error: pytest.fail(str(error)),
        )

    channel.exchange_declare.assert_called_once_with(
        exchange=ALERT_EXCHANGE,
        exchange_type="fanout",
        durable=True,
    )
    channel.queue_declare.assert_called_once_with(
        queue="sensor.alerts.notifications.test",
        durable=True,
    )
    channel.queue_bind.assert_called_once_with(
        exchange=ALERT_EXCHANGE,
        queue="sensor.alerts.notifications.test",
    )
