import json
from unittest.mock import MagicMock, patch

import pika
import pytest

from messaging import QueueUnavailableError, RabbitMQReadingPublisher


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
