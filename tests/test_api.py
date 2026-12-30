import sqlite3
from threading import Thread
from time import sleep
from unittest.mock import Mock

from fastapi.testclient import TestClient

from main import create_app
from messaging import QueueUnavailableError
from monitor_worker import MonitorWorker


class FakeAlertBroker:
    def __init__(self):
        self.on_alert = None

    def consume(self, on_alert, stop_event, on_connected, on_error):
        self.on_alert = on_alert
        on_connected()
        stop_event.wait()

    def publish(self, message):
        if self.on_alert is None:
            raise QueueUnavailableError("No alert consumer is connected")
        self.on_alert(message)


def test_register_sensor_and_receive_reading(tmp_path):
    client = TestClient(
        create_app(tmp_path / "test.db", reading_publisher=lambda _: None)
    )

    sensor_response = client.post(
        "/sensors",
        json={
            "name": "Room temperature",
            "sensor_type": "temperature",
            "unit": "C",
            "alert_threshold": 35,
            "location": "Room 101",
        },
    )

    assert sensor_response.status_code == 201
    sensor = sensor_response.json()
    assert sensor["id"] == 1
    assert sensor["alert_threshold"] == 35

    second_sensor_response = client.post(
        "/sensors",
        json={
            "name": "Room humidity",
            "sensor_type": "humidity",
            "unit": "%",
            "alert_threshold": 80,
        },
    )
    assert second_sensor_response.status_code == 201
    second_sensor = second_sensor_response.json()

    reading_response = client.post(
        f"/sensors/{sensor['id']}/readings",
        json={"value": 27.5, "measured_at": "2026-12-04T10:00:00Z"},
    )

    assert reading_response.status_code == 202
    assert reading_response.json()["sensor_id"] == sensor["id"]
    assert reading_response.json()["value"] == 27.5

    second_reading_response = client.post(
        f"/sensors/{second_sensor['id']}/readings", json={"value": 62}
    )
    assert second_reading_response.status_code == 202
    assert second_reading_response.json()["sensor_id"] == second_sensor["id"]


def test_reject_reading_for_unknown_sensor(tmp_path):
    client = TestClient(
        create_app(tmp_path / "test.db", reading_publisher=lambda _: None)
    )

    response = client.post("/sensors/999/readings", json={"value": 20})

    assert response.status_code == 404


def test_reject_sensor_without_required_fields(tmp_path):
    client = TestClient(
        create_app(tmp_path / "test.db", reading_publisher=lambda _: None)
    )

    response = client.post("/sensors", json={"name": "Incomplete sensor"})

    assert response.status_code == 422


def test_receive_reading_publishes_to_queue(tmp_path):
    messages: list[dict[str, object]] = []
    database_path = tmp_path / "test.db"
    client = TestClient(create_app(database_path, messages.append))
    sensor_response = client.post(
        "/sensors",
        json={
            "name": "Room temperature",
            "sensor_type": "temperature",
            "unit": "C",
            "alert_threshold": 35,
        },
    )
    sensor_id = sensor_response.json()["id"]

    response = client.post(
        f"/sensors/{sensor_id}/readings",
        json={"value": 27.5, "measured_at": "2026-12-04T10:00:00Z"},
    )

    assert response.status_code == 202
    assert response.json()["status"] == "queued"
    assert messages == [
        {
            "sensor_id": sensor_id,
            "value": 27.5,
            "measured_at": "2026-12-04T10:00:00+00:00",
            "received_at": response.json()["received_at"],
        }
    ]
    with sqlite3.connect(database_path) as connection:
        assert connection.execute("SELECT COUNT(*) FROM readings").fetchone()[0] == 0


def test_receive_reading_reports_unavailable_queue(tmp_path):
    fail_publish = Mock(side_effect=QueueUnavailableError("RabbitMQ unavailable"))
    client = TestClient(create_app(tmp_path / "test.db", fail_publish))
    sensor_response = client.post(
        "/sensors",
        json={
            "name": "Room temperature",
            "sensor_type": "temperature",
            "unit": "C",
            "alert_threshold": 35,
        },
    )

    response = client.post(
        f"/sensors/{sensor_response.json()['id']}/readings",
        json={"value": 27.5},
    )

    assert response.status_code == 503


def test_reading_queries_support_latest_and_time_range(tmp_path):
    database_path = tmp_path / "test.db"
    client = TestClient(create_app(database_path, reading_publisher=lambda _: None))
    sensor = client.post(
        "/sensors",
        json={
            "name": "Room temperature",
            "sensor_type": "temperature",
            "unit": "C",
            "alert_threshold": 35,
        },
    ).json()
    worker = MonitorWorker(database_path=database_path)
    for value, measured_at in (
        (30, "2026-12-04T10:00:00Z"),
        (36, "2026-12-04T11:00:00Z"),
    ):
        worker.process_reading(
            {
                "sensor_id": sensor["id"],
                "value": value,
                "measured_at": measured_at,
                "received_at": measured_at,
            }
        )

    assert client.get("/sensors").json()[0]["id"] == sensor["id"]
    latest = client.get(f"/sensors/{sensor['id']}/readings/latest")
    assert latest.status_code == 200
    assert latest.json()["value"] == 36
    assert latest.json()["is_alert"] is True

    history = client.get(
        f"/sensors/{sensor['id']}/readings",
        params={
            "start_time": "2026-12-04T10:30:00Z",
            "end_time": "2026-12-04T11:30:00Z",
        },
    )
    assert history.status_code == 200
    assert [reading["value"] for reading in history.json()] == [36]

    exact_boundary = client.get(
        f"/sensors/{sensor['id']}/readings",
        params={
            "start_time": "2026-12-04T11:00:00Z",
            "end_time": "2026-12-04T11:00:00Z",
        },
    )
    assert [reading["value"] for reading in exact_boundary.json()] == [36]

    first_page = client.get(
        f"/sensors/{sensor['id']}/readings",
        params={"limit": 1, "offset": 0},
    )
    second_page = client.get(
        f"/sensors/{sensor['id']}/readings",
        params={"limit": 1, "offset": 1},
    )
    assert [reading["value"] for reading in first_page.json()] == [36]
    assert [reading["value"] for reading in second_page.json()] == [30]

    reversed_range = client.get(
        f"/sensors/{sensor['id']}/readings",
        params={
            "start_time": "2026-12-04T12:00:00Z",
            "end_time": "2026-12-04T10:00:00Z",
        },
    )
    assert reversed_range.status_code == 400


def test_alert_websocket_sends_new_threshold_breach(tmp_path):
    database_path = tmp_path / "test.db"
    alert_broker = FakeAlertBroker()
    client = TestClient(
        create_app(
            database_path,
            reading_publisher=lambda _: None,
            alert_consumer=alert_broker,
        )
    )
    sensor = client.post(
        "/sensors",
        json={
            "name": "Room temperature",
            "sensor_type": "temperature",
            "unit": "C",
            "alert_threshold": 35,
        },
    ).json()
    worker = MonitorWorker(
        database_path=database_path,
        alert_publisher=alert_broker.publish,
    )

    with client.websocket_connect("/ws/alerts") as websocket:
        def persist_alert():
            sleep(0.1)
            worker.process_reading(
                {
                    "sensor_id": sensor["id"],
                    "value": 36,
                    "measured_at": "2026-12-04T10:00:00Z",
                    "received_at": "2026-12-04T10:00:01Z",
                }
            )
            worker.publish_pending_alerts()

        Thread(target=persist_alert, daemon=True).start()
        alert = websocket.receive_json()

    assert alert["type"] == "alert"
    assert alert["id"] == 1
    assert alert["sensor_id"] == sensor["id"]
    assert alert["value"] == 36
    assert alert["alert_threshold"] == 35
