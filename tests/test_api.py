from fastapi.testclient import TestClient

from main import create_app


def test_register_sensor_and_receive_reading(tmp_path):
    client = TestClient(create_app(tmp_path / "test.db"))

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

    assert reading_response.status_code == 201
    assert reading_response.json()["sensor_id"] == sensor["id"]
    assert reading_response.json()["value"] == 27.5

    second_reading_response = client.post(
        f"/sensors/{second_sensor['id']}/readings", json={"value": 62}
    )
    assert second_reading_response.status_code == 201
    assert second_reading_response.json()["sensor_id"] == second_sensor["id"]


def test_reject_reading_for_unknown_sensor(tmp_path):
    client = TestClient(create_app(tmp_path / "test.db"))

    response = client.post("/sensors/999/readings", json={"value": 20})

    assert response.status_code == 404


def test_reject_sensor_without_required_fields(tmp_path):
    client = TestClient(create_app(tmp_path / "test.db"))

    response = client.post("/sensors", json={"name": "Incomplete sensor"})

    assert response.status_code == 422