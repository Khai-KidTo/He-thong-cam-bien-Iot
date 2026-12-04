import argparse
import random
import time

import httpx


SENSOR_CONFIGS = [
    {
        "name": "Room temperature simulator",
        "sensor_type": "temperature",
        "unit": "C",
        "alert_threshold": 35,
        "location": "Room 101",
        "center": 26,
        "spread": 3,
    },
    {
        "name": "Room humidity simulator",
        "sensor_type": "humidity",
        "unit": "%",
        "alert_threshold": 80,
        "location": "Room 101",
        "center": 55,
        "spread": 12,
    },
]


def main() -> None:
    parser = argparse.ArgumentParser(description="Send simulated sensor readings")
    parser.add_argument("--url", default="http://127.0.0.1:8000")
    parser.add_argument("--interval", type=float, default=2.0)
    args = parser.parse_args()
    if args.interval <= 0:
        parser.error("--interval must be greater than zero")

    with httpx.Client(base_url=args.url, timeout=10) as client:
        sensors = []
        for config in SENSOR_CONFIGS:
            response = client.post(
                "/sensors",
                json={key: value for key, value in config.items() if key not in {"center", "spread"}},
            )
            response.raise_for_status()
            sensors.append((response.json(), config))

        print(f"Started {len(sensors)} simulated sensors. Press Ctrl+C to stop.")
        while True:
            for sensor, config in sensors:
                value = round(random.gauss(config["center"], config["spread"]), 2)
                response = client.post(
                    f"/sensors/{sensor['id']}/readings", json={"value": value}
                )
                response.raise_for_status()
                print(f"{sensor['name']}: {value} {config['unit']}")
            time.sleep(args.interval)


if __name__ == "__main__":
    main()