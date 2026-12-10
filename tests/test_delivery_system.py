import json
import os
import time
import unittest
from datetime import datetime, timezone

import paho.mqtt.client as mqtt

from src.geo_utils import haversine_meters, point_in_circle, point_in_polygon
from src.processor import DeliveryProcessorService


def iso_offset_seconds(offset_s: float) -> str:
    ts = datetime.now(timezone.utc).timestamp() + offset_s
    return datetime.fromtimestamp(ts, tz=timezone.utc).isoformat(timespec="seconds").replace("+00:00", "Z")


class TestDeliveryGeoAndLogic(unittest.TestCase):
    def setUp(self) -> None:
        with open("data/routes.json", "r", encoding="utf-8") as f:
            self.cfg = json.load(f)
        self.warehouse_poly = self.cfg["warehouse"]["polygon"]
        self.del1 = self.cfg["delivery_points"][0]

    def test_point_in_polygon_warehouse(self) -> None:
        # Center of warehouse polygon
        inside_lat = sum(p[0] for p in self.warehouse_poly) / len(self.warehouse_poly)
        inside_lon = sum(p[1] for p in self.warehouse_poly) / len(self.warehouse_poly)
        self.assertTrue(point_in_polygon(inside_lat, inside_lon, self.warehouse_poly))

        # Far point outside warehouse
        self.assertFalse(point_in_polygon(50.4392, 30.5945, self.warehouse_poly))

    def test_point_in_circle_delivery_radius(self) -> None:
        self.assertTrue(point_in_circle(self.del1["lat"], self.del1["lon"], self.del1["lat"], self.del1["lon"], self.del1["radius_m"]))
        # ~200m away should be outside 40m radius
        self.assertFalse(
            point_in_circle(self.del1["lat"] + 0.0018, self.del1["lon"], self.del1["lat"], self.del1["lon"], self.del1["radius_m"])
        )

    def test_haversine_distance_positive(self) -> None:
        d = haversine_meters(50.4585, 30.6196, 50.4548, 30.6065)
        self.assertGreater(d, 900.0)
        self.assertLess(d, 1200.0)

    def test_delivery_confirmation_after_60s_dwell_and_report(self) -> None:
        svc = DeliveryProcessorService(
            config_path="data/routes.json",
            broker_host="localhost",
            broker_port=1883,
            dwell_confirm_s=60.0,
            report_interval_s=30.0,
        )

        # Enter DEL-01 at t = 0s
        svc._handle_telemetry(
            "VAN-TEST",
            {
                "vehicleId": "VAN-TEST",
                "driverId": "DRV-TEST",
                "timestamp": iso_offset_seconds(0),
                "lat": self.del1["lat"],
                "lon": self.del1["lon"],
                "speed": 0.0,
                "state": "dwelling",
            },
        )
        # Dwell for 30s -> not confirmed yet
        svc._handle_telemetry(
            "VAN-TEST",
            {
                "vehicleId": "VAN-TEST",
                "driverId": "DRV-TEST",
                "timestamp": iso_offset_seconds(30),
                "lat": self.del1["lat"],
                "lon": self.del1["lon"],
                "speed": 0.0,
                "state": "dwelling",
            },
        )
        self.assertEqual(len(svc.vehicles["VAN-TEST"]["confirmed_deliveries"]), 0)

        # Dwell for another 30s (total 60s) -> confirmed
        svc._handle_telemetry(
            "VAN-TEST",
            {
                "vehicleId": "VAN-TEST",
                "driverId": "DRV-TEST",
                "timestamp": iso_offset_seconds(60),
                "lat": self.del1["lat"],
                "lon": self.del1["lon"],
                "speed": 0.0,
                "state": "dwelling",
            },
        )
        self.assertEqual(len(svc.vehicles["VAN-TEST"]["confirmed_deliveries"]), 1)

        report = svc.build_shift_report()
        self.assertEqual(report["totals"]["deliveriesCount"], 1)


def run_mqtt_smoke_check(host: str = "localhost", port: int = 1883) -> None:
    """Smoke check against live Mosquitto broker: publish status + telemetry and verify delivery."""
    received: list[tuple[str, str]] = []

    def on_connect(client: mqtt.Client, userdata: object, flags: object, reason_code: object, properties: object = None) -> None:
        client.subscribe("delivery/VAN-SMOKE/#", qos=1)

    def on_message(client: mqtt.Client, userdata: object, msg: mqtt.MQTTMessage) -> None:
        received.append((msg.topic, msg.payload.decode("utf-8")))

    sub_client = mqtt.Client(callback_api_version=mqtt.CallbackAPIVersion.VERSION2, client_id="smoke-sub")
    sub_client.on_connect = on_connect
    sub_client.on_message = on_message
    sub_client.connect(host, port, keepalive=15)
    sub_client.loop_start()
    time.sleep(0.5)

    pub_client = mqtt.Client(callback_api_version=mqtt.CallbackAPIVersion.VERSION2, client_id="smoke-pub")
    pub_client.will_set(
        "delivery/VAN-SMOKE/status",
        payload=json.dumps({"vehicleId": "VAN-SMOKE", "status": "offline", "reason": "lwt_test"}),
        qos=1,
        retain=True,
    )
    pub_client.connect(host, port, keepalive=15)
    pub_client.loop_start()

    pub_client.publish(
        "delivery/VAN-SMOKE/status",
        payload=json.dumps({"vehicleId": "VAN-SMOKE", "status": "online", "timestamp": iso_offset_seconds(0)}),
        qos=1,
        retain=True,
    )
    pub_client.publish(
        "delivery/VAN-SMOKE/telemetry",
        payload=json.dumps(
            {
                "vehicleId": "VAN-SMOKE",
                "driverId": "DRV-SMOKE",
                "timestamp": iso_offset_seconds(1),
                "lat": 50.4548,
                "lon": 30.6065,
                "speed": 25.0,
                "state": "moving",
            }
        ),
        qos=0,
        retain=False,
    )
    time.sleep(0.8)

    # Simulate abrupt disconnect so broker triggers LWT offline
    pub_client.loop_stop()
    pub_client.disconnect()
    time.sleep(0.5)

    sub_client.loop_stop()
    sub_client.disconnect()

    topics_seen = [t for t, _ in received]
    print("Smoke check received topics:", topics_seen)
    assert "delivery/VAN-SMOKE/status" in topics_seen, "Missing status message"
    assert "delivery/VAN-SMOKE/telemetry" in topics_seen, "Missing telemetry message"
    print("MQTT smoke check passed!")


if __name__ == "__main__":
    if os.getenv("RUN_MQTT_SMOKE") == "1":
        run_mqtt_smoke_check()
    else:
        unittest.main()
