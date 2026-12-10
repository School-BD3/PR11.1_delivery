import argparse
import json
import os
import random
import threading
import time
from datetime import datetime, timezone
from typing import Any, Dict, List

import paho.mqtt.client as mqtt

from src.geo_utils import bearing_degrees, haversine_meters, move_towards, point_in_circle


def utc_now_iso() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds").replace("+00:00", "Z")


class CourierVehicleEmulator:
    def __init__(
        self,
        cfg: Dict[str, Any],
        broker_host: str,
        broker_port: int,
        domain: str,
        delivery_points: List[Dict[str, Any]],
        stop_duration_s: float = 65.0,
    ) -> None:
        self.vehicle_id: str = cfg["vehicle_id"]
        self.driver_id: str = cfg.get("driver_id", "UNKNOWN")
        self.waypoints: List[List[float]] = cfg["waypoints"]
        self.tick_seconds: float = float(cfg.get("tick_seconds", 1.0))
        self.speed_factor: float = float(cfg.get("speed_factor", 6.0))
        self.delivery_points = delivery_points
        self.stop_duration_s = stop_duration_s

        self.broker_host = broker_host
        self.broker_port = broker_port
        self.domain = domain

        self.status_topic = f"{self.domain}/{self.vehicle_id}/status"
        self.telemetry_topic = f"{self.domain}/{self.vehicle_id}/telemetry"

        self.client = mqtt.Client(
            callback_api_version=mqtt.CallbackAPIVersion.VERSION2,
            client_id=f"emu-{self.vehicle_id}-{random.randint(1000, 9999)}",
        )
        lwt_payload = json.dumps(
            {
                "vehicleId": self.vehicle_id,
                "status": "offline",
                "reason": "lwt_unexpected_disconnect",
                "timestamp": utc_now_iso(),
            },
            ensure_ascii=False,
        )
        self.client.will_set(self.status_topic, payload=lwt_payload, qos=1, retain=True)
        self.client.on_connect = self._on_connect
        self.client.on_disconnect = self._on_disconnect

        self.lat: float = self.waypoints[0][0]
        self.lon: float = self.waypoints[0][1]
        self.wp_index: int = 1 if len(self.waypoints) > 1 else 0
        self.visited_stops: set[str] = set()
        self.dwell_remaining_s: float = 0.0
        self._stop_event = threading.Event()

    def _on_connect(self, client: mqtt.Client, userdata: Any, flags: Any, reason_code: Any, properties: Any = None) -> None:
        online_payload = json.dumps(
            {
                "vehicleId": self.vehicle_id,
                "status": "online",
                "timestamp": utc_now_iso(),
            },
            ensure_ascii=False,
        )
        client.publish(self.status_topic, payload=online_payload, qos=1, retain=True)
        print(f"[{self.vehicle_id}] Connected to MQTT broker ({self.broker_host}:{self.broker_port}), status=online")

    def _on_disconnect(self, client: mqtt.Client, userdata: Any, disconnect_flags: Any, reason_code: Any, properties: Any = None) -> None:
        print(f"[{self.vehicle_id}] Disconnected (rc={reason_code})")

    def _check_delivery_stop_trigger(self) -> None:
        if self.dwell_remaining_s > 0.0:
            return
        for dp in self.delivery_points:
            dp_id = dp["id"]
            if dp_id in self.visited_stops:
                continue
            if point_in_circle(self.lat, self.lon, dp["lat"], dp["lon"], dp["radius_m"]):
                self.visited_stops.add(dp_id)
                self.dwell_remaining_s = self.stop_duration_s
                print(f"[{self.vehicle_id}] Arrived at {dp_id} ({dp['name']}), dwelling for {self.dwell_remaining_s:.0f}s")
                break

    def _step_motion(self) -> tuple[float, float]:
        if self.dwell_remaining_s > 0.0:
            step_dwell = min(self.dwell_remaining_s, self.tick_seconds)
            self.dwell_remaining_s -= step_dwell
            return 0.0, 0.0

        if not self.waypoints:
            return 0.0, 0.0

        target_lat, target_lon = self.waypoints[self.wp_index]
        # Simulated cruise speed ~36 km/h (10 m/s), scaled by speed_factor for practical lab testing
        real_speed_mps = random.uniform(8.0, 12.5)
        step_m = real_speed_mps * self.tick_seconds * self.speed_factor

        prev_lat, prev_lon = self.lat, self.lon
        new_lat, new_lon, reached = move_towards(self.lat, self.lon, target_lat, target_lon, step_m)
        moved_m = haversine_meters(prev_lat, prev_lon, new_lat, new_lon)
        speed_kmh = round((moved_m / max(self.tick_seconds, 1e-6)) * 3.6, 1)
        heading_deg = round(bearing_degrees(prev_lat, prev_lon, target_lat, target_lon), 1) if moved_m > 0.1 else 0.0

        self.lat, self.lon = new_lat, new_lon
        self._check_delivery_stop_trigger()

        if reached:
            self.wp_index = (self.wp_index + 1) % len(self.waypoints)
            if self.wp_index == 1:
                self.visited_stops.clear()

        return speed_kmh, heading_deg

    def run(self) -> None:
        self.client.connect(self.broker_host, self.broker_port, keepalive=15)
        self.client.loop_start()
        try:
            while not self._stop_event.is_set():
                speed_kmh, heading_deg = self._step_motion()
                payload = {
                    "vehicleId": self.vehicle_id,
                    "driverId": self.driver_id,
                    "timestamp": utc_now_iso(),
                    "lat": round(self.lat, 6),
                    "lon": round(self.lon, 6),
                    "speed": speed_kmh,
                    "heading": heading_deg,
                    "state": "dwelling" if self.dwell_remaining_s > 0 else "moving",
                }
                self.client.publish(
                    self.telemetry_topic,
                    payload=json.dumps(payload, ensure_ascii=False),
                    qos=0,
                    retain=False,
                )
                self._stop_event.wait(self.tick_seconds)
        finally:
            offline_payload = json.dumps(
                {
                    "vehicleId": self.vehicle_id,
                    "status": "offline",
                    "reason": "graceful_shutdown",
                    "timestamp": utc_now_iso(),
                },
                ensure_ascii=False,
            )
            self.client.publish(self.status_topic, payload=offline_payload, qos=1, retain=True)
            time.sleep(0.2)
            self.client.loop_stop()
            self.client.disconnect()

    def stop(self) -> None:
        self._stop_event.set()


def main() -> None:
    parser = argparse.ArgumentParser(description="MQTT Courier Fleet Telemetry Emulator")
    parser.add_argument("--config", default="data/routes.json", help="Path to routes JSON file")
    parser.add_argument("--host", default=os.getenv("MQTT_HOST", "localhost"), help="MQTT broker host")
    parser.add_argument("--port", type=int, default=int(os.getenv("MQTT_PORT", "1883")), help="MQTT broker port")
    parser.add_argument("--stop-duration", type=float, default=65.0, help="Dwell time at delivery point (sec)")
    args = parser.parse_args()

    with open(args.config, "r", encoding="utf-8") as f:
        data = json.load(f)

    domain = data.get("domain", "delivery")
    delivery_points = data.get("delivery_points", [])
    vehicles_cfg = data.get("vehicles", [])

    if len(vehicles_cfg) < 3:
        raise ValueError("At least 3 vehicles must be configured in routes JSON")

    emulators = [
        CourierVehicleEmulator(
            cfg=v_cfg,
            broker_host=args.host,
            broker_port=args.port,
            domain=domain,
            delivery_points=delivery_points,
            stop_duration_s=args.stop_duration,
        )
        for v_cfg in vehicles_cfg
    ]

    threads = [threading.Thread(target=emu.run, name=f"thread-{emu.vehicle_id}", daemon=True) for emu in emulators]
    for t in threads:
        t.start()

    print(f"Started {len(emulators)} courier emulators. Press Ctrl+C to stop.")
    try:
        while True:
            time.sleep(1.0)
    except KeyboardInterrupt:
        print("\nStopping emulators...")
        for emu in emulators:
            emu.stop()
        for t in threads:
            t.join(timeout=3.0)


if __name__ == "__main__":
    main()
