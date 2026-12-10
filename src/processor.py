import argparse
import json
import os
import signal
import time
from datetime import datetime, timezone
from typing import Any, Dict, List, Optional

import paho.mqtt.client as mqtt

from src.geo_utils import haversine_meters, point_in_circle, point_in_polygon


def parse_iso_utc(ts_str: str) -> float:
    """Parse ISO 8601 UTC timestamp into epoch seconds."""
    if not ts_str:
        return time.time()
    normalized = ts_str.replace("Z", "+00:00")
    dt = datetime.fromisoformat(normalized)
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return dt.timestamp()


def utc_now_iso() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds").replace("+00:00", "Z")


class DeliveryProcessorService:
    def __init__(
        self,
        config_path: str,
        broker_host: str,
        broker_port: int,
        dwell_confirm_s: float = 60.0,
        stationary_speed_kmh: float = 3.0,
        report_interval_s: float = 30.0,
    ) -> None:
        with open(config_path, "r", encoding="utf-8") as f:
            self.cfg = json.load(f)

        self.domain: str = self.cfg.get("domain", "delivery")
        self.warehouse: Dict[str, Any] = self.cfg.get("warehouse", {})
        self.delivery_points: List[Dict[str, Any]] = self.cfg.get("delivery_points", [])

        self.broker_host = broker_host
        self.broker_port = broker_port
        self.dwell_confirm_s = dwell_confirm_s
        self.stationary_speed_kmh = stationary_speed_kmh
        self.report_interval_s = report_interval_s

        self.client = mqtt.Client(
            callback_api_version=mqtt.CallbackAPIVersion.VERSION2,
            client_id="delivery-processor-service",
        )
        self.client.on_connect = self._on_connect
        self.client.on_message = self._on_message

        # Per-vehicle runtime tracking state
        self.vehicles: Dict[str, Dict[str, Any]] = {}
        self.shift_start_ts: float = time.time()
        self.last_report_ts: float = 0.0
        self._running: bool = True

    def _get_or_create_vehicle_state(self, vehicle_id: str, driver_id: str = "UNKNOWN") -> Dict[str, Any]:
        if vehicle_id not in self.vehicles:
            self.vehicles[vehicle_id] = {
                "vehicle_id": vehicle_id,
                "driver_id": driver_id,
                "status": "unknown",
                "last_lat": None,
                "last_lon": None,
                "last_ts": None,
                "distance_km": 0.0,
                "moving_time_s": 0.0,
                "active_geofence": None,  # tuple (kind, zone_id, zone_name) or None
                "dwell_zone_id": None,
                "dwell_elapsed_s": 0.0,
                "confirmed_deliveries": [],  # list of dicts with zone_id, confirmed_at, dwell_s
                "confirmed_zone_ids": set(),
            }
        elif driver_id and driver_id != "UNKNOWN":
            self.vehicles[vehicle_id]["driver_id"] = driver_id
        return self.vehicles[vehicle_id]

    def _detect_geofence(self, lat: float, lon: float) -> Optional[tuple[str, str, str]]:
        wh_poly = self.warehouse.get("polygon", [])
        if wh_poly and point_in_polygon(lat, lon, wh_poly):
            return ("warehouse", self.warehouse.get("id", "WH-01"), self.warehouse.get("name", "Warehouse"))

        for dp in self.delivery_points:
            if point_in_circle(lat, lon, dp["lat"], dp["lon"], float(dp.get("radius_m", 40.0))):
                return ("delivery_point", dp["id"], dp.get("name", dp["id"]))

        return None

    def _publish_event(self, vehicle_id: str, event_type: str, payload_extra: Dict[str, Any]) -> None:
        topic = f"{self.domain}/{vehicle_id}/events"
        payload = {
            "vehicleId": vehicle_id,
            "event": event_type,
            "timestamp": utc_now_iso(),
            **payload_extra,
        }
        self.client.publish(topic, payload=json.dumps(payload, ensure_ascii=False), qos=1, retain=False)
        print(f"[EVENT QoS=1] {topic} -> {event_type}: {payload_extra}")

    def _on_connect(self, client: mqtt.Client, userdata: Any, flags: Any, reason_code: Any, properties: Any = None) -> None:
        telemetry_sub = f"{self.domain}/+/telemetry"
        status_sub = f"{self.domain}/+/status"
        client.subscribe([(telemetry_sub, 0), (status_sub, 1)])
        print(f"[PROCESSOR] Connected to {self.broker_host}:{self.broker_port}, subscribed to '{telemetry_sub}' and '{status_sub}'")

    def _on_message(self, client: mqtt.Client, userdata: Any, msg: mqtt.MQTTMessage) -> None:
        topic = msg.topic
        try:
            data = json.loads(msg.payload.decode("utf-8"))
        except Exception as exc:
            print(f"[WARN] Invalid JSON on {topic}: {exc}")
            return

        parts = topic.split("/")
        if len(parts) < 3:
            return

        vehicle_id = data.get("vehicleId") or parts[1]
        channel = parts[2]

        if channel == "status":
            st = self._get_or_create_vehicle_state(vehicle_id)
            st["status"] = data.get("status", "unknown")
            print(f"[STATUS] {vehicle_id} -> {st['status']} ({data.get('reason', 'n/a')})")
            return

        if channel == "telemetry":
            self._handle_telemetry(vehicle_id, data)

    def _handle_telemetry(self, vehicle_id: str, data: Dict[str, Any]) -> None:
        lat = float(data["lat"])
        lon = float(data["lon"])
        speed_kmh = float(data.get("speed", 0.0))
        driver_id = str(data.get("driverId", "UNKNOWN"))
        ts = parse_iso_utc(str(data.get("timestamp", "")))

        st = self._get_or_create_vehicle_state(vehicle_id, driver_id)
        if st["status"] == "unknown":
            st["status"] = "online"

        dt_s = 0.0
        if st["last_ts"] is not None and ts > st["last_ts"]:
            dt_s = min(ts - st["last_ts"], 30.0)  # cap gap to avoid huge jumps after pause

        if st["last_lat"] is not None and st["last_lon"] is not None and dt_s > 0.0:
            seg_m = haversine_meters(st["last_lat"], st["last_lon"], lat, lon)
            st["distance_km"] += seg_m / 1000.0
            if speed_kmh > self.stationary_speed_kmh or seg_m > 1.0:
                st["moving_time_s"] += dt_s

        st["last_lat"] = lat
        st["last_lon"] = lon
        st["last_ts"] = ts

        current_zone = self._detect_geofence(lat, lon)
        prev_zone = st["active_geofence"]

        # Geofence exit check
        if prev_zone is not None and (current_zone is None or current_zone[1] != prev_zone[1]):
            z_kind, z_id, z_name = prev_zone
            self._publish_event(
                vehicle_id,
                "geofence_exit",
                {
                    "zoneType": z_kind,
                    "zoneId": z_id,
                    "zoneName": z_name,
                    "lat": lat,
                    "lon": lon,
                },
            )
            st["dwell_zone_id"] = None
            st["dwell_elapsed_s"] = 0.0

        # Geofence enter check
        if current_zone is not None and (prev_zone is None or current_zone[1] != prev_zone[1]):
            z_kind, z_id, z_name = current_zone
            self._publish_event(
                vehicle_id,
                "geofence_enter",
                {
                    "zoneType": z_kind,
                    "zoneId": z_id,
                    "zoneName": z_name,
                    "lat": lat,
                    "lon": lon,
                },
            )
            if z_kind == "delivery_point":
                st["dwell_zone_id"] = z_id
                st["dwell_elapsed_s"] = 0.0

        st["active_geofence"] = current_zone

        # Delivery confirmation: inside delivery_point geofence and stationary/dwelling >= 60s
        if current_zone is not None and current_zone[0] == "delivery_point":
            z_kind, z_id, z_name = current_zone
            if st["dwell_zone_id"] != z_id:
                st["dwell_zone_id"] = z_id
                st["dwell_elapsed_s"] = 0.0

            is_stationary = speed_kmh <= self.stationary_speed_kmh or data.get("state") == "dwelling"
            if is_stationary and dt_s > 0.0:
                st["dwell_elapsed_s"] += dt_s

            if st["dwell_elapsed_s"] >= self.dwell_confirm_s and z_id not in st["confirmed_zone_ids"]:
                st["confirmed_zone_ids"].add(z_id)
                dwell_rounded = round(st["dwell_elapsed_s"], 1)
                confirmed_at = utc_now_iso()
                st["confirmed_deliveries"].append(
                    {
                        "zoneId": z_id,
                        "zoneName": z_name,
                        "dwellSeconds": dwell_rounded,
                        "confirmedAt": confirmed_at,
                    }
                )
                self._publish_event(
                    vehicle_id,
                    "delivery_confirmed",
                    {
                        "zoneId": z_id,
                        "zoneName": z_name,
                        "dwellSeconds": dwell_rounded,
                        "totalConfirmedForVehicle": len(st["confirmed_deliveries"]),
                    },
                )

    def build_shift_report(self) -> Dict[str, Any]:
        now = time.time()
        vehicles_summary: List[Dict[str, Any]] = []
        total_deliveries = 0
        total_distance_km = 0.0
        total_moving_time_s = 0.0

        for vid in sorted(self.vehicles.keys()):
            st = self.vehicles[vid]
            deliv_count = len(st["confirmed_deliveries"])
            dist_km = round(st["distance_km"], 3)
            moving_s = round(st["moving_time_s"], 1)

            total_deliveries += deliv_count
            total_distance_km += st["distance_km"]
            total_moving_time_s += st["moving_time_s"]

            vehicles_summary.append(
                {
                    "vehicleId": vid,
                    "driverId": st["driver_id"],
                    "status": st["status"],
                    "deliveriesCount": deliv_count,
                    "distanceKm": dist_km,
                    "movingTimeSec": moving_s,
                    "confirmedDeliveries": st["confirmed_deliveries"],
                }
            )

        return {
            "reportGeneratedAt": utc_now_iso(),
            "shiftDurationSec": round(now - self.shift_start_ts, 1),
            "totals": {
                "deliveriesCount": total_deliveries,
                "totalDistanceKm": round(total_distance_km, 3),
                "totalMovingTimeSec": round(total_moving_time_s, 1),
            },
            "vehicles": vehicles_summary,
        }

    def publish_shift_report(self, final: bool = False) -> None:
        report = self.build_shift_report()
        report["isFinal"] = final
        topic = f"{self.domain}/shift/report"
        payload_str = json.dumps(report, ensure_ascii=False, indent=2)
        self.client.publish(topic, payload=payload_str, qos=1, retain=True)
        print(f"[SHIFT REPORT QoS=1, retain=True] {topic} (final={final}) -> deliveries={report['totals']['deliveriesCount']}, km={report['totals']['totalDistanceKm']}, moving_s={report['totals']['totalMovingTimeSec']}")

    def run(self) -> None:
        self.client.connect(self.broker_host, self.broker_port, keepalive=20)
        self.client.loop_start()
        self.last_report_ts = time.time()

        try:
            while self._running:
                time.sleep(1.0)
                if time.time() - self.last_report_ts >= self.report_interval_s:
                    self.publish_shift_report(final=False)
                    self.last_report_ts = time.time()
        finally:
            self.publish_shift_report(final=True)
            time.sleep(0.2)
            self.client.loop_stop()
            self.client.disconnect()

    def stop(self) -> None:
        self._running = False


def main() -> None:
    parser = argparse.ArgumentParser(description="Delivery Geofence & Shift Report MQTT Processor")
    parser.add_argument("--config", default="data/routes.json", help="Path to routes JSON config")
    parser.add_argument("--host", default=os.getenv("MQTT_HOST", "localhost"), help="MQTT broker host")
    parser.add_argument("--port", type=int, default=int(os.getenv("MQTT_PORT", "1883")), help="MQTT broker port")
    parser.add_argument("--dwell-seconds", type=float, default=60.0, help="Required dwell time at delivery point (sec)")
    parser.add_argument("--report-interval", type=float, default=30.0, help="Periodic shift report interval (sec)")
    args = parser.parse_args()

    service = DeliveryProcessorService(
        config_path=args.config,
        broker_host=args.host,
        broker_port=args.port,
        dwell_confirm_s=args.dwell_seconds,
        report_interval_s=args.report_interval,
    )

    def _handle_sig(signum: int, frame: Any) -> None:
        service.stop()

    signal.signal(signal.SIGINT, _handle_sig)
    signal.signal(signal.SIGTERM, _handle_sig)

    print("Starting DeliveryProcessorService. Press Ctrl+C to stop and publish final shift report.")
    service.run()


if __name__ == "__main__":
    main()
