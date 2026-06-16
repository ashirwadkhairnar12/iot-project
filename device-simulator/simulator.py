"""
IoT Device Simulator
Generates realistic sensor data and publishes to AWS IoT Core via MQTT.

Prerequisites:
    pip install AWSIoTPythonSDK boto3 paho-mqtt

Certificates:
    Download from AWS IoT Core -> Security -> Certificates
    Place in ./certs/ directory:
        - root-CA.crt
        - device.cert.pem
        - device.private.key
"""

import json
import time
import random
import math
import argparse
import logging
from datetime import datetime, timezone
from dataclasses import dataclass, asdict
from typing import Optional

try:
    from AWSIoTPythonSDK.MQTTLib import AWSIoTMQTTClient
    AWS_SDK_AVAILABLE = True
except ImportError:
    AWS_SDK_AVAILABLE = False
    print("[WARN] AWSIoTPythonSDK not installed. Running in DRY-RUN mode (printing to console).")

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    datefmt="%Y-%m-%dT%H:%M:%S"
)
log = logging.getLogger("device-simulator")


# ---------------------------------------------------------------------------
# Data Models
# ---------------------------------------------------------------------------

@dataclass
class SensorReading:
    device_id: str
    device_type: str
    timestamp: str                  # ISO-8601 UTC
    temperature_c: float            # °C
    humidity_pct: float             # %
    pressure_hpa: float             # hPa
    vibration_ms2: float            # m/s²
    power_watts: float              # W
    battery_pct: float              # %
    latitude: float
    longitude: float
    firmware_version: str = "1.4.2"
    status: str = "OK"


# ---------------------------------------------------------------------------
# Sensor simulation helpers
# ---------------------------------------------------------------------------

class SensorState:
    """Maintains per-device state so readings evolve realistically over time."""

    def __init__(self, device_id: str, device_type: str, lat: float, lon: float):
        self.device_id = device_id
        self.device_type = device_type
        self.lat = lat
        self.lon = lon

        # base values with slight per-device offset
        self._temp_base = random.uniform(20.0, 30.0)
        self._hum_base = random.uniform(40.0, 70.0)
        self._pressure_base = random.uniform(1005.0, 1020.0)
        self._power_base = random.uniform(50.0, 200.0)
        self._battery = random.uniform(70.0, 100.0)
        self._tick = 0

    def next_reading(self) -> SensorReading:
        self._tick += 1
        t = self._tick

        # Sinusoidal drift + noise
        temp = self._temp_base + 3 * math.sin(t / 60) + random.gauss(0, 0.3)
        humidity = self._hum_base + 5 * math.sin(t / 120 + 1) + random.gauss(0, 0.5)
        pressure = self._pressure_base + 2 * math.sin(t / 300) + random.gauss(0, 0.1)
        vibration = max(0.0, random.lognormvariate(-1, 0.5))
        power = max(0.0, self._power_base + 20 * math.sin(t / 45) + random.gauss(0, 5))

        # Battery drains slowly, recharges occasionally
        self._battery -= random.uniform(0.001, 0.005)
        if self._battery < 20:
            self._battery = random.uniform(90, 100)   # simulated recharge event

        status = "LOW_BATTERY" if self._battery < 25 else "OK"

        return SensorReading(
            device_id=self.device_id,
            device_type=self.device_type,
            timestamp=datetime.now(timezone.utc).isoformat(),
            temperature_c=round(temp, 2),
            humidity_pct=round(min(max(humidity, 0), 100), 2),
            pressure_hpa=round(pressure, 2),
            vibration_ms2=round(vibration, 4),
            power_watts=round(power, 2),
            battery_pct=round(min(max(self._battery, 0), 100), 2),
            latitude=round(self.lat + random.gauss(0, 0.00001), 6),
            longitude=round(self.lon + random.gauss(0, 0.00001), 6),
            status=status,
        )


# ---------------------------------------------------------------------------
# Fleet definition  (edit as needed)
# ---------------------------------------------------------------------------

DEVICE_FLEET = [
    SensorState("device-001", "temperature_humidity", 18.5204, 73.8567),
    SensorState("device-002", "power_monitor",        18.5210, 73.8580),
    SensorState("device-003", "vibration_sensor",     18.5196, 73.8555),
    SensorState("device-004", "environmental",        18.5220, 73.8600),
    SensorState("device-005", "temperature_humidity", 18.5230, 73.8610),
]


# ---------------------------------------------------------------------------
# MQTT client wrapper
# ---------------------------------------------------------------------------

class IoTPublisher:
    def __init__(
        self,
        endpoint: str,
        client_id: str,
        cert_path: str,
        key_path: str,
        root_ca_path: str,
        topic_prefix: str = "sensors",
        port: int = 8883,
    ):
        self._topic_prefix = topic_prefix

        if not AWS_SDK_AVAILABLE:
            self._client = None
            log.warning("Running in DRY-RUN mode — no messages will be sent to IoT Core.")
            return
        self._client = AWSIoTMQTTClient(client_id)
        self._client.configureEndpoint(endpoint, port)
        self._client.configureCredentials(root_ca_path, key_path, cert_path)

        # Connection tuning
        self._client.configureAutoReconnectBackoffTime(1, 32, 20)
        self._client.configureOfflinePublishQueueing(-1)   # infinite queue
        self._client.configureDrainingFrequency(2)
        self._client.configureConnectDisconnectTimeout(10)
        self._client.configureMQTTOperationTimeout(5)

        log.info("Connecting to AWS IoT Core at %s …", endpoint)
        self._client.connect()
        log.info("Connected.")

    def publish(self, reading: SensorReading):
        payload = json.dumps(asdict(reading))
        topic = f"{self._topic_prefix}/{reading.device_id}/telemetry"

        if self._client is None:
            # DRY-RUN
            log.info("[DRY-RUN] topic=%s  payload=%s", topic, payload)
            return

        self._client.publish(topic, payload, QoS=1)
        log.info("Published → %s | temp=%.1f°C bat=%.0f%% status=%s",
                 topic, reading.temperature_c, reading.battery_pct, reading.status)

    def disconnect(self):
        if self._client:
            self._client.disconnect()


# ---------------------------------------------------------------------------
# Main loop
# ---------------------------------------------------------------------------

def run(args):
    publisher = IoTPublisher(
        endpoint=args.endpoint,
        client_id=args.client_id,
        cert_path=args.cert,
        key_path=args.key,
        root_ca_path=args.root_ca,
        topic_prefix=args.topic_prefix,
    )

    log.info("Starting simulation — %d devices, interval=%ds, count=%s",
             len(DEVICE_FLEET), args.interval,
             args.count if args.count else "unlimited")

    sent = 0
    try:
        while True:
            for device in DEVICE_FLEET:
                reading = device.next_reading()
                publisher.publish(reading)
                sent += 1

            if args.count and sent >= args.count * len(DEVICE_FLEET):
                log.info("Reached requested count. Stopping.")
                break

            time.sleep(args.interval)

    except KeyboardInterrupt:
        log.info("Interrupted by user.")
    finally:
        publisher.disconnect()
        log.info("Total messages published: %d", sent)


# ---------------------------------------------------------------------------
# CLI
# ---------------------------------------------------------------------------

if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="IoT Device Simulator → AWS IoT Core")
    parser.add_argument("--endpoint",      required=True,  help="AWS IoT Core endpoint (xxx.iot.region.amazonaws.com)")
    parser.add_argument("--cert",          default="certs/device.cert.pem")
    parser.add_argument("--key",           default="certs/device.private.key")
    parser.add_argument("--root-ca",       default="certs/root-CA.crt")
    parser.add_argument("--client-id",     default="fleet-simulator")
    parser.add_argument("--topic-prefix",  default="sensors")
    parser.add_argument("--interval",      type=float, default=5.0,  help="Seconds between publish rounds")
    parser.add_argument("--count",         type=int,   default=None, help="Stop after N rounds (omit = run forever)")
    args = parser.parse_args()
    run(args)
