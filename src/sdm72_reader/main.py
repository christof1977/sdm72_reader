#!/usr/bin/env python3
"""SDM72-Stromzähler: Modbus-Leser, MQTT-Publisher mit Reconnect und REST-API."""

from __future__ import annotations

import argparse
import functools
import logging
import os
import queue
import socket
import sys
import threading
import time
from dataclasses import dataclass, field
from datetime import datetime

sys.path.insert(0, "./sdm_modbus/src")
sys.path.insert(0, "./sdm_modbus")

import paho.mqtt.client as mqtt          # noqa: E402
import sdm_modbus                        # noqa: E402
from flask import Flask, jsonify, request  # noqa: E402
from waitress import serve

LOG_FORMAT = "%(asctime)s %(levelname)-8s %(name)s: %(message)s"
LOGGER = logging.getLogger("Stromzaehler")

PHASES = {1: "l1", 2: "l2", 3: "l3"}
MEASUREMENTS = (
    "voltage", "current", "power_factor", "phase_angle",
    "power_active", "power_apparent", "power_reactive",
)
ENERGY_REGISTER = "import_energy_active"
EXPORT_ENERGY_REGISTER = "export_energy_active"

# Weitere relevante Summen-/Systemwerte (werden nur gelesen, wenn vorhanden)
SYSTEM_REGISTERS = (
    "total_power_active",
    "total_power_apparent",
    "total_power_reactive",
    "total_power_factor",
    "frequency",
    "import_energy_reactive",
    "export_energy_reactive",
)


def iso_now() -> str:
    return datetime.now().astimezone().isoformat(timespec="seconds")

def _parse_floors() -> dict:
    raw = os.getenv("SDM_FLOORS", "Eg:1,Allg:2,Og:3")
    return {
        name: int(unit)
        for name, unit in (p.split(":") for p in raw.split(",") if p)
    }


# --------------------------------------------------------------------------- #
# Konfiguration
# --------------------------------------------------------------------------- #
@dataclass
class Config:
    # Modbus
    device: str = os.getenv("SDM_DEVICE", "/dev/ttyAMA0")
    baud: int = int(os.getenv("SDM_BAUD", "19200"))
    parity: str = os.getenv("SDM_PARITY", "N")
    stopbits: int = int(os.getenv("SDM_STOPBITS", "1"))
    timeout: float = float(os.getenv("SDM_TIMEOUT", "0.25"))
    floors: dict = field(default_factory=_parse_floors)
    primary: str | None = os.getenv("SDM_PRIMARY")

    # MQTT
    mqtt_host: str = os.getenv("MQTT_HOST", "mqtt-broker")
    mqtt_port: int = int(os.getenv("MQTT_PORT", "1883"))
    mqtt_user: str = os.getenv("MQTT_USER", "user")
    mqtt_password: str = os.getenv("MQTT_PASSWORD", "password")
    mqtt_client_id: str = os.getenv("MQTT_CLIENT_ID", "Stromzaehler")
    mqtt_base_topic: str = os.getenv("MQTT_BASE_TOPIC", "")
    mqtt_reconnect_min: float = float(os.getenv("MQTT_RECONNECT_MIN", "2"))
    mqtt_reconnect_max: float = float(os.getenv("MQTT_RECONNECT_MAX", "60"))

    # Sampling
    sample_interval: float = float(os.getenv("SAMPLE_INTERVAL", "2"))

    # REST
    api_host: str = os.getenv("API_HOST", "0.0.0.0")
    api_port: int = int(os.getenv("API_PORT", "8080"))


# --------------------------------------------------------------------------- #
# Modbus-Zugriff
# --------------------------------------------------------------------------- #
class MeterReader:
    """Threadsicherer Zugriff auf die SDM72-Zähler."""

    def __init__(self, config: Config):
        self._log = logging.getLogger("Stromzaehler.Meter")
        self._lock = threading.Lock()
        self.floors = dict(config.floors)
        if not self.floors:
            raise ValueError("Es ist kein Zähler konfiguriert")

        primary = config.primary or ("Eg" if "Eg" in self.floors else next(iter(self.floors)))
        master = sdm_modbus.SDM72(
            device=config.device,
            stopbits=config.stopbits,
            parity=config.parity,
            baud=config.baud,
            timeout=config.timeout,
            unit=self.floors[primary],
        )
        self._meters = {primary: master}
        for floor, unit in self.floors.items():
            if floor != primary:
                self._meters[floor] = sdm_modbus.SDM72(parent=master, unit=unit)
        self._log.info("Zähler initialisiert: %s (%s)", self.floors, config.device)

    # -- interne Helfer ----------------------------------------------------- #
    def _read(self, floor: str, register: str) -> tuple[float, str, str]:
        if floor not in self._meters:
            raise KeyError(f"Unbekannter Zähler: {floor}")
        with self._lock:
            value = self._meters[floor].read(register)
            meta = self._meters[floor].registers[register]
        if value is None:
            raise IOError(f"Kein Wert für {floor}/{register} gelesen")
        name, unit = meta[5], meta[6]
        return round(float(value), 3), name, unit

    def _has_register(self, floor: str, register: str) -> bool:
        if floor not in self._meters:
            raise KeyError(f"Unbekannter Zähler: {floor}")
        return register in self._meters[floor].registers

    def _read_optional(self, floor: str, register: str):
        """Liest ein Register nur, wenn es im Zählermodell vorhanden ist."""
        if not self._has_register(floor, register):
            return None
        try:
            value, name, unit = self._read(floor, register)
        except IOError:
            return None
        return {"register": register, "name": name, "value": value, "unit": unit}

    def _energy_payload(self, floor: str, register: str) -> dict:
        value, name, unit = self._read(floor, register)
        return {
            "floor": floor, "register": register, "name": name,
            "kwh": value, "wh": round(value * 1000.0, 3), "unit": "Wh",
        }

    # -- öffentliche Abfragen ----------------------------------------------- #
    def phase_value(self, floor: str, phase: int, measurement: str) -> dict:
        if phase not in PHASES:
            raise ValueError("Phase muss 1, 2 oder 3 sein")
        if measurement not in MEASUREMENTS:
            raise ValueError(f"Messgröße muss eine von {list(MEASUREMENTS)} sein")
        register = f"{PHASES[phase]}_{measurement}"
        value, name, unit = self._read(floor, register)
        return {
            "floor": floor, "phase": phase, "measurement": measurement,
            "register": register, "name": name, "value": value, "unit": unit,
        }

    def energy(self, floor: str) -> dict:
        return self._energy_payload(floor, ENERGY_REGISTER)

    def energies(self) -> dict:
        per_floor = {floor: self.energy(floor) for floor in self.floors}
        total_kwh = round(sum(e["kwh"] for e in per_floor.values()), 3)
        return {
            "timestamp": iso_now(),
            "total": {"kwh": total_kwh, "wh": round(total_kwh * 1000.0, 3), "unit": "Wh"},
            "floors": per_floor,
        }

    def energy_total(self) -> dict:
        data = self.energies()
        return {"timestamp": data["timestamp"], "total": data["total"]}

    # -- Export-Energie ----------------------------------------------------- #
    def export_energy(self, floor: str) -> dict:
        return self._energy_payload(floor, EXPORT_ENERGY_REGISTER)

    def export_energies(self) -> dict:
        per_floor = {floor: self.export_energy(floor) for floor in self.floors}
        total_kwh = round(sum(e["kwh"] for e in per_floor.values()), 3)
        return {
            "timestamp": iso_now(),
            "total": {"kwh": total_kwh, "wh": round(total_kwh * 1000.0, 3), "unit": "Wh"},
            "floors": per_floor,
        }

    def export_energy_total(self) -> dict:
        data = self.export_energies()
        return {"timestamp": data["timestamp"], "total": data["total"]}

    # -- Netto-Energie (Import - Export) ------------------------------------ #
    def net_energy(self, floor: str) -> dict:
        imp = self.energy(floor)["kwh"]
        exp = self.export_energy(floor)["kwh"]
        net = round(imp - exp, 3)
        return {
            "floor": floor,
            "import_kwh": imp,
            "export_kwh": exp,
            "net_kwh": net,
            "net_wh": round(net * 1000.0, 3),
            "unit": "Wh",
        }

    def net_energies(self) -> dict:
        per_floor = {floor: self.net_energy(floor) for floor in self.floors}
        total_import = round(sum(e["import_kwh"] for e in per_floor.values()), 3)
        total_export = round(sum(e["export_kwh"] for e in per_floor.values()), 3)
        net_total = round(total_import - total_export, 3)
        return {
            "timestamp": iso_now(),
            "total": {
                "import_kwh": total_import, "export_kwh": total_export,
                "net_kwh": net_total, "net_wh": round(net_total * 1000.0, 3),
                "unit": "Wh",
            },
            "floors": per_floor,
        }

    # -- Systemwerte (Summen, Frequenz, Blind-Energien) --------------------- #
    def system_values(self, floor: str) -> dict:
        if floor not in self._meters:
            raise KeyError(f"Unbekannter Zähler: {floor}")
        values = {}
        for register in SYSTEM_REGISTERS:
            item = self._read_optional(floor, register)
            if item is not None:
                values[register] = {"value": item["value"], "unit": item["unit"]}
        return {"floor": floor, "values": values}

    def system_values_all(self) -> dict:
        per_floor = {floor: self.system_values(floor)["values"] for floor in self.floors}
        return {"timestamp": iso_now(), "floors": per_floor}

    def power_total(self) -> dict:
        per_floor = {}
        grand_total = 0.0
        for floor in self.floors:
            phases, unit = {}, "W"
            for phase in PHASES:
                res = self.phase_value(floor, phase, "power_active")
                phases[str(phase)] = {"value": res["value"], "unit": res["unit"]}
                unit = res["unit"]
            subtotal = round(sum(p["value"] for p in phases.values()), 3)
            grand_total += subtotal
            per_floor[floor] = {"phases": phases, "total": subtotal, "unit": unit}
        return {
            "timestamp": iso_now(),
            "total": {"value": round(grand_total, 3), "unit": "W"},
            "floors": per_floor,
        }


# --------------------------------------------------------------------------- #
# MQTT mit zyklischem Reconnect
# --------------------------------------------------------------------------- #
class MqttPublisher(threading.Thread):
    """Publiziert aus einer Queue und verbindet sich bei Ausfall zyklisch neu."""

    def __init__(self, config: Config):
        super().__init__(name="MqttPublisher", daemon=True)
        self._log = logging.getLogger("Stromzaehler.Mqtt")
        self._host = config.mqtt_host
        self._port = config.mqtt_port
        # führende/abschließende Slashes entfernen, damit kein "//" entsteht
        self._base_topic = config.mqtt_base_topic.strip().strip("/")
        self._min_delay = max(config.mqtt_reconnect_min, 1.0)
        self._max_delay = max(config.mqtt_reconnect_max, self._min_delay)
        self._stale_after = max(120.0, self._max_delay * 3)

        self._queue: queue.Queue = queue.Queue(maxsize=5000)
        self._connected = threading.Event()
        self._stop_event = threading.Event()
        self._loop_started = False
        self._loop_since = 0.0
        self._dropped = 0

        try:  # paho-mqtt >= 2.0
            self._client = mqtt.Client(
                mqtt.CallbackAPIVersion.VERSION1, client_id=config.mqtt_client_id
            )
        except AttributeError:  # paho-mqtt 1.x
            self._client = mqtt.Client(client_id=config.mqtt_client_id)

        if config.mqtt_user:
            self._client.username_pw_set(config.mqtt_user, config.mqtt_password)
        self._client.on_connect = self._on_connect
        self._client.on_disconnect = self._on_disconnect
        self._client.reconnect_delay_set(
            min_delay=int(self._min_delay), max_delay=int(self._max_delay)
        )

    # -- Callbacks ---------------------------------------------------------- #
    def _on_connect(self, client, userdata, flags, rc):
        if rc == 0:
            self._connected.set()
            self._log.info("MQTT verbunden mit %s:%s", self._host, self._port)
        else:
            self._connected.clear()
            self._log.error("MQTT-Verbindung abgelehnt (rc=%s)", rc)

    def _on_disconnect(self, client, userdata, rc):
        was_connected = self._connected.is_set()
        self._connected.clear()
        if was_connected:
            self._log.warning(
                "MQTT-Verbindung zu %s:%s verloren (rc=%s) – Reconnect läuft",
                self._host, self._port, rc,
            )

    # -- API ---------------------------------------------------------------- #
    @property
    def is_connected(self) -> bool:
        return self._connected.is_set()

    @property
    def base_topic(self) -> str:
        return self._base_topic

    def publish(self, topic: str, payload, qos: int = 0, retain: bool = True) -> None:
        full_topic = f"{self._base_topic}/{topic}" if self._base_topic else topic
        try:
            self._queue.put_nowait((full_topic, payload, qos, retain))
        except queue.Full:
            self._dropped += 1
            if self._dropped % 20 == 1:
                self._log.warning("MQTT-Queue voll, %d Nachrichten verworfen", self._dropped)

    def stop(self) -> None:
        self._stop_event.set()

    # -- Thread ------------------------------------------------------------- #
    def run(self) -> None:
        backoff = self._min_delay
        while not self._stop_event.is_set():
            if not self._connected.is_set():
                backoff = self._maintain_connection(backoff)
                continue

            backoff = self._min_delay
            try:
                topic, payload, qos, retain = self._queue.get(timeout=0.5)
            except queue.Empty:
                continue

            try:
                info = self._client.publish(topic, payload, qos=qos, retain=retain)
                if info.rc != mqtt.MQTT_ERR_SUCCESS:
                    self._log.warning("Publish auf %s fehlgeschlagen (rc=%s)", topic, info.rc)
                    self._connected.clear()
            except Exception as exc:  # noqa: BLE001
                self._log.warning("Publish auf %s fehlgeschlagen: %s", topic, exc)
                self._connected.clear()

    def _maintain_connection(self, backoff: float) -> float:
        """Sorgt dafür, dass zyklisch ein Verbindungsversuch läuft."""
        now = time.monotonic()
        if self._loop_started:
            if now - self._loop_since < self._stale_after:
                # paho versucht selbst weiter zu verbinden
                self._stop_event.wait(0.5)
                return backoff
            self._log.warning(
                "MQTT seit %.0f s nicht verbunden – Netzwerkschleife wird neu gestartet",
                now - self._loop_since,
            )
            self._client.loop_stop()
            self._loop_started = False

        try:
            self._client.connect(self._host, self._port, keepalive=30)
        except (OSError, socket.error) as exc:
            self._log.warning(
                "MQTT-Broker %s:%s nicht erreichbar (%s) – neuer Versuch in %.0f s",
                self._host, self._port, exc, backoff,
            )
            self._stop_event.wait(backoff)
            return min(backoff * 2, self._max_delay)

        self._client.loop_start()
        self._loop_started = True
        self._loop_since = time.monotonic()
        self._log.info("MQTT-Netzwerkschleife gestartet (%s:%s)", self._host, self._port)
        return self._min_delay


# --------------------------------------------------------------------------- #
# Zyklisches Lesen / Publizieren
# --------------------------------------------------------------------------- #
class Sampler(threading.Thread):
    def __init__(self, reader: MeterReader, publisher: MqttPublisher, config: Config):
        super().__init__(name="Sampler", daemon=True)
        self._log = logging.getLogger("Stromzaehler.Sampler")
        self._reader = reader
        self._publisher = publisher
        self._interval = max(config.sample_interval, 0.5)
        self._stop_event = threading.Event()

    def stop(self) -> None:
        self._stop_event.set()

    def run(self) -> None:
        self._log.info("Sampler gestartet (Intervall %.1f s)", self._interval)
        while not self._stop_event.is_set():
            try:
                self._publish_cycle()
            except Exception as exc:  # noqa: BLE001
                self._log.error("Fehler beim Lesen/Publizieren: %s", exc)
            self._stop_event.wait(self._interval)

    def _publish_cycle(self) -> None:
        import_total = 0.0
        export_total = 0.0
        for floor in self._reader.floors:
            values = []
            for phase in PHASES:
                # Wirkleistung
                res = self._reader.phase_value(floor, phase, "power_active")
                self._publisher.publish(f"Power/{floor}/L{phase}/PowerActive", res["value"])
                values.append(res["value"])

                # Spannung, Strom, Leistungsfaktor
                for meas, topic in (
                    ("voltage", "Voltage"),
                    ("current", "Current"),
                    ("power_factor", "PowerFactor"),
                ):
                    m = self._reader.phase_value(floor, phase, meas)
                    self._publisher.publish(f"{topic}/{floor}/L{phase}/{topic}", m["value"])

            self._publisher.publish(
                f"Power/{floor}/Sum/PowerActive", round(sum(values), 3)
            )

            # Energie: Import, Export und Netto
            imp = self._reader.energy(floor)["kwh"]
            exp = self._reader.export_energy(floor)["kwh"]
            import_total += imp
            export_total += exp
            self._publisher.publish(f"Energy/{floor}/Import", imp)
            self._publisher.publish(f"Energy/{floor}/Export", exp)
            self._publisher.publish(f"Energy/{floor}/Net", round(imp - exp, 3))

            # Weitere relevante Systemwerte (nur vorhandene Register)
            for register, item in self._reader.system_values(floor)["values"].items():
                self._publisher.publish(f"System/{floor}/{register}", item["value"])

        self._publisher.publish("Energy/Total/Import", round(import_total, 3))
        self._publisher.publish("Energy/Total/Export", round(export_total, 3))
        self._publisher.publish(
            "Energy/Total/Net", round(import_total - export_total, 3)
        )

# --------------------------------------------------------------------------- #
# REST-API
# --------------------------------------------------------------------------- #
def create_app(reader: MeterReader, publisher: MqttPublisher) -> Flask:
    app = Flask(__name__)

    def guard(func):
        @functools.wraps(func)
        def wrapper(*args, **kwargs):
            try:
                return jsonify(func(*args, **kwargs))
            except KeyError as exc:
                return jsonify({"error": "not_found", "message": exc.args[0]}), 404
            except ValueError as exc:
                return jsonify({"error": "invalid_request", "message": str(exc)}), 400
            except Exception as exc:  # noqa: BLE001
                LOGGER.exception("Fehler bei der Abfrage")
                return jsonify({"error": "read_failed", "message": str(exc)}), 503
        return wrapper

    @app.get("/api/v1/health")
    @guard
    def health():
        return {
            "status": "ok",
            "host": socket.gethostname(),
            "floors": list(reader.floors),
            "mqtt_connected": publisher.is_connected,
            "mqtt_base_topic": publisher.base_topic,
            "timestamp": iso_now(),
        }

    @app.get("/api/v1/floors")
    @guard
    def floors():
        return {"floors": [{"floor": f, "unit_id": u} for f, u in reader.floors.items()]}

    @app.get("/api/v1/energy")
    @guard
    def energy():
        return reader.energies()

    @app.get("/api/v1/energy/total")
    @guard
    def energy_total():
        return reader.energy_total()

    # -- Export-Energie (neue Endpunkte, bestehende bleiben unverändert) ---- #
    @app.get("/api/v1/energy/export")
    @guard
    def energy_export():
        return reader.export_energies()

    @app.get("/api/v1/energy/export/total")
    @guard
    def energy_export_total():
        return reader.export_energy_total()

    @app.get("/api/v1/energy/export/<floor>")
    @guard
    def energy_export_floor(floor: str):
        return reader.export_energy(floor)

    # -- Netto-Energie ------------------------------------------------------ #
    @app.get("/api/v1/energy/net")
    @guard
    def energy_net():
        return reader.net_energies()

    @app.get("/api/v1/energy/net/<floor>")
    @guard
    def energy_net_floor(floor: str):
        return reader.net_energy(floor)

    @app.get("/api/v1/energy/<floor>")
    @guard
    def energy_floor(floor: str):
        return reader.energy(floor)

    @app.get("/api/v1/power/total")
    @guard
    def power_total():
        return reader.power_total()

    @app.get("/api/v1/phase")
    @guard
    def phase_value():
        floor = request.args.get("floor", "")
        phase = request.args.get("phase", type=int)
        meas = request.args.get("meas", "power_active")
        if not floor:
            raise ValueError("Parameter 'floor' fehlt")
        if phase not in PHASES:
            raise ValueError("Parameter 'phase' muss 1, 2 oder 3 sein")
        return reader.phase_value(floor, phase, meas)

    # -- Systemwerte (Frequenz, Summen, Blind-Energien) --------------------- #
    @app.get("/api/v1/system")
    @guard
    def system():
        return reader.system_values_all()

    @app.get("/api/v1/system/<floor>")
    @guard
    def system_floor(floor: str):
        return reader.system_values(floor)

    return app


# --------------------------------------------------------------------------- #
# Einstiegspunkt
# --------------------------------------------------------------------------- #
def parse_args(argv=None):
    parser = argparse.ArgumentParser(description="SDM72-Stromzähler mit MQTT und REST-API")
    parser.add_argument("--device", help="Serielles Gerät, z. B. /dev/ttyAMA0")
    parser.add_argument("--baud", type=int, help="Baudrate (Default 19200)")
    parser.add_argument("--api-host", help="Bind-Adresse der REST-API (Default 0.0.0.0)")
    parser.add_argument("--api-port", type=int, help="Port der REST-API (Default 8080)")
    parser.add_argument("--mqtt-host", help="MQTT-Broker-Host")
    parser.add_argument("--mqtt-port", type=int, help="MQTT-Broker-Port (Default 1883)")
    parser.add_argument("--log-level", default=os.getenv("LOG_LEVEL", "INFO"),
                        help="DEBUG, INFO, WARNING oder ERROR")
    parser.add_argument("--mqtt-base-topic", help="Prefix für alle MQTT-Topics (z. B. 'zaehler/haus')")
    return parser.parse_args(argv)


def main(argv=None) -> None:
    args = parse_args(argv)
    logging.basicConfig(
        level=getattr(logging, args.log_level.upper(), logging.INFO),
        format=LOG_FORMAT,
    )

    config = Config()
    overrides = (
        ("device", args.device), ("baud", args.baud),
        ("api_host", args.api_host), ("api_port", args.api_port),
        ("mqtt_host", args.mqtt_host), ("mqtt_port", args.mqtt_port),
        ("mqtt_base_topic", args.mqtt_base_topic),
    )
    for attr, value in overrides:
        if value is not None:
            setattr(config, attr, value)

    reader = MeterReader(config)
    publisher = MqttPublisher(config)
    sampler = Sampler(reader, publisher, config)

    publisher.start()
    sampler.start()

    app = create_app(reader, publisher)
    LOGGER.info("REST-API erreichbar unter http://%s:%s/api/v1",
                config.api_host, config.api_port)
    try:
        serve(app, host=config.api_host, port=config.api_port, threads=4)
    except KeyboardInterrupt:
        LOGGER.info("Abbruch durch Benutzer")
    finally:
        sampler.stop()
        publisher.stop()
        sampler.join(timeout=5)
        publisher.join(timeout=5)


if __name__ == "__main__":
    main()
