# SDM72 Stromzähler – MQTT & REST-API

Liest zyklisch Werte von SDM72-Stromzählern (Modbus RTU, seriell),
publiziert sie über MQTT (mit automatischem Reconnect) und stellt sie
über eine REST-API zur Verfügung.

## Features

- **Modbus RTU** – Multiple SDM72-Zähler am selben Bus (Daisy-Chain),
  threadsichere Zugriffe
- **MQTT-Publisher** – dedizierter Thread mit Queue; bei Broker-Ausfall
  zyklischer Reconnect mit exponentiellem Backoff (2 s – 60 s)
- **REST-API** – Flask + Waitress; u. a. Gesamtverbrauch, Einzelwerte,
  Health-Check
- **Konfiguration** – über Umgebungsvariablen oder CLI-Argumente,
  Zähler über `SDM_FLOORS` ohne Codeänderung erweiterbar

## Voraussetzungen

- Python ≥ 3.10
- `uv` (Python-Toolchain)
- SDM72-Zähler am seriellen Bus (`/dev/ttyAMA0` oder `/dev/ttyUSB0`)
- MQTT-Broker (z. B. Mosquitto)

## Installation

```bash
uv init --bare          # falls noch keine pyproject.toml existiert
uv :add flask paho-mqtt waitress sdm-modbus
```

## Konfiguration

| Variable             | Beschreibung                       | Default                 |
|----------------------|------------------------------------|-------------------------|
| `SDM_DEVICE`         | Serielles Gerät                    | `/dev/ttyAMA0`          |
| `SDM_BAUD`           | Baudrate                           | `19200`                 |
| `SDM_PARITY`         | Parität (`N`, `E`, `O`)            | `N`                     |
| `SDM_STOPBITS`       | Stopbits (`1`, `2`)                | `1`                     |
| `SDM_TIMEOUT`        | Modbus-Timeout in Sekunden         | `0.25`                  |
| `SDM_FLOORS`         | Zähler-Definition `Name:UnitID,…`  | `Eg:1,Allg:2,Og:3`      |
| `SDM_PRIMARY`        | Zähler direkt am UART              | (erster Eintrag)        |
| `MQTT_HOST`          | MQTT-Broker-Host                   | `mqtt-broker`           |
| `MQTT_PORT`          | MQTT-Broker-Port                   | `1883`                  |
| `MQTT_USER`          | MQTT-Benutzer                      | `user`                  |
| `MQTT_PASSWORD`      | MQTT-Passwort                      | `password'              |
| `MQTT_CLIENT_ID`     | MQTT-Client-ID                     | `Stromzaehler`          |
| `MQTT_RECONNECT_MIN` | Minimaler Reconnect-Abstand (s)    | `2`                     |
| `MQTT_RECONNECT_MAX` | Maximaler Reconnect-Abstand (s)    | `60`                    |
| `SAMPLE_INTERVAL`    | Leseintervall in Sekunden          | `2`                     |
| `API_HOST`           | Bind-Adresse der REST-API          | `0.0.0.0`               |
| `API_PORT`           | Port der REST-API                  | `8080`                  |
| `LOG_LEVEL`          | `DEBUG`, `INFO`, `WARNING`, `ERROR`| `INFO`                  |

## Abrufbare Werte

| Wert             | Beschreibung      |
|------------------|-------------------|
| `voltage`        | Spannung          |
| `current`        | Strom             |
| `power_factor`   | Leistungsfaktor   |
| `phase_angle`    | Phasenwinkel      |
| `power_active`   | Wirkleistung      |
| `power_apparent` | Scheinleistung    |
| `power_reactive` | Blindleistung     |

## MQTT-Topics

| Topic                                 | Beschreibung                          |
|---------------------------------------|---------------------------------------|
| Power/<Floor>/L<1|2|3>/PowerActive    | Wirkleistung einer Phase              |
| Power/<Floor>/Sum/PowerActive	        | Summe der drei Phasen eines Zählers   |
| Energy/<Floor>/Import	                | Zählerstand (kWh)                     |
| Energy/Total/Import	                | Gesamtverbrauch aller Zähler (kWh)    |


## Architektur

```bash
┌───────────────────────────────────────────────────────────┐
│                    read_sdm72.py                          │
│                                                           │
│  ┌─────────────┐    ┌──────────────┐    ┌──────────────┐  │
│  │ MeterReader │◄── │   Sampler    │───►│ MqttPublisher│  │
│  │ (Modbus,    │    │ (zyklisch,   │    │ (Queue,      │  │
│  │  Lock)      │    │  Thread)     │    │  Reconnect)  │  │
│  └─────┬───────┘    └──────────────┘    └──────┬───────┘  │
│        │                                      │           │
│        ▼                                      ▼           │
│  ┌────────────┐                         ┌─────────────┐   │
│  │  REST-API  │                         │  MQTT-Broker│   │
│  │ (Waitress) │                         │             │   │
│  └────────────┘                         └─────────────┘   │
└───────────────────────────────────────────────────────────┘
```
