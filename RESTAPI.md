| Methode | Pfad                                | Beschreibung                                          |
|---------|-------------------------------------|-------------------------------------------------------|
| GET     | `/api/v1/health`                    | Status, Hostname, MQTT-Verbindungsstatus              |
| GET     | `/api/v1/floors`                    | Konfigurierte Zähler + Modbus-Unit-ID                 |
| GET     | `/api/v1/energy`                    | Zählerstände aller Zähler + Gesamtsumme               |
| GET     | `/api/v1/energy/total`              | Gesamtverbrauch (Summe `import_energy_active`), kWh/Wh|
| GET     | `/api/v1/energy/<floor>`            | Zählerstand eines Zählers (`Eg`, `Og`, `Allg`, …)     |
| GET     | `/api/v1/power/total`               | Aktuelle Gesamtleistung (Summe aller Phasen/Zähler)   |
| GET     | `/api/v1/phase?floor=Eg&phase=1&meas=power_active` | Einzelmesswert                     |
