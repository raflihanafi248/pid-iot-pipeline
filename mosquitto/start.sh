#!/bin/sh
# Membuat file password MQTT dari .env, lalu menjalankan broker.
set -e
if [ -z "$MQTT_USERNAME" ] || [ -z "$MQTT_PASSWORD" ]; then
  echo "MQTT_USERNAME / MQTT_PASSWORD belum diisi di .env" >&2
  exit 1
fi
mosquitto_passwd -c -b /mosquitto/data/passwd "$MQTT_USERNAME" "$MQTT_PASSWORD"
chown mosquitto:mosquitto /mosquitto/data/passwd
chmod 0700 /mosquitto/data/passwd
exec /usr/sbin/mosquitto -c /mosquitto/config/mosquitto.conf
