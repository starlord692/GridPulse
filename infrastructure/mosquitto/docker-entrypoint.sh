#!/bin/sh
set -eu

MQTT_USER="${MQTT_USERNAME:-gridpulse_mqtt}"
MQTT_PASS="${MQTT_PASSWORD:-change_me_mqtt_local}"

touch /tmp/mosquitto_passwd
mosquitto_passwd -b /tmp/mosquitto_passwd "${MQTT_USER}" "${MQTT_PASS}"
chmod 600 /tmp/mosquitto_passwd

exec /usr/sbin/mosquitto -c /mosquitto/config/mosquitto.conf
