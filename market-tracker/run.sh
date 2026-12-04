#!/usr/bin/with-contenv bashio

CONFIG_HOST=$(bashio::config 'mqtt_host')
CONFIG_PORT=$(bashio::config 'mqtt_port')
CONFIG_USER=$(bashio::config 'mqtt_username')
CONFIG_PASS=$(bashio::config 'mqtt_password')

if [ -n "${CONFIG_HOST}" ] && [ "${CONFIG_HOST}" != "null" ]; then
    export MQTT_HOST="${CONFIG_HOST}"
    export MQTT_PORT="${CONFIG_PORT:-1883}"
    export MQTT_USER="${CONFIG_USER}"
    export MQTT_PASS="${CONFIG_PASS}"
else
    export MQTT_HOST=$(bashio::services mqtt "host")
    export MQTT_PORT=$(bashio::services mqtt "port")
    export MQTT_USER=$(bashio::services mqtt "username")
    export MQTT_PASS=$(bashio::services mqtt "password")
fi

bashio::log.info "Démarrage de Market Tracker (MQTT: ${MQTT_HOST}:${MQTT_PORT})..."
exec python3 -u /app.py
