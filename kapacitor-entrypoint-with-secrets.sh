#!/bin/sh
set -eu

SECRETS_DIR="${KAPACITOR_SECRETS_DIR:-/run/secrets}"

INFLUX_PW_FILE="$SECRETS_DIR/kapacitor_influx_password"
MQTT_PW_FILE="$SECRETS_DIR/kapacitor_mqtt_password"
SMTP_PW_FILE="$SECRETS_DIR/kapacitor_smtp_password"

if [ ! -s "$INFLUX_PW_FILE" ]; then
    echo "ERROR: missing or empty $INFLUX_PW_FILE" >&2
    exit 1
fi

if [ ! -s "$MQTT_PW_FILE" ]; then
    echo "ERROR: missing or empty $MQTT_PW_FILE" >&2
    exit 1
fi

export KAPACITOR_INFLUXDB_0_PASSWORD="$(cat "$INFLUX_PW_FILE")"
export KAPACITOR_MQTT_0_PASSWORD="$(cat "$MQTT_PW_FILE")"

SMTP_PASSWORD=""
if [ -f "$SMTP_PW_FILE" ]; then
    SMTP_PASSWORD="$(cat "$SMTP_PW_FILE")"
fi

if [ -n "$SMTP_PASSWORD" ]; then
    KAPACITOR_SMTP_PASSWORD="$SMTP_PASSWORD"
    export KAPACITOR_SMTP_PASSWORD
    export KAPACITOR_SMTP_ENABLED=true
else
    export KAPACITOR_SMTP_ENABLED=false
    echo "INFO: SMTP disabled (no kapacitor_smtp_password)" >&2
fi

exec kapacitord -config /etc/kapacitor/kapacitor.conf
