#!/bin/sh
set -eu

read_secret() {
    file="$1"
    name="$2"

    if [ ! -s "$file" ]; then
        echo "Missing or empty secret: ${name}" >&2
        exit 1
    fi

    value="$(cat "$file")"

    if [ -z "$value" ]; then
        echo "Empty secret: ${name}" >&2
        exit 1
    fi

    printf '%s' "$value"
}

MQTT_PW="$(
    read_secret \
        /run/secrets/mqtt_telegraf_pub_password \
        mqtt_telegraf_pub_password
)"

export MQTT_PW

exec telegraf \
    --config /etc/telegraf/telegraf.conf
