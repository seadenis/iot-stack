#!/usr/bin/env bash
# CI: the images pinned in the compose files must accept our nginx and Telegraf configs.
# No network, dummy secrets, throwaway certificate.
set -euo pipefail

cd "$(dirname "$0")/.."

image_of() { # service, compose file
  awk -v key="  $1:" '$0 == key {found = 1; next} found && /^  [^ ]/ {exit} found && $1 == "image:" {print $2; exit}' "$2"
}

nginx=$(image_of nginx docker-compose.yml)
telegraf=$(image_of telegraf docker-compose.yml)
monitoring=$(image_of telegraf-monitoring docker-compose.monitoring.yml)
[[ -n $nginx && -n $telegraf && -n $monitoring ]] || { echo "image not found in the compose files" >&2; exit 1; }

tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT
mkdir -p "$tmp/live/dansu1.ru" "$tmp/secrets"
openssl req -x509 -newkey ec -pkeyopt ec_paramgen_curve:prime256v1 -nodes -days 1 -subj /CN=dansu1.ru \
  -keyout "$tmp/live/dansu1.ru/privkey.pem" -out "$tmp/live/dansu1.ru/fullchain.pem" 2>/dev/null
printf 'dummy' > "$tmp/secrets/mqtt_telegraf_pub_password"
chmod -R a+rX "$tmp"

# dansu-infrastructure adds this file at deploy (list of trusted addresses).
cp -r nginx/conf.d "$tmp/conf.d"
printf 'geo $dansu_rate_limit_bypass { default 0; }\n' > "$tmp/conf.d/00-rate-limit-trust.conf"
chmod -R a+rX "$tmp"

echo "== $nginx"
docker run --rm --add-host grafana:127.0.0.1 -v "$tmp/conf.d:/etc/nginx/conf.d:ro" -v "$tmp:/etc/letsencrypt:ro" \
  "$nginx" nginx -t

echo "== $telegraf (telegraf.conf)"
docker run --rm --network none -v "$PWD/telegraf/telegraf.conf:/etc/telegraf/telegraf.conf:ro" -v "$tmp/secrets:/run/secrets:ro" \
  --entrypoint telegraf "$telegraf" config check --config /etc/telegraf/telegraf.conf

echo "== $monitoring (monitoring.conf)"
docker run --rm --network none -v "$PWD/telegraf/monitoring.conf:/etc/telegraf/telegraf.conf:ro" \
  -e MONITORING_MQTT_PASSWORD=dummy -e INFLUX_MONITORING_PASSWORD=dummy \
  --entrypoint telegraf "$monitoring" config check --config /etc/telegraf/telegraf.conf

echo "all configs accepted"
