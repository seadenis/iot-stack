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

echo "== rate limits: the first visit loads about 96 static files at once"
name="nginx-limits-$$"
trap 'docker rm -f "$name" >/dev/null 2>&1 || true; rm -rf "$tmp"' EXIT
docker run -d --name "$name" --add-host grafana:127.0.0.1 -p 127.0.0.1:18443:443 -v "$tmp/conf.d:/etc/nginx/conf.d:ro" \
  -v "$tmp:/etc/letsencrypt:ro" "$nginx" >/dev/null
count_429() { # path prefix; there is no Grafana behind it, so an accepted request gets 502
  curl -sSk --http2 --parallel --parallel-immediate --parallel-max 48 --resolve dansu1.ru:18443:127.0.0.1 \
    -o /dev/null -w '%{http_code}\n' "https://dansu1.ru:18443$1[1-96]" > "$tmp/codes" || true
  sort "$tmp/codes" | uniq -c >&2
  [[ $(wc -l < "$tmp/codes") == 96 ]] || { echo "expected 96 answers" >&2; return; }
  grep -c '^429$' "$tmp/codes" || true
}
for _ in $(seq 20); do curl -sk -o /dev/null --resolve dansu1.ru:18443:127.0.0.1 https://dansu1.ru:18443/public/ready && break; sleep 0.5; done
static=$(count_429 /public/build/)
other=$(count_429 /api/x)
[[ $static == 0 ]] || { echo "static files are limited on the first visit: ${static:-no result}" >&2; exit 1; }
[[ ${other:-0} -gt 0 ]] || { echo "the limit for everything else does not work" >&2; exit 1; }

echo "== $telegraf (telegraf.conf)"
docker run --rm --network none -v "$PWD/telegraf/telegraf.conf:/etc/telegraf/telegraf.conf:ro" -v "$tmp/secrets:/run/secrets:ro" \
  --entrypoint telegraf "$telegraf" config check --config /etc/telegraf/telegraf.conf

echo "== $monitoring (monitoring.conf)"
docker run --rm --network none -v "$PWD/telegraf/monitoring.conf:/etc/telegraf/telegraf.conf:ro" \
  -e MONITORING_MQTT_PASSWORD=dummy -e INFLUX_MONITORING_PASSWORD=dummy \
  --entrypoint telegraf "$monitoring" config check --config /etc/telegraf/telegraf.conf

echo "all configs accepted"
