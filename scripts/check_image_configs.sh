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

echo "== rate limits: the first visit loads about 96 static files and 30 panels at once"
name="nginx-limits-$$"
backend=
trap 'docker rm -f "$name" >/dev/null 2>&1 || true; [[ -z $backend ]] || kill "$backend" || true; rm -rf "$tmp"' EXIT
# A slow stand-in for Grafana: with instant answers the requests never overlap and limit_conn is not tested.
python3 - <<'PY' &
import http.server
import time


class Slow(http.server.BaseHTTPRequestHandler):
    def do_GET(self):
        time.sleep(1)
        self.send_response(200)
        self.send_header('Content-Length', '0')
        self.end_headers()

    def log_message(self, *args):
        pass


class Server(http.server.ThreadingHTTPServer):
    request_queue_size = 256


Server(('0.0.0.0', 3000), Slow).serve_forever()
PY
backend=$!
docker run -d --name "$name" --add-host grafana:host-gateway -p 127.0.0.1:18443:443 -v "$tmp/conf.d:/etc/nginx/conf.d:ro" \
  -v "$tmp:/etc/letsencrypt:ro" "$nginx" >/dev/null
site=https://dansu1.ru:18443
fetch() { # URL patterns, all requested at once; prints "code path"
  local args=() url
  for url in "$@"; do args+=(-o /dev/null "$site$url"); done
  curl -sSk --http2 --parallel --parallel-immediate --parallel-max 200 --resolve dansu1.ru:18443:127.0.0.1 \
    -w '%{http_code} %{url_effective}\n' "${args[@]}" || true
}
for _ in $(seq 20); do [[ $(fetch /public/ready) == 200* ]] && break; sleep 0.5; done
query=/api/public/dashboards/x/panels
fetch '/public/build/[1-96]' "$query/[1-30]/query" > "$tmp/visit"
awk '{print $1, ($2 ~ /\/public\/build\//) ? "static" : "panel"}' "$tmp/visit" | sort | uniq -c
[[ $(grep -c '^200 ' "$tmp/visit") == 126 ]] || { echo "the first visit does not get everything it asks for" >&2; exit 1; }
sleep 1
for url in '/api/x[1-40]' "$query/[1-100]/query"; do
  fetch "$url" > "$tmp/flood"
  echo "$url: $(grep -c '^429 ' "$tmp/flood" || true) refused"
  grep -q '^429 ' "$tmp/flood" || { echo "the limit does not work: $url" >&2; exit 1; }
done

echo "== $telegraf (telegraf.conf)"
docker run --rm --network none -v "$PWD/telegraf/telegraf.conf:/etc/telegraf/telegraf.conf:ro" -v "$tmp/secrets:/run/secrets:ro" \
  --entrypoint telegraf "$telegraf" config check --config /etc/telegraf/telegraf.conf

echo "== $monitoring (monitoring.conf)"
docker run --rm --network none -v "$PWD/telegraf/monitoring.conf:/etc/telegraf/telegraf.conf:ro" \
  -e MONITORING_MQTT_PASSWORD=dummy -e INFLUX_MONITORING_PASSWORD=dummy \
  --entrypoint telegraf "$monitoring" config check --config /etc/telegraf/telegraf.conf

echo "all configs accepted"
