#!/bin/bash
set -euo pipefail

probe_mts() {
  local target output latency
  read -r target < "$1" || return

  if output=$(LC_ALL=C ping -4 -n -c 5 -q -W 2 "$target"); then
    latency=$(awk '/^rtt / {split($4, stats, "/"); print stats[2]}' <<< "$output")
    if [[ -z "$latency" ]]; then
      echo "MTS ping succeeded without an RTT summary" >&2
      return 1
    fi
  elif [[ $? -eq 1 ]]; then
    # Reserve -1 for a completed probe that received no ICMP replies.
    latency=-1
  else
    echo "MTS ping failed to run" >&2
    return 1
  fi

  XDG_CONFIG_HOME=/opt/iot-stack/secrets/ping-home-client \
  mosquitto_pub -q 1 \
    -t "/client/wb_AMTXYWW3/devices/pi/controls/RTT_Home_MTS" \
    -m "$latency"
}

mts_target_file=/opt/iot-stack/secrets/ping-home-mts-ipv4
mts_pid=
if [[ -s "$mts_target_file" ]]; then
  probe_mts "$mts_target_file" &
  mts_pid=$!
fi

status=0
ping -c 5 -q -W 2 185.246.193.65 |
awk -F'[ /]' '/^rtt/{v=substr($8,1,length($8)-2)} END{print (v ? v : 10000)}' |
XDG_CONFIG_HOME=/opt/iot-stack/secrets/ping-home-client \
xargs mosquitto_pub \
  -t "/client/wb_AMTXYWW3/devices/pi/controls/RTT_Home" \
  -m || status=$?

if [[ -n "$mts_pid" ]]; then
  wait "$mts_pid" || status=$?
fi
exit "$status"
