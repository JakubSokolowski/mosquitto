#!/bin/sh
set -eu
mkdir -p /var/lib/mosquitto
if [ ! -f /var/lib/mosquitto/dynamic-security.json ]; then
  ASAN_OPTIONS="detect_leaks=0:abort_on_error=0" \
    /usr/local/bin/mosquitto_ctrl dynsec init /var/lib/mosquitto/dynamic-security.json admin adminpass
fi
exec /usr/local/sbin/mosquitto -c /etc/mosquitto/broker1.conf
