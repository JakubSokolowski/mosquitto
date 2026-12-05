#!/bin/sh
set -eu
mkdir -p /var/lib/mosquitto
exec /usr/local/sbin/mosquitto -c /etc/mosquitto/broker2.conf
