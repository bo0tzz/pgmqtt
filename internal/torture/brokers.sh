#!/bin/bash
# usage: brokers.sh start|start1|stop [extra env...]   (start1 starts broker 1 only)
. /workspace/tmp/env.sh
start() {
  i=$1; shift
  env PGMQTT_DATABASE_URL='postgres://pgmqtt@127.0.0.1:54329/torture?sslmode=disable' \
    PGMQTT_TCP_ADDR=127.0.0.1:2188$i PGMQTT_WS_ADDR=127.0.0.1:2808$i PGMQTT_METRICS_ADDR=127.0.0.1:2909$i \
    PGMQTT_ALLOW_ANONYMOUS=true PGMQTT_MAX_CONNECTS_PER_IP_PER_SEC=0 PGMQTT_MAX_AUTH_FAILURES_PER_IP_PER_MIN=0 \
    PGMQTT_MAX_INBOUND_MSGS_PER_SEC=0 PGMQTT_LOG_LEVEL=debug POD_NAME=b$i "$@" \
    GOMEMLIMIT=400MiB setsid nohup /workspace/tmp/pgmqttd >> /workspace/tmp/broker$i.log 2>&1 &
  echo $! > /workspace/tmp/broker$i.pid
}
case $1 in
start)
  shift
  for i in 1 2; do start $i "$@"; done
  sleep 2; tail -2 /workspace/tmp/broker1.log /workspace/tmp/broker2.log ;;
start1)
  shift
  start 1 "$@"; sleep 2 ;;
stop)
  for i in 1 2; do kill $(cat /workspace/tmp/broker$i.pid) 2>/dev/null; done; sleep 1 ;;
esac
