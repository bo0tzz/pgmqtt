#!/bin/bash
# usage: brokers.sh start|stop|kill1|start1 [extra env...]
. /workspace/tmp/env.sh
one() {
  i=$1; shift
  env PGMQTT_DATABASE_URL='postgres://pgmqtt@127.0.0.1:54329/torture?sslmode=disable' \
    PGMQTT_TCP_ADDR=127.0.0.1:2188$i PGMQTT_WS_ADDR=127.0.0.1:2808$i PGMQTT_METRICS_ADDR=127.0.0.1:2909$i \
    PGMQTT_ALLOW_ANONYMOUS=true PGMQTT_MAX_CONNECTS_PER_IP_PER_SEC=0 PGMQTT_MAX_AUTH_FAILURES_PER_IP_PER_MIN=0 \
    PGMQTT_MAX_INBOUND_MSGS_PER_SEC=0 PGMQTT_LOG_LEVEL=debug POD_NAME=b$i $(cat /workspace/tmp/broker.env 2>/dev/null) "$@" \
    GOMEMLIMIT=400MiB setsid nohup /workspace/tmp/pgmqttd >> /workspace/tmp/broker$i.log 2>&1 &
  echo $! > /workspace/tmp/broker$i.pid
}
case $1 in
start)
  shift; echo "$@" > /workspace/tmp/broker.env
  for i in 1 2; do : > /workspace/tmp/broker$i.log; one $i; done
  sleep 2; tail -n 2 /workspace/tmp/broker1.log /workspace/tmp/broker2.log ;;
start1) one 1; sleep 1 ;;
kill1) kill -9 "$(cat /workspace/tmp/broker1.pid)" ;;
stop)
  for i in 1 2; do kill "$(cat /workspace/tmp/broker$i.pid)" 2>/dev/null; done; sleep 1 ;;
esac
