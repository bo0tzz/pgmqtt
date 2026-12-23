#!/bin/bash
# pgha.sh cut|failover|rebuild|status  — two-node Postgres, state in /workspace/tmp/pgha.state ("<primary_dir> <primary_port> <standby_dir> <standby_port>")
. /workspace/tmp/env.sh
cd /workspace/tmp
[ -f pgha.state ] || echo "pgdata 54329 pgstandby 54330" > pgha.state
read PD PP SD SP < pgha.state
OPTS="-k /workspace/tmp -c max_connections=300 -c fsync=off -c listen_addresses=127.0.0.1 -c shared_buffers=128MB"
case $1 in
status) echo "primary=$PD:$PP standby=$SD:$SP"; psql -h 127.0.0.1 -p $PP -U pgmqtt postgres -Atc "select 'repl:'||coalesce(string_agg(state,','),'none') from pg_stat_replication";;
cut) # standby stops receiving WAL: everything committed on the primary from now on is lost at failover
  psql -h 127.0.0.1 -p $SP -U pgmqtt postgres -qAtc "alter system set primary_conninfo='host=127.0.0.1 port=1 user=pgmqtt'" -c "select pg_reload_conf()" >/dev/null
  sleep 1; psql -h 127.0.0.1 -p $PP -U pgmqtt postgres -Atc "select 'walsenders:'||count(*) from pg_stat_replication";;
failover) # $2 = immediate|fast
  pg_ctl -D $PD -m ${2:-immediate} stop >/dev/null 2>&1
  [ -n "$3" ] && sleep $3
  pg_ctl -D $SD promote >/dev/null
  echo "$SD $SP $PD $PP" > pgha.state; echo "promoted $SD:$SP";;
rebuild)
  pg_ctl -D $SD -m immediate stop >/dev/null 2>&1; rm -rf $SD
  pg_basebackup -c fast -h 127.0.0.1 -p $PP -U pgmqtt -D $SD -R -X stream
  pg_ctl -D $SD -o "-p $SP $OPTS" -l $SD.log start >/dev/null; sleep 2
  psql -h 127.0.0.1 -p $PP -U pgmqtt postgres -Atc "select 'repl:'||coalesce(string_agg(state,','),'none') from pg_stat_replication";;
esac
