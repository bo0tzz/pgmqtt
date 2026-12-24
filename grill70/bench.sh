#!/usr/bin/env bash
# Times one scan of each subscription shape with today's function and the
# candidate. Usage: bench.sh <psql connection string>
set -euo pipefail
db=$1
q() { psql -X -q -At "$db" "$@"; }
t() { q -c '\timing on' -c "$1" -c "$1" | grep Time | awk '{print $2}' | sort -n | head -1; }
q <<'SQL'
create table if not exists deep(n int primary key, t text);
insert into deep select n, repeat('a/',n-1)||'b' from unnest(array[3,8,128,200,1000,32768]) n on conflict do nothing;
create table if not exists subs_literal   as select 'x/y/'||g topic_filter from generate_series(1,20000) g;
create table if not exists subs_plus      as select '+/y/'||g topic_filter from generate_series(1,20000) g;
create table if not exists subs_plus2     as select 'a/+/a/+/'||g topic_filter from generate_series(1,20000) g;
create table if not exists subs_hash      as select 'x/'||g||'/#' topic_filter from generate_series(1,20000) g;
create table if not exists subs_deepagree as select '+/a/a/a/a/a/a/a/a/'||g topic_filter from generate_series(1,20000) g;
create table if not exists subs_all       as select '+/#'::text topic_filter from generate_series(1,20000) g;
create table if not exists subs_deepf     as select repeat('x/',32766)||g::text topic_filter from generate_series(1000,2999) g;
create table if not exists subs_deepplus  as select repeat('+/',32766)||g::text topic_filter from generate_series(1000,2999) g;
analyze;
SQL
echo "## deep filters (2,000 rows), short topic; ms"
for tbl in subs_deepf subs_deepplus; do
  echo "$tbl new $(t "select count(*) from $tbl where mqtt_topic_match_new(topic_filter, 'a/b/c')") today $(t "select count(*) from $tbl where mqtt_topic_match(topic_filter, 'a/b/c')")"
done
echo "## 20,000 rows; topic as a parameter and from a table; ms, best of 2"
for tbl in subs_literal subs_plus subs_plus2 subs_hash subs_deepagree subs_all; do
  for n in 3 8 128 200 1000 32768; do
    mem="(select repeat('a/',$n-1)||'b')"
    tab="(select t from deep where n=$n)"
    line="$tbl $n new/param $(t "select count(*) from $tbl where mqtt_topic_match_new(topic_filter, $mem)") new/table $(t "select count(*) from $tbl where mqtt_topic_match_new(topic_filter, $tab)")"
    if [ "$n" -le 1000 ] || [ "${SLOW:-0}" = 1 ]; then
      line="$line today/param $(t "select count(*) from $tbl where mqtt_topic_match(topic_filter, $mem)")"
    fi
    echo "$line"
  done
done
