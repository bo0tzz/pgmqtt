export PATH="$(mise where github:theseus-rs/postgresql-binaries)/bin:$PATH"
until grep -q '^exit=' pub_bench.log; do sleep 3; done
P="psql -h 127.0.0.1 -p 54369 -U postgres -q -d bench69"
$P -c "TRUNCATE deliveries" ; $P -c "DELETE FROM messages" ; $P -c "DELETE FROM sessions WHERE client_id !~ '^client-(2[0-9][0-9])$'"; $P -c "VACUUM ANALYZE"
$P -Atc "select count(*) from subscriptions; select count(*) from subscriptions s where mqtt_topic_match(s.topic_filter,'site/7/dev/3/state')"
run() { pgbench -h 127.0.0.1 -p 54369 -U postgres -n -c 4 -j 2 -T 12 -f $1 bench69 2>&1 | grep -E "tps|latency average"; }
for i in 1 2 3 4; do echo old; run pub_old.sql; echo new; run pub_new.sql; done
echo exit=0
