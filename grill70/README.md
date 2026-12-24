# Grill of #70: topic matching cost

Material behind the design note on issue #70. Nothing here is built into the broker.

- `mqtt_topic_match.sql`: the candidate body, created as `mqtt_topic_match_new` so that it sits next to today's function in a migrated database. A migration would create it as `mqtt_topic_match`.
- `fuzz.sql`: compares the candidate with today's function. Every `*_diff` column must be 0.
- `bench.sh`: times both on the subscription shapes in the note. `SLOW=1` also runs today's function at 32,768 levels (about 27 s per line).
- `../internal/torture/deep_topic_test.go`: the probes through a broker (build tag `torture`). They expect the issue's 20,000 subscriptions in the database for the publish and will probes, and none of them for the drain probe.

```sh
db=postgres://postgres@127.0.0.1:54370/pgmqtt   # a UTF-8 database a broker has migrated
psql -X -q "$db" -f grill70/mqtt_topic_match.sql
sed 's/mqtt_topic_match_new(/mqtt_topic_match_new_small(/; s/head_chars CONSTANT INT := 256/head_chars CONSTANT INT := 3/; s/varchar(256)/varchar(3)/; s/4096/7/g' \
  grill70/mqtt_topic_match.sql | psql -X -q "$db"
psql -X -q "$db" -f grill70/fuzz.sql
grill70/bench.sh "$db"
P70_BROKER=127.0.0.1:21870 P70_DB="$db" go test -tags torture ./internal/torture -run TestDeepTopic -v
```
