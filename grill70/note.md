## Design note: grill of the fix for #70

Session `c9c6385e-6dd7-4689-b04e-cd30d561acb4`. The probes, the candidate function, and the fuzz and benchmark scripts are on branch `sloppod/c9c6385e-candidate`, under `grill70/` and `internal/torture/deep_topic_test.go`.

### Outcome

- **Build:** replace the body of `mqtt_topic_match(filter text, topic text)` in a new migration. Same signature, same results. It reads only as much of the topic as the filter's levels reach, and only as much of a long filter as the topic agrees with. This removes the cost a deep topic or filter puts on other clients.
- **Not chosen:** splitting the topic once in `mqtt_publish` and passing an array. It covers one of four call sites and does nothing for deep filters.
- **Yours to decide:** what bounds the cost that is left. A client that stores about 300 very deep filters that really match a deep topic can still time out its own publish on it, and a will on that topic still holds up the janitor. The options are at the end.

### The bug is wider than the issue says

`mqtt_topic_match` splits both strings on every row. It runs in four places, and three are queries in the broker's Go code, not in `mqtt_publish`:

| Where | Rows per call | What a deep string does there today |
|---|---|---|
| `mqtt_publish` | every subscription | the issue's case |
| `drainBatch`, `resumeInflight` (`deliver.go`) | each queued delivery × each of the client's filters | a subscriber with many filters receives slowly |
| `dispatchRetainedForFilter` (`subscribe.go`) | every retained message | deep retained topics slow every SUBSCRIBE |

Three findings beyond the issue:

1. **Deep filters are worse than deep topics.** 2,000 stored subscriptions with 32,768-level filters make every publish by any client, on any topic, take 2.7–4.8 s. One client can store them.
2. **Deep retained topics.** 2,000 retained messages on 32,768-level topics make every SUBSCRIBE take 2.7 s in the retained lookup.
3. **The will no longer wedges its session.** #85 merged since the issue was written. A will on a 32,768-level topic now fails its first attempt after 15 s, the session ends, and the janitor retries. The retry is not cut off: in one run it took 28 s and delivered the will 43.7 s late, in another it was still running after 45 s. The janitor runs its jobs one after another, so that tick does nothing else meanwhile.

### Reproduced through a broker

One broker on Postgres 18.1, database in UTF-8, the issue's 20,000 non-matching subscriptions, QoS 1. "After" is the same broker process with the new function body installed underneath it, without a restart, which is what a broker of the old version sees during a rolling upgrade.

| Probe | Before | After |
|---|---|---|
| PUBLISH, 3 levels | PUBACK in 85 ms | 55 ms |
| PUBLISH, 128 levels | 189 ms | 41 ms |
| PUBLISH, 1,000 levels | 1.19 s | 54 ms |
| PUBLISH, 32,768 levels, v5 | DISCONNECT 0x88 after 5.0 s | PUBACK in 46 ms |
| PUBLISH, 32,768 levels, v3.1.1 | connection closed after 5.0 s | PUBACK in 42 ms |
| Will on a 32,768-level topic | not delivered after 45 s | 5–46 ms, once |
| Subscriber with 1,000 filters receives 20 messages, 4 levels | 108 ms | 72 ms |
| The same, 1,000 levels | 1.21 s | 59 ms |
| The same, 32,766 levels | 48.4 s | 81 ms |

The last three rows ran without the 20,000 subscriptions, so that the publish itself was quick: they show the drain query alone.

### Measured in SQL

Milliseconds for one scan of 20,000 subscriptions, none of which match except in the last row. UTF-8 database. The machine is shared and its speed varied by a factor of two between runs, so compare within a row.

| Subscriptions | Today, 3 levels | Rewrite, 3 levels | Today, 1,000 levels | Rewrite, 1,000 levels | Rewrite, 32,768 levels |
|---|---|---|---|---|---|
| `x/y/N` | 64 | 37 | 1,071 | 35 | 34 |
| `+/y/N` | 72 | 91 | 1,182 | 227 | 227 |
| `a/+/a/+/N` | 96 | 103 | 1,353 | 285 | 388 |
| `x/N/#` | 73 | 60 | 1,452 | 263 | 313 |
| `+/a/a/a/a/a/a/a/a/N` | 120 | 118 | 1,559 | 404 | 356 |
| `+/#` (all match) | 128 | 120 | 1,360 | 321 | 275 |

- **Today at 32,768 levels:** 14–27 s for the first row in an earlier setup, and more than that here. The issue measured 19.6 s.
- **Stored topics:** when the topic comes from a table, as in the drain and retained queries, the rewrite at 32,768 levels takes 35–590 ms for the same rows.
- **Deep filters:** 2,000 filters of 32,768 levels against `a/b/c` take 4,800 ms today and 28–30 ms with the rewrite.
- **Retained:** the lookup over 2,000 retained messages on 32,768-level topics takes 2.7 s today for any filter and 4–36 ms with the rewrite (measured in the earlier setup).

How the rewrite gets there: a filter of 256 bytes or less without `+` is decided by string comparison. Otherwise the function splits the first 256 characters of each string and reads further only when the comparison gets that far. So a long topic costs what a topic of about 128 levels costs today, whatever its length.

**Cost on ordinary topics.** Filters without `+` get about twice as fast. Filters with `+` get 15–30% slower in the match itself (72 → 91 ms per 20,000 rows), from the checks before the loop.

**The alternatives:**

- **Split once, pass an array:** 1.8 s on the issue's query where today took 13.9 s and the rewrite 13 ms. The array still costs 89 µs a row. It does nothing for deep filters, and nothing for the three Go call sites unless each query is rewritten, which old brokers would not get.
- **Cap only, with today's function:** bounds new input at about 180–380 ms per 20,000 subscriptions for a 128-level topic. Subscriptions, retained topics and wills stored before the upgrade stay as slow as today.

### What the rewrite does not fix

A subscription whose filter really agrees with the topic level by level costs time in proportion to the depth they share, today and after:

- **300 filters of 32,760 `+` levels against a matching 32,768-level topic: 5.7 s**, with either function (19 ms a row).
- **20,000 filters of 120 `+` levels against a 121-level topic: 1.4 s**, with either function (68 µs a row).

So a client can still send about 300 maximum-depth filters once (20 MB), then publish to a topic they match, or set a will on it. Its own publish gets 0x88. The will is the part that reaches other clients: each retry holds the janitor for as long as the match takes, and retries come at most a minute apart. Nothing limits how many subscriptions a client holds.

### Same results as today

Compared with the function from migration 0001, in a UTF-8 and an `SQL_ASCII` database, with a second copy of the rewrite whose prefix sizes are 3 and 7 characters instead of 256 and 4,096, to force the read-more paths:

| Input | Pairs | Differences |
|---|---|---|
| Random valid filters and topics | 393,686 | 0 |
| Filters derived from topics, so that deep matches are common | 192,856 | 0 |
| Arbitrary strings, valid or not | 600,000 | 0 |
| Levels up to 300 characters, strings up to 400 levels, multi-byte | 58,009 | 0 |
| Every string of up to 4 characters over `a / + # $ é`, as filter and as topic | 2,418,025 | 0 |

### What the first version got wrong

The first version of the rewrite passed every comparison and was still slow in the case that matters. My test database was `SQL_ASCII`. In a UTF-8 database, `left()`, `substr()` and `starts_with()` read the whole of a long string that is held in memory, which the topic of a publish is: 120 µs for 65 kB, so 2.4–5.7 s per 20,000 subscriptions. The independent reviewer pointed at the encoding. The version on the branch takes the topic's prefix with a cast to `varchar(256)`, which stops after 256 characters, and keeps `left()` for filters, which come from a table where `left()` reads only the start. All numbers above are from UTF-8.

### Spec

- **§4.7.3, both versions:** "Topic Names and Topic Filters are UTF-8 Encoded Strings; they MUST NOT encode to more than 65,535 bytes [MQTT-4.7.3-3]", followed by the non-normative "There is no limit to the number of levels in a Topic Name or Topic Filter, other than that imposed by the overall length of a UTF-8 Encoded String."
- The rewrite changes no behaviour, so nothing else applies to it. The matching rules of §4.7.1 and §4.7.2 are what the comparison with today's function covers.

### Grilled against

- **Rolling upgrade.** Old brokers call `mqtt_topic_match(text, text)` from their own queries and through `mqtt_publish`. Name, argument types, return type and results stay. `mqtt_publish` is not touched.
- **Migration.** `CREATE OR REPLACE FUNCTION` only: no table is locked or rewritten. No index or generated column uses the function, so replacing an `IMMUTABLE` function is safe. It stays `IMMUTABLE PARALLEL SAFE`.
- **#83.** It takes migration 0023 and main has 0024, so this is 0025. #83 does not change the function or how it is called. It does make long incompressible filters and topics storable, which widens what can be stored deep.
- **Multi-broker, takeover, Postgres restart, failover.** The function has no state.
- **Janitor.** The 1 s tick is untouched.
- **Independent review.** A reviewer with the issue and the code, and without this note, came to the same fix and the same four call sites, confirmed the semantics by reading and by test, and found the encoding gap and the remaining attack above. It disagrees with shipping the rewrite with no bound at all.

### Rejected

- **Array overload called from `mqtt_publish`:** above.
- **Walking the topic with `split_part` for a few levels, then splitting in full:** a filter that agrees with the topic for those levels falls back to today's cost.
- **Translating each filter to a regular expression:** Postgres caches 32 compiled expressions, so 20,000 distinct filters compile on every publish.
- **Indexing subscriptions:** a different project. An ordinary publish still scans `subscriptions` once.

### For whoever builds it

- Run the tests in a UTF-8 database. The testcontainer (`postgres:18-alpine`) is UTF-8 by default; a local Postgres made with a bare `initdb` under the C locale is not, which is how the first version's cost was missed.
- A migration test that compares the new function with the 0001 body on generated pairs, including strings over 256 and over 4,096 characters, and keeps the table in `migrate_test.go`.
- A cost test with filters that do not agree with the topic: 2,000 deep filters against a short topic, and 20,000 short filters against a 65,535-byte topic. Today each takes seconds and the rewrite tens of milliseconds, so a bound of a second or two holds without fine timing.
- A broker-level test for a will on a 65,535-byte topic with 20,000 subscriptions present.

### Decision for you: what bounds the remaining cost

What other brokers do by default:

| Broker | Default | Over the limit |
|---|---|---|
| Mosquitto 2.x | 200 separators, fixed (`TOPIC_HIERARCHY_LIMIT`) | PUBLISH and SUBSCRIBE: v5 DISCONNECT 0x81, v3.1.1 close. Will: close without CONNACK |
| EMQX 5.x | 128 levels (`mqtt.max_topic_levels`) | PUBLISH: v5 DISCONNECT 0x90, v3.1.1 close. SUBSCRIBE: SUBACK 0x8F (0x80 on v3.1.1). Not checked for a will at CONNECT |
| HiveMQ CE | none; only `max-topic-length` 65,535 | |
| VerneMQ | 10 levels (`topic_max_depth`) | rejected in the parser |

Reason codes, if pgmqtt capped:

- **SUBSCRIBE:** v5 SUBACK 0x8F for that filter, "correctly formed but is not allowed for this Client" (§3.9.3). v3.1.1 SUBACK 0x80 [MQTT-3.8.4-5, MQTT-3.9.3-2]. UNSUBSCRIBE stays allowed for a filter stored before the cap.
- **PUBLISH, v5:** 0x90 Topic Name invalid in PUBACK or PUBREC, or in a DISCONNECT (§3.4.2.1, §3.5.2.1, §3.14.2.1). QoS 0 has no acknowledgement, so DISCONNECT 0x90 or a silent drop.
- **PUBLISH, v3.1.1:** acknowledge and drop, or close the connection [MQTT-3.3.5-2].
- **Will topic:** v5 CONNACK 0x90, "The Will Topic Name is not malformed, but is not accepted by this Server" (§3.2.2.2). v3.1.1 close without a CONNACK [MQTT-3.2.2-6]. `connect.go` already does this for an invalid will topic.

With the rewrite, the cost follows the filter's depth, so a cap on filters alone is enough. Topics and wills can stay unlimited.

Options:

1. **Cap the levels of a SUBSCRIBE filter only, on by default at 128, configurable, 0 for none.** Recommended. It is the smallest behaviour change that bounds the cost: per subscription from 19 ms to about 70 µs, so the 5 s publish timeout needs some 70,000 agreeing subscriptions instead of 300. PUBLISH and will topics keep the spec's "no limit", and no stored retained message becomes impossible to clear. Filters stored before the upgrade stay until their session ends.
2. **The same setting, off by default.** No client that works today is refused. The attack stays open unless the operator turns it on.
3. **Cap topics, filters and will topics** (what EMQX and Mosquitto do). More than the rewrite needs. A retained message stored on a deeper topic before the upgrade could then only be cleared in SQL.
4. **No cap.** HiveMQ's position and the spec's sentence. The remaining cost then needs another bound, such as a limit on subscriptions per client, which does not exist.

Whatever is chosen, the janitor's will retry should not run without a time limit. That belongs with #69's item on one slow job holding up the others.
