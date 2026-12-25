# pgmqtt

A stateless MQTT 3.1.1 + 5 broker that uses Postgres as the only
coordination substrate. Run N replicas behind one Kubernetes Service;
killing any Pod is safe — no Raft, no gossip, no embedded KV.

## Why?

Mosquitto loses everything when its Pod restarts. EMQX/VerneMQ ship
their own clustering, persistence, and ops surface. `pgmqtt` picks a
different trade: every concern that needs durability or fanout goes
through a Postgres you almost certainly already run. Each broker Pod
holds only TCP sockets, a per-Pod `client_id → *Conn` map, a
`pgxpool`, and one dedicated `*pgx.Conn` for `LISTEN` +
`pg_advisory_lock`. Cross-Pod fanout is `pg_notify`. There is no
singleton leader.

When a Pod shuts down (a rollout, a drain), it closes its clients'
connections and, as MQTT requires for a connection the server closes,
publishes their wills. A v5 client that should not show as offline
across a rollout sets a Will Delay Interval; reconnecting within it
cancels the will.

A Pod that dies without shutting down (a crash, a lost node) cannot do
that. Its clients reconnect to another Pod through the Service, and the
surviving Pods notice the dead broker by its released advisory lock and
reap it about 30–35 s after the release. Only then are the wills of
its clients that have not reconnected published. The wait is
deliberate: a Postgres restart frees every broker's lock for a few
seconds, and that must not look like every broker dying. The other side
of it: a broker that cannot take its own lock back within 20 s exits,
so a Postgres outage longer than that restarts every broker Pod.
Neither figure is configurable. A broker that starts while Postgres is
away does not wait for it: it exits, and Kubernetes restarts it.

A client that sends DISCONNECT discards its will (a v5 client can ask
for it to be published instead, with reason code 0x04), and a v5 client may
change its Session Expiry Interval there. The broker writes both to
Postgres when it records the end of the session. If Postgres is
unreachable at that moment, the broker keeps what the client asked for
in memory and records it when Postgres is back (it retries every 5 s,
and when the same client reconnects to it). It also keeps it for two
minutes after it was recorded, in case a failover loses that
transaction. Two cases are not covered, because the DISCONNECT then
exists only in the memory of a broker that can no longer act on it:

- The broker dies, or exits because Postgres was away for more than
  20 s, before it recorded the end. A surviving or restarted Pod ends
  the session from its row: the discarded will is published, and the
  expiry from CONNECT applies.
- The client reconnects to another Pod before its old Pod recorded the
  end. The other Pod takes over the session as the row describes it: a
  session that the DISCONNECT ended can be resumed.

A will that cannot be published is kept, for as long as it takes,
unless its client reconnects first. If Postgres refuses the will when
its session ends, the session still ends on time (ownership released,
expiry applied, and a session that ends with its connection or has
expired loses its subscriptions and queued messages), and the will
stays in the session row. The brokers retry it within a second of the
first failure and then at intervals that double, up to a minute, with
no limit on its age. A reconnect of the same client id is the one
exception: the CONNECT tries the old will once more, and if that fails
too the will is dropped, because the new connection's will takes its
place (`pgmqtt_wills_dropped_at_connect_total`). Each
failed attempt is logged and counted in
`pgmqtt_will_publish_failed_total`. `pgmqtt_wills_overdue` is the number
of wills that became due more than 30 s ago and are still unpublished;
every Pod reports the same figure. It should be 0. Alert on it:

```yaml
- alert: PgmqttWillsOverdue
  expr: max(pgmqtt_wills_overdue) > 0
  for: 5m
```

A Postgres outage can raise it for as long as the outage lasts. If it
stays up while publishing otherwise works, one will fails every time it
is tried; the log line `will could not be published` names the client
and the error.

Conformance, measured with the Eclipse Paho interoperability suite
(`scripts/paho-conformance.py` runs both protocol versions): v3.1.1
9/10, v5 23–25 of 27. `test_subscribe_failure` (both versions) and
`test_shared_subscriptions` always fail, because pgmqtt has no ACLs and
no shared subscriptions. Two more v5 tests, `test_request_response` and
`test_subscribe_options`, publish without waiting for their own
subscribe to be acknowledged; they fail in most single-broker runs
(23/27) and usually pass against a multi-broker cluster (25/27).

## Quick start (Kubernetes)

You need Postgres reachable from your cluster. pgmqtt is developed and
tested against Postgres 18 only; nothing verifies an older version.
The chart needs Kubernetes 1.30 or newer (it uses the native preStop
`sleep`) and refuses to install on anything older.

```bash
kubectl create namespace mqtt
kubectl -n mqtt create secret generic pgmqtt-db \
    --from-literal=uri='postgres://pgmqtt:secret@postgres.default.svc:5432/pgmqtt?sslmode=disable'

helm install pgmqtt deploy/helm/pgmqtt \
    --namespace mqtt \
    --set database.existingSecret=pgmqtt-db \
    --set replicaCount=2

# Provision a user via CR; the operator generates a credentials Secret.
kubectl apply -f - <<'YAML'
apiVersion: pgmqtt.io/v1alpha1
kind: User
metadata:
  name: homeassistant
  namespace: mqtt
YAML

kubectl -n mqtt get secret homeassistant-mqtt-credentials \
    -o jsonpath='{.data.uri}' | base64 -d
```

A User's MQTT username is `spec.username`, or its name if that is
unset. Usernames are global to the broker, but Users are namespaced, so
each username belongs to the first User that claims it. Another User
asking for the same one stays `Ready=False` with reason
`UsernameConflict`, naming the owner, and gets no Secret. A password
can never be empty: a User whose own Secret has an empty password is
refused, and the broker rejects an empty password at CONNECT.

For TLS, front the broker with an L4 terminator (HAProxy, ingress-nginx
`tcp-services`, etc.) for `mqtts://1883` and any HTTPS proxy for
`wss://8083/mqtt`. The broker itself does not terminate TLS. Set
`operator.tls.host` (and `operator.tls.port` / `operator.tls.wssPort`)
to have the generated credentials Secrets carry the TLS endpoint too.

The broker does not speak the PROXY protocol, so behind a terminator,
a proxy or SNAT every client reaches it from the same address, and the
per-address limits apply to all of them together. Connects from one
address are capped at `limits.maxConnectsPerIPPerSec` (default 5 a
second), and once an address passes `limits.maxAuthFailuresPerIPPerMin`
failed logins (default 30 a minute) every connection from it is dropped
for 60 s: one client with a wrong password locks out all the others.
The broker logs a warning when an address is locked out. In that setup
raise both limits, or set them to 0 to turn them off.

## Quick start (local)

```bash
docker run --rm -d --name pgmqtt-pg -p 5432:5432 \
    -e POSTGRES_USER=pgmqtt -e POSTGRES_PASSWORD=pgmqtt \
    -e POSTGRES_DB=pgmqtt postgres:18-alpine

export PGMQTT_DATABASE_URL='postgres://pgmqtt:pgmqtt@localhost:5432/pgmqtt?sslmode=disable'
go run ./cmd/pgmqttd
```

## Configuration

Most knobs have sensible defaults. The ones you may want to set:

| Env var | Default | Purpose |
| - | - | - |
| `PGMQTT_DATABASE_URL` | (required) | Postgres connection URL |
| `PGMQTT_TCP_ADDR` | `:1883` | MQTT-over-TCP listener |
| `PGMQTT_WS_ADDR` | `:8083` | MQTT-over-WS listener |
| `PGMQTT_METRICS_ADDR` | `:9090` | Prometheus `/metrics` and the health endpoints. The broker exits if it cannot listen here; empty turns them off |
| `PGMQTT_LOG_LEVEL` | `info` | `debug` / `info` / `warn` / `error` |
| `PGMQTT_LOG_FORMAT` | `text` | `text` or `json` |
| `PGMQTT_BCRYPT_COST` | `10` | Auth bcrypt cost (4–31) |
| `PGMQTT_MAX_CONNECTIONS` | `5000` | Per-Pod connection cap. Past it, new connections are closed without a CONNACK, so clients retry |
| `PGMQTT_MAX_QUEUED_DELIVERIES_PER_CLIENT` | `10000` | Undelivered messages one client may have queued, counted separately for QoS 0 and QoS 1/2. A client over either is disconnected with reason 0x97. At most 2147483647 |
| `PGMQTT_MAX_FILTER_LEVELS` | `128` | Most levels a SUBSCRIBE topic filter may have. A filter with more is refused in the SUBACK (0x8F on MQTT 5, 0x80 on 3.1.1); 0 means no cap |
| `PGMQTT_MAX_CONNECTS_PER_IP_PER_SEC` | `5` | Connects per source address; 0 turns it off. See the proxy note above |
| `PGMQTT_MAX_AUTH_FAILURES_PER_IP_PER_MIN` | `30` | Failed logins per source address before it is locked out for 60 s; 0 turns it off |
| `PGMQTT_WATCH_NAMESPACES` | (all) | Comma-separated namespaces whose Users the operator reconciles |
| `PGMQTT_LEADER_ELECTION_ID` | `pgmqtt-operator` | Lease the operator's Pods elect a leader on; the chart sets one per release |
| `PGMQTT_TLS_HOST` | (unset) | TLS endpoint to advertise in generated Secrets (`tls-host`, `mqtts-uri`, `wss-uri`) |
| `PGMQTT_TLS_PORT` / `PGMQTT_WSS_PORT` | `8883` / `0` | Ports for those keys; a WSS port of 0 leaves `wss-uri` out |

A numeric setting that is not an integer in its range stops the broker
at startup, and the error names the variable. An empty value counts as
unset. A limit that can be turned off takes 0 for that; a negative
value is refused.

The full list is in `internal/config/config.go`; chart values are
documented inline in `deploy/helm/pgmqtt/values.yaml`.

### NetworkPolicy

`networkPolicy.enabled=true` restricts the broker Pods. Egress is set
per destination under `networkPolicy.egress`:

| Value | Allows | Default |
| - | - | - |
| `dns` | Port 53 to these peers | Pods labelled `k8s-app: kube-dns`; an empty list allows any destination |
| `postgres`, `postgresPort` | The Postgres port to these peers | Any destination on 5432 |
| `kubernetesAPI` | TCP 443 and 6443 to these peers | API server Pods by label, and all of `kube-system` |
| `extra` | Whole egress rules of your own | None |

Most network plugins do not match host-network Pods by selector. With
NodeLocal DNSCache, or an API server on the host network, set `dns` or
`kubernetesAPI` to an `ipBlock`.

## Upgrading

A broker applies its migrations when it starts, so a rolling upgrade
has old and new Pods on the new schema for a while. Usually that is
safe. One migration is not:

**`0023_topic_hash_keys`** (new in 0.4.0) keys
`subscriptions` and `retained` on a SHA-256 of the filter or topic
(`filter_hash`, `topic_hash`, stored generated columns) instead of its
text, so that topics of any length MQTT allows can be stored.

- **During the rollout**, a Pod of the previous version fails every
  SUBSCRIBE that stores a subscription and every retained PUBLISH with
  a payload, and closes that connection. Clients that reconnect to a
  new Pod work. An old Pod cannot publish a retained will with a
  payload either. Such a will stays pending and a new Pod publishes it
  after the old one is gone, but only if the client has not reconnected
  first: a reconnect replaces the will, and subscribers never see the
  one that was owed. This lasts from the moment the first new Pod has
  started until the last old Pod is gone. To avoid it, scale the
  Deployment to zero before you upgrade.
- The migration takes an exclusive lock on both tables and rewrites
  them. That takes about as long as copying the two tables, plus the
  wait for the lock. A broker migrates before it listens, so with
  large tables raise the chart's `probes.startup` budget (150 s by
  default) first, or the Pod is killed and the migration starts over.
- **Rolling back** to the previous version needs the old keys put back
  by hand, with all brokers stopped. It fails if a topic or filter
  that is too long for the old keys has been stored since; delete
  those rows first.

  ```sql
  BEGIN;
  ALTER TABLE retained DROP CONSTRAINT retained_pkey, DROP COLUMN topic_hash,
      ADD PRIMARY KEY (topic);
  ALTER TABLE subscriptions DROP CONSTRAINT subscriptions_pkey, DROP COLUMN filter_hash,
      ADD PRIMARY KEY (client_id, topic_filter);
  DROP FUNCTION mqtt_topic_hash(text);
  DELETE FROM schema_migrations WHERE version = '0023_topic_hash_keys';
  COMMIT;
  ```
- **Logical replication.** The primary key, which is the replica
  identity, is now a generated column, and Postgres rejects every
  UPDATE and DELETE on a published table whose replica identity is not
  published. If a publication covers either table, change it **before**
  you upgrade, or the new brokers fail too (Postgres 18):

  ```sql
  ALTER PUBLICATION <name> SET (publish_generated_columns = stored);
  ```

  A publication with a column list for either table also has to list
  the new column, which exists only after the migration. Add it
  (`topic_hash`, `filter_hash`) before you let clients connect again.
  Logical replication does not carry the migration to a subscriber;
  keeping its tables compatible with the new stream is up to you.

## Development

```bash
go test ./...                       # full suite; DB tests need Docker and skip without it
make validate TIER=tier1            # vet + full suite under -race + helm checks
make validate TIER=tier2 PAHO=...   # adds Paho v3+v5 conformance against one broker
make validate TIER=tier3 PAHO=...   # adds a kind cluster: multi-broker Paho, helm test, soak
```

`PAHO` is a checkout of
[paho.mqtt.testing](https://github.com/eclipse-paho/paho.mqtt.testing);
`scripts/fetch-paho.sh <dir>` fetches the commit CI runs.
Every tier needs Docker and fails without it. Timings and what each
tier catches are in
[`scripts/validate-timings.md`](scripts/validate-timings.md).

For agents working in this repo (parallel-worktree pattern, common
pitfalls, validation tier model), see [`AGENTS.md`](AGENTS.md).

## License

MIT.
