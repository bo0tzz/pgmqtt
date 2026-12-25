package config

import (
	"errors"
	"fmt"
	"math"
	"os"
	"regexp"
	"strconv"
	"strings"
	"time"
)

type Config struct {
	DatabaseURL  string
	TCPAddr      string
	WSAddr       string
	PodName      string
	PodNamespace string // K8s namespace this Pod runs in (Downward API).
	// Used as the LeaderElectionNamespace for the operator's
	// controller-runtime Lease. Empty falls back to the in-cluster
	// auto-detect path; explicit-via-env is needed when running
	// outside a cluster against a dev kubeconfig.

	// AllowAnonymous accepts CONNECT without username/password. Off by default.
	AllowAnonymous bool

	// Operator wire-details for auto-generated User Secrets. A port of 0
	// means "this listener is disabled": the operator leaves that port and
	// its URI out of the Secrets instead of advertising a closed port.
	ServiceHost string
	ServicePort int
	WSPort      int

	// TLSHost names an endpoint that terminates TLS in front of the broker
	// (the broker itself does not). When set, generated Secrets also carry
	// tls-host, plus tls-port / mqtts-uri for TLSPort and wss-port /
	// wss-uri for WSSPort. As above, a port of 0 leaves its keys out.
	TLSHost string
	TLSPort int
	WSSPort int

	// LeaderElectionID is the name of the operator's Lease. Releases that
	// share a namespace need different IDs; with the same one only a single
	// release's operator ever reconciles.
	LeaderElectionID string

	// WatchNamespaces limits the operator to User objects, and the Secrets
	// next to them, in the listed namespaces. Empty means all namespaces.
	WatchNamespaces []string

	// V5 server policy. All advertised to clients in CONNACK; the v5 codec
	// + per-conn handlers enforce the values during the session.
	//   ReceiveMaximum     — cap on un-ACKed inbound QoS>0 PUBLISHes per conn.
	//                        0 disables advertising (server picks).
	//   KeepaliveMax       — server cap on the negotiated keepalive interval.
	//
	// We intentionally do NOT expose a knob for `TopicAliasMaximum` because
	// the broker does not maintain an inbound topic-alias map — the value
	// advertised to clients is hardcoded to 0, which per [MQTT-3.3.2-12]
	// tells clients to never send a TopicAlias > 0. Outbound aliases
	// (server → client) are negotiated via the *client's*
	// TopicAliasMaximum in CONNECT and supported.
	V5ReceiveMaximum uint16
	V5KeepaliveMax   time.Duration

	// Bcrypt cost used by the User-CR reconciler when hashing passwords for
	// the broker's `users` table. 10 is bcrypt's library default.
	BcryptCost int

	// MaxQueuedDeliveriesPerClient bounds a client's queued deliveries,
	// counted separately for QoS 0 and QoS>0. A message for a client that
	// is at the cap in its class is not queued for it, and the client is
	// DISCONNECTed with reason 0x97 (Quota Exceeded). 0 disables the cap.
	MaxQueuedDeliveriesPerClient int

	// MaxConnections caps concurrent client connections this Pod will accept.
	// Above the cap a new connection is closed without a CONNACK, so the
	// client retries. 0 disables the cap.
	MaxConnections int

	// MaxInboundMsgsPerSec is the per-connection token-bucket rate for
	// inbound PUBLISH/SUBSCRIBE. Sustained over-rate triggers a DISCONNECT
	// 0x96 (Message Rate Too High). 0 disables the limit.
	MaxInboundMsgsPerSec int

	// MaxConnectsPerIPPerSec caps the per-source-IP CONNECT rate (and
	// burst). Over-rate connections are dropped pre-CONNACK with the
	// socket hard-closed (no CONNACK — sending one fans attackers' retries).
	// 0 disables the limit.
	//
	// MaxAuthFailuresPerIPPerMin caps the per-IP rate of bcrypt failures
	// before the IP enters a 60s "penalty box" — every CONNECT from
	// that IP is dropped pre-bcrypt for the cool-off window. Together
	// these mitigate the bcrypt-CPU DoS surface where an unauthenticated
	// attacker can pin cores by streaming bad-credential CONNECTs.
	// 0 disables the limit.
	MaxConnectsPerIPPerSec     int
	MaxAuthFailuresPerIPPerMin int

	// MaxPacketSize is the post-CONNECT cap on the inbound packet size
	// (bytes). The codec applies a hardcoded 1 MiB cap before CONNECT to
	// bound DoS allocations from unauthenticated peers; once CONNECT lands
	// the cap is raised to min(client_max_packet_size_v5, MaxPacketSize).
	// 0 means "no override" — the codec falls back to the absolute upper
	// bound (256 MiB) which is rarely what operators want. Default 16 MiB.
	MaxPacketSize int

	// MaxFilterLevels caps the levels of a SUBSCRIBE topic filter; a filter
	// over it is refused in the SUBACK. Matching a publish against a filter
	// costs time in proportion to the levels the two share, and nothing
	// limits how many subscriptions a client holds. 0 means no cap.
	MaxFilterLevels int

	// MetricsAddr is the bind address for the Prometheus /metrics endpoint.
	// Empty disables metrics serving entirely.
	MetricsAddr string

	// PGStatementTimeout bounds individual SQL statements on connections
	// from the broker's pgxpool. Wedged Postgres (network blip, replica
	// catch-up, lock storm) would otherwise hang publisher dispatch
	// indefinitely — keepalive only re-arms between dispatch iterations,
	// so a stuck COMMIT bypasses it. 0 disables the timeout (matches PG
	// default). The dedicated listener connection does not currently
	// take this setting; LISTEN's WaitForNotification has no statement
	// to time out anyway.
	PGStatementTimeout time.Duration

	// LogFormat selects the slog handler emitted on stderr. "text" (default)
	// is human-readable; "json" emits one JSON object per line which log
	// aggregation systems (Loki, Elasticsearch, Datadog, …) parse without
	// a dedicated text-format extractor. Anything else is rejected.
	LogFormat string

	// WSAllowedOrigins restricts the Origin header on websocket upgrades.
	// Empty (default) allows any origin — matches the historical behavior
	// and is fine for the typical "broker behind an L4/L7 terminator" shape
	// where browsers can't reach the broker directly. When operators want
	// to mitigate cross-site WebSocket hijacking on a publicly-reachable
	// /mqtt endpoint, set a comma-separated list of allowed Origin values
	// (exact match, no globbing).
	WSAllowedOrigins []string

	// JanitorInterval is the base tick frequency (the GCD of stratified
	// per-job intervals). 1s default. fire_due_wills runs at this cadence
	// (Paho v5 test_will_delay asserts will-fire within 1s of WillDelay-
	// Interval); cleanup jobs run on stratified 5s/10s/30s cadences
	// internally, so idle DB churn is ~5× lower than naive "every-job-
	// every-tick". 0 leaves the janitor's own default (1s).
	JanitorInterval time.Duration

	// SlowStageLogMs gates a structured WARN log whenever any connect/
	// publish/delivery/pgx-acquire stage observation exceeds this many ms. The
	// histograms already capture the distribution; this surfaces the
	// specific events behind a p99 spike so operators can correlate a
	// slow observation with what was happening (which message, which
	// client, what stage). 0 disables (default).
	SlowStageLogMs int
}

func FromEnv() (*Config, error) {
	var ints intReader
	receiveMaximum := ints.get("PGMQTT_RECEIVE_MAXIMUM", 100)
	maxFilterLevels, err := getenvInt("PGMQTT_MAX_FILTER_LEVELS", 128)
	if err != nil {
		return nil, err
	}
	if maxFilterLevels < 0 {
		return nil, fmt.Errorf("PGMQTT_MAX_FILTER_LEVELS must be >= 0, got %d (use 0 to disable)", maxFilterLevels)
	}
	allowAnonymous, err := getenvBool("PGMQTT_ALLOW_ANONYMOUS")
	if err != nil {
		return nil, err
	}
	// Keep Alive is a two-byte integer on the wire.
	keepaliveMax, err := getenvDuration("PGMQTT_KEEPALIVE_MAX_SEC", 60, 65535, time.Second)
	if err != nil {
		return nil, err
	}
	// Postgres takes statement_timeout as an int of milliseconds.
	pgStatementTimeout, err := getenvDuration("PGMQTT_PG_STATEMENT_TIMEOUT_MS", 30000, math.MaxInt32, time.Millisecond)
	if err != nil {
		return nil, err
	}
	janitorInterval, err := getenvDuration("PGMQTT_JANITOR_INTERVAL_MS", 1000, math.MaxInt32, time.Millisecond)
	if err != nil {
		return nil, err
	}
	c := &Config{
		DatabaseURL: os.Getenv("PGMQTT_DATABASE_URL"),
		TCPAddr:     getenv("PGMQTT_TCP_ADDR", ":1883"),
		WSAddr:      getenv("PGMQTT_WS_ADDR", ":8083"),
		PodName:      os.Getenv("POD_NAME"),
		PodNamespace: os.Getenv("POD_NAMESPACE"),
		ServiceHost:    os.Getenv("PGMQTT_SERVICE_HOST"),
		ServicePort:    ints.get("PGMQTT_SERVICE_PORT", 1883),
		WSPort:         ints.get("PGMQTT_SERVICE_WS_PORT", 8083),
		TLSHost:        os.Getenv("PGMQTT_TLS_HOST"),
		TLSPort:        ints.get("PGMQTT_TLS_PORT", 8883),
		WSSPort:        ints.get("PGMQTT_WSS_PORT", 0),
		AllowAnonymous: allowAnonymous,

		LeaderElectionID: getenvDefaultEmpty("PGMQTT_LEADER_ELECTION_ID", DefaultLeaderElectionID),
		WatchNamespaces:  splitTrimmed(os.Getenv("PGMQTT_WATCH_NAMESPACES"), ","),

		V5ReceiveMaximum:             uint16(receiveMaximum),
		V5KeepaliveMax:               keepaliveMax,
		BcryptCost:                   ints.get("PGMQTT_BCRYPT_COST", 10),
		MaxQueuedDeliveriesPerClient: ints.get("PGMQTT_MAX_QUEUED_DELIVERIES_PER_CLIENT", 10000),
		MaxConnections:               ints.get("PGMQTT_MAX_CONNECTIONS", 5000),
		MaxInboundMsgsPerSec:         ints.get("PGMQTT_MAX_INBOUND_MSGS_PER_SEC", 1000),
		MaxConnectsPerIPPerSec:     ints.get("PGMQTT_MAX_CONNECTS_PER_IP_PER_SEC", 5),
		MaxAuthFailuresPerIPPerMin: ints.get("PGMQTT_MAX_AUTH_FAILURES_PER_IP_PER_MIN", 30),
		MaxPacketSize:                ints.get("PGMQTT_MAX_PACKET_SIZE", 16*1024*1024),
		MaxFilterLevels:              maxFilterLevels,
		MetricsAddr:                  getenv("PGMQTT_METRICS_ADDR", ":9090"),
		PGStatementTimeout:           pgStatementTimeout,
		LogFormat:                    getenvDefaultEmpty("PGMQTT_LOG_FORMAT", "text"),
		WSAllowedOrigins:             splitTrimmed(os.Getenv("PGMQTT_WS_ALLOWED_ORIGINS"), ","),
		JanitorInterval:              janitorInterval,
		SlowStageLogMs:               ints.get("PGMQTT_SLOW_STAGE_LOG_MS", 0),
	}
	if ints.err != nil {
		return nil, ints.err
	}
	if c.DatabaseURL == "" {
		return nil, errors.New("PGMQTT_DATABASE_URL is required")
	}
	if c.TCPAddr == "" && c.WSAddr == "" {
		return nil, fmt.Errorf("at least one of PGMQTT_TCP_ADDR or PGMQTT_WS_ADDR must be set")
	}
	if receiveMaximum < 1 || receiveMaximum > 65535 {
		// A uint16 conversion would wrap 65536 to 0 and 70000 to 4464.
		return nil, fmt.Errorf("PGMQTT_RECEIVE_MAXIMUM must be in [1, 65535]")
	}
	if c.V5KeepaliveMax <= 0 {
		return nil, fmt.Errorf("PGMQTT_KEEPALIVE_MAX_SEC must be > 0")
	}
	if c.BcryptCost < 4 || c.BcryptCost > 31 {
		return nil, fmt.Errorf("PGMQTT_BCRYPT_COST must be between 4 and 31")
	}
	// mqtt_publish takes the cap as a Postgres int; a larger value would
	// fail every PUBLISH.
	if c.MaxQueuedDeliveriesPerClient > math.MaxInt32 {
		return nil, fmt.Errorf("PGMQTT_MAX_QUEUED_DELIVERIES_PER_CLIENT is too large: got %d, the most is %d",
			c.MaxQueuedDeliveriesPerClient, math.MaxInt32)
	}
	if c.MaxPacketSize < 0 || c.MaxPacketSize > 268435455 {
		return nil, fmt.Errorf("PGMQTT_MAX_PACKET_SIZE must be in [0, 268435455], got %d (use 0 to disable)", c.MaxPacketSize)
	}
	for _, l := range []struct {
		key string
		val int
	}{
		{"PGMQTT_MAX_CONNECTIONS", c.MaxConnections},
		{"PGMQTT_MAX_INBOUND_MSGS_PER_SEC", c.MaxInboundMsgsPerSec},
		{"PGMQTT_MAX_QUEUED_DELIVERIES_PER_CLIENT", c.MaxQueuedDeliveriesPerClient},
		{"PGMQTT_MAX_CONNECTS_PER_IP_PER_SEC", c.MaxConnectsPerIPPerSec},
		{"PGMQTT_MAX_AUTH_FAILURES_PER_IP_PER_MIN", c.MaxAuthFailuresPerIPPerMin},
		{"PGMQTT_SLOW_STAGE_LOG_MS", c.SlowStageLogMs},
	} {
		if l.val < 0 {
			return nil, fmt.Errorf("%s must be >= 0, got %d (use 0 to disable)", l.key, l.val)
		}
	}
	switch c.LogFormat {
	case "text", "json":
	default:
		return nil, fmt.Errorf("PGMQTT_LOG_FORMAT must be \"text\" or \"json\", got %q", c.LogFormat)
	}
	for _, p := range []struct {
		key string
		val int
	}{
		{"PGMQTT_SERVICE_PORT", c.ServicePort},
		{"PGMQTT_SERVICE_WS_PORT", c.WSPort},
		{"PGMQTT_TLS_PORT", c.TLSPort},
		{"PGMQTT_WSS_PORT", c.WSSPort},
	} {
		if p.val < 0 || p.val > 65535 {
			return nil, fmt.Errorf("%s must be in [0, 65535] (0 = not advertised), got %d", p.key, p.val)
		}
	}
	// The ID becomes a Lease name and the namespaces are used in API paths;
	// a value the API server rejects would otherwise only show up as a
	// retry loop in the operator's logs.
	if len(c.LeaderElectionID) > 253 || !dnsSubdomainRE.MatchString(c.LeaderElectionID) {
		return nil, fmt.Errorf("PGMQTT_LEADER_ELECTION_ID must be a DNS subdomain name, got %q", c.LeaderElectionID)
	}
	for _, ns := range c.WatchNamespaces {
		if len(ns) > 63 || !dnsLabelRE.MatchString(ns) {
			return nil, fmt.Errorf("PGMQTT_WATCH_NAMESPACES: %q is not a valid namespace name", ns)
		}
	}
	return c, nil
}

// DefaultLeaderElectionID is the Lease name the operator used before it was
// configurable.
const DefaultLeaderElectionID = "pgmqtt-operator"

var (
	dnsLabelRE     = regexp.MustCompile(`^[a-z0-9]([-a-z0-9]*[a-z0-9])?$`)
	dnsSubdomainRE = regexp.MustCompile(`^[a-z0-9]([-a-z0-9]*[a-z0-9])?(\.[a-z0-9]([-a-z0-9]*[a-z0-9])?)*$`)
)

// getenv returns the env value if set (including empty string) — only
// substitutes the default when the variable is unset. Empty string means "I
// explicitly want this listener disabled".
func getenv(key, def string) string {
	if v, ok := os.LookupEnv(key); ok {
		return v
	}
	return def
}

// getenvDefaultEmpty is like getenv but also substitutes the default when
// the variable is set to the empty string. Use this for knobs where empty
// is meaningless (e.g. log format) and the only sane interpretation is
// "fall back to default", as opposed to listener addresses where empty has
// the explicit meaning "disable this listener".
func getenvDefaultEmpty(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}

// splitTrimmed splits s on sep and returns non-empty trimmed parts.
// Returns nil for empty input so callers see a clean "unconfigured" sentinel.
func splitTrimmed(s, sep string) []string {
	if s == "" {
		return nil
	}
	parts := strings.Split(s, sep)
	out := parts[:0]
	for _, p := range parts {
		p = strings.TrimSpace(p)
		if p != "" {
			out = append(out, p)
		}
	}
	if len(out) == 0 {
		return nil
	}
	return out
}

// getenvBool takes exactly "true" and "false"; unset or empty is false.
// It is narrower than strconv.ParseBool on purpose: "1" or "TRUE" has always
// meant false here, and must not start to mean true.
func getenvBool(key string) (bool, error) {
	switch v := os.Getenv(key); v {
	case "", "false":
		return false, nil
	case "true":
		return true, nil
	default:
		return false, fmt.Errorf("%s must be \"true\" or \"false\", got %q", key, v)
	}
}

// getenvDuration reads an integer count of unit. It refuses a negative
// count, which could wrap to a positive time.Duration, and a count over
// max, which must be small enough that max*unit fits a time.Duration.
func getenvDuration(key string, def, max int, unit time.Duration) (time.Duration, error) {
	n, err := getenvInt(key, def)
	if err != nil {
		return 0, err
	}
	if n < 0 {
		return 0, fmt.Errorf("%s must be >= 0, got %d", key, n)
	}
	if n > max {
		return 0, fmt.Errorf("%s is too large: got %d, the most is %d", key, n, max)
	}
	return time.Duration(n) * unit, nil
}

// getenvInt returns def for a variable that is unset or empty, and an
// error for one that is set to anything strconv.Atoi does not take. Running
// on the default after a typo, or after Helm printed a large number as
// "1.6777216e+07", would leave a limit quietly at a value nobody chose.
func getenvInt(key string, def int) (int, error) {
	v := os.Getenv(key)
	if v == "" {
		return def, nil
	}
	n, err := strconv.Atoi(v)
	if err != nil {
		return 0, fmt.Errorf("%s must be an integer, got %q", key, v)
	}
	return n, nil
}

// intReader lets FromEnv read its integers inside one struct literal; err
// is the first variable that did not parse.
type intReader struct{ err error }

func (r *intReader) get(key string, def int) int {
	n, err := getenvInt(key, def)
	if err != nil && r.err == nil {
		r.err = err
	}
	return n
}
