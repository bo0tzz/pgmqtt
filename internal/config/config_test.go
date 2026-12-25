package config

import (
	"os"
	"reflect"
	"strconv"
	"strings"
	"testing"
	"time"
)

// TestFromEnvDefaults asserts the v5/bcrypt knobs default correctly when no
// env vars are set.
func TestFromEnvDefaults(t *testing.T) {
	t.Setenv("PGMQTT_DATABASE_URL", "postgres://x")
	c, err := FromEnv()
	if err != nil {
		t.Fatalf("FromEnv: %v", err)
	}
	if c.V5ReceiveMaximum != 100 {
		t.Errorf("V5ReceiveMaximum default: got %d want 100", c.V5ReceiveMaximum)
	}
	if c.V5KeepaliveMax != 60*time.Second {
		t.Errorf("V5KeepaliveMax default: got %v want 60s", c.V5KeepaliveMax)
	}
	if c.BcryptCost != 10 {
		t.Errorf("BcryptCost default: got %d want 10", c.BcryptCost)
	}
}

// TestFromEnvOverrides verifies env-var overrides land on the Config struct.
func TestFromEnvOverrides(t *testing.T) {
	t.Setenv("PGMQTT_DATABASE_URL", "postgres://x")
	t.Setenv("PGMQTT_RECEIVE_MAXIMUM", "256")
	t.Setenv("PGMQTT_KEEPALIVE_MAX_SEC", "120")
	t.Setenv("PGMQTT_BCRYPT_COST", "12")

	c, err := FromEnv()
	if err != nil {
		t.Fatalf("FromEnv: %v", err)
	}
	if c.V5ReceiveMaximum != 256 {
		t.Errorf("V5ReceiveMaximum: got %d want 256", c.V5ReceiveMaximum)
	}
	if c.V5KeepaliveMax != 120*time.Second {
		t.Errorf("V5KeepaliveMax: got %v want 120s", c.V5KeepaliveMax)
	}
	if c.BcryptCost != 12 {
		t.Errorf("BcryptCost: got %d want 12", c.BcryptCost)
	}
}

// TestFromEnvBcryptOutOfRange rejects nonsensical bcrypt costs.
func TestFromEnvBcryptOutOfRange(t *testing.T) {
	t.Setenv("PGMQTT_DATABASE_URL", "postgres://x")
	t.Setenv("PGMQTT_BCRYPT_COST", "32")
	if _, err := FromEnv(); err == nil {
		t.Fatal("expected error for bcrypt cost 32")
	}
	t.Setenv("PGMQTT_BCRYPT_COST", "3")
	if _, err := FromEnv(); err == nil {
		t.Fatal("expected error for bcrypt cost 3")
	}
}

func TestFromEnvOperatorDefaults(t *testing.T) {
	t.Setenv("PGMQTT_DATABASE_URL", "postgres://x")
	c, err := FromEnv()
	if err != nil {
		t.Fatalf("FromEnv: %v", err)
	}
	if c.ServicePort != 1883 || c.WSPort != 8083 {
		t.Errorf("service ports: got %d/%d want 1883/8083", c.ServicePort, c.WSPort)
	}
	if c.TLSHost != "" || c.TLSPort != 8883 || c.WSSPort != 0 {
		t.Errorf("TLS defaults: got host=%q port=%d wss=%d", c.TLSHost, c.TLSPort, c.WSSPort)
	}
	if c.LeaderElectionID != "pgmqtt-operator" {
		t.Errorf("LeaderElectionID default: got %q want the pre-existing hard-coded value", c.LeaderElectionID)
	}
	if c.WatchNamespaces != nil {
		t.Errorf("WatchNamespaces default: got %v want nil (all namespaces)", c.WatchNamespaces)
	}
}

func TestFromEnvOperatorOverrides(t *testing.T) {
	t.Setenv("PGMQTT_DATABASE_URL", "postgres://x")
	t.Setenv("PGMQTT_SERVICE_PORT", "0")
	t.Setenv("PGMQTT_SERVICE_WS_PORT", "0")
	t.Setenv("PGMQTT_TLS_HOST", "mqtt.example.com")
	t.Setenv("PGMQTT_TLS_PORT", "8884")
	t.Setenv("PGMQTT_WSS_PORT", "443")
	t.Setenv("PGMQTT_LEADER_ELECTION_ID", "release-a-pgmqtt")
	t.Setenv("PGMQTT_WATCH_NAMESPACES", "mqtt, apps ,")
	c, err := FromEnv()
	if err != nil {
		t.Fatalf("FromEnv: %v", err)
	}
	if c.ServicePort != 0 || c.WSPort != 0 {
		t.Errorf("a port of 0 must survive as 0 (listener disabled), got %d/%d", c.ServicePort, c.WSPort)
	}
	if c.TLSHost != "mqtt.example.com" || c.TLSPort != 8884 || c.WSSPort != 443 {
		t.Errorf("TLS: got host=%q port=%d wss=%d", c.TLSHost, c.TLSPort, c.WSSPort)
	}
	if c.LeaderElectionID != "release-a-pgmqtt" {
		t.Errorf("LeaderElectionID: got %q", c.LeaderElectionID)
	}
	if len(c.WatchNamespaces) != 2 || c.WatchNamespaces[0] != "mqtt" || c.WatchNamespaces[1] != "apps" {
		t.Errorf("WatchNamespaces: got %v want [mqtt apps]", c.WatchNamespaces)
	}
}

func TestFromEnvOperatorRejectsInvalid(t *testing.T) {
	for key, val := range map[string]string{
		"PGMQTT_SERVICE_PORT":       "-1",
		"PGMQTT_SERVICE_WS_PORT":    "65536",
		"PGMQTT_TLS_PORT":           "70000",
		"PGMQTT_WSS_PORT":           "-5",
		"PGMQTT_LEADER_ELECTION_ID": "Not_A_Lease_Name",
		"PGMQTT_WATCH_NAMESPACES":   "mqtt,Bad/Namespace",
	} {
		t.Run(key, func(t *testing.T) {
			t.Setenv("PGMQTT_DATABASE_URL", "postgres://x")
			t.Setenv(key, val)
			if _, err := FromEnv(); err == nil || !strings.Contains(err.Error(), key) {
				t.Fatalf("%s=%q: got %v, want an error naming the variable", key, val, err)
			}
		})
	}
}

// TestFromEnvLogFormat covers the slog-handler selector. Unset / empty must
// default to "text"; "text" and "json" are the only accepted values; any
// other string is rejected with an error so misconfigured aggregators fail
// fast instead of silently emitting the wrong format.
func TestFromEnvLogFormat(t *testing.T) {
	t.Run("default is text when unset", func(t *testing.T) {
		t.Setenv("PGMQTT_DATABASE_URL", "postgres://x")
		c, err := FromEnv()
		if err != nil {
			t.Fatalf("FromEnv: %v", err)
		}
		if c.LogFormat != "text" {
			t.Errorf("LogFormat default: got %q want \"text\"", c.LogFormat)
		}
	})
	t.Run("empty string defaults to text", func(t *testing.T) {
		t.Setenv("PGMQTT_DATABASE_URL", "postgres://x")
		t.Setenv("PGMQTT_LOG_FORMAT", "")
		c, err := FromEnv()
		if err != nil {
			t.Fatalf("FromEnv: %v", err)
		}
		if c.LogFormat != "text" {
			t.Errorf("LogFormat: got %q want \"text\"", c.LogFormat)
		}
	})
	t.Run("text accepted", func(t *testing.T) {
		t.Setenv("PGMQTT_DATABASE_URL", "postgres://x")
		t.Setenv("PGMQTT_LOG_FORMAT", "text")
		c, err := FromEnv()
		if err != nil {
			t.Fatalf("FromEnv: %v", err)
		}
		if c.LogFormat != "text" {
			t.Errorf("LogFormat: got %q want \"text\"", c.LogFormat)
		}
	})
	t.Run("json accepted", func(t *testing.T) {
		t.Setenv("PGMQTT_DATABASE_URL", "postgres://x")
		t.Setenv("PGMQTT_LOG_FORMAT", "json")
		c, err := FromEnv()
		if err != nil {
			t.Fatalf("FromEnv: %v", err)
		}
		if c.LogFormat != "json" {
			t.Errorf("LogFormat: got %q want \"json\"", c.LogFormat)
		}
	})
	t.Run("yaml rejected", func(t *testing.T) {
		t.Setenv("PGMQTT_DATABASE_URL", "postgres://x")
		t.Setenv("PGMQTT_LOG_FORMAT", "yaml")
		if _, err := FromEnv(); err == nil {
			t.Fatal("expected error for PGMQTT_LOG_FORMAT=yaml")
		}
	})
}

var integerVariables = []string{
	"PGMQTT_RECEIVE_MAXIMUM",
	"PGMQTT_KEEPALIVE_MAX_SEC",
	"PGMQTT_BCRYPT_COST",
	"PGMQTT_SERVICE_PORT",
	"PGMQTT_SERVICE_WS_PORT",
	"PGMQTT_TLS_PORT",
	"PGMQTT_WSS_PORT",
	"PGMQTT_MAX_QUEUED_DELIVERIES_PER_CLIENT",
	"PGMQTT_MAX_CONNECTIONS",
	"PGMQTT_MAX_INBOUND_MSGS_PER_SEC",
	"PGMQTT_MAX_CONNECTS_PER_IP_PER_SEC",
	"PGMQTT_MAX_AUTH_FAILURES_PER_IP_PER_MIN",
	"PGMQTT_MAX_PACKET_SIZE",
	"PGMQTT_MAX_FILTER_LEVELS",
	"PGMQTT_PG_STATEMENT_TIMEOUT_MS",
	"PGMQTT_JANITOR_INTERVAL_MS",
	"PGMQTT_SLOW_STAGE_LOG_MS",
}

// A value that does not parse used to be logged and replaced by the
// default, so a limit could sit at a value nobody chose. The second value
// is how Helm prints 16777216 when a template does not force an integer.
func TestIntegerVariablesRejectUnparsable(t *testing.T) {
	for _, key := range integerVariables {
		for _, value := range []string{"abc", "1.6777216e+07", "10 ", "0x10", "99999999999999999999"} {
			t.Run(key+"="+value, func(t *testing.T) {
				t.Setenv("PGMQTT_DATABASE_URL", "postgres://x")
				t.Setenv(key, value)
				_, err := FromEnv()
				if err == nil {
					t.Fatal("accepted")
				}
				for _, part := range []string{key, strconv.Quote(value)} {
					if !strings.Contains(err.Error(), part) {
						t.Errorf("error %q does not mention %s", err, part)
					}
				}
			})
		}
	}
}

func TestIntegerVariablesEmptyIsUnset(t *testing.T) {
	t.Setenv("PGMQTT_DATABASE_URL", "postgres://x")
	for _, key := range integerVariables {
		t.Setenv(key, "")
		os.Unsetenv(key)
	}
	want, err := FromEnv()
	if err != nil {
		t.Fatalf("FromEnv: %v", err)
	}
	for _, key := range integerVariables {
		t.Setenv(key, "")
	}
	got, err := FromEnv()
	if err != nil {
		t.Fatalf("FromEnv with every integer variable empty: %v", err)
	}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("empty variables changed the config:\n got %+v\nwant %+v", got, want)
	}
}

var limitsThatZeroDisables = []string{
	"PGMQTT_MAX_CONNECTIONS",
	"PGMQTT_MAX_INBOUND_MSGS_PER_SEC",
	"PGMQTT_MAX_QUEUED_DELIVERIES_PER_CLIENT",
	"PGMQTT_MAX_CONNECTS_PER_IP_PER_SEC",
	"PGMQTT_MAX_AUTH_FAILURES_PER_IP_PER_MIN",
	"PGMQTT_MAX_PACKET_SIZE",
	"PGMQTT_MAX_FILTER_LEVELS",
	"PGMQTT_SLOW_STAGE_LOG_MS",
}

// Three of these used to read a negative as "off", so there were two ways
// to disable a limit and a typo of a minus sign removed it.
func TestNegativeLimitsAreRejected(t *testing.T) {
	for _, key := range limitsThatZeroDisables {
		t.Run(key, func(t *testing.T) {
			t.Setenv("PGMQTT_DATABASE_URL", "postgres://x")
			t.Setenv(key, "-1")
			_, err := FromEnv()
			if err == nil {
				t.Fatal("accepted")
			}
			for _, part := range []string{key, "-1", "use 0 to disable"} {
				if !strings.Contains(err.Error(), part) {
					t.Errorf("error %q does not mention %q", err, part)
				}
			}
		})
	}
}

func TestZeroDisablesLimits(t *testing.T) {
	t.Setenv("PGMQTT_DATABASE_URL", "postgres://x")
	for _, key := range limitsThatZeroDisables {
		t.Setenv(key, "0")
	}
	c, err := FromEnv()
	if err != nil {
		t.Fatalf("FromEnv: %v", err)
	}
	if c.MaxConnections != 0 || c.MaxInboundMsgsPerSec != 0 || c.MaxQueuedDeliveriesPerClient != 0 ||
		c.MaxConnectsPerIPPerSec != 0 || c.MaxAuthFailuresPerIPPerMin != 0 || c.MaxPacketSize != 0 ||
		c.MaxFilterLevels != 0 || c.SlowStageLogMs != 0 {
		t.Errorf("a limit set to 0 is not 0: %+v", c)
	}
}

// A negative interval used to become the default of 1 s without a word.
func TestJanitorInterval(t *testing.T) {
	t.Setenv("PGMQTT_DATABASE_URL", "postgres://x")
	t.Setenv("PGMQTT_JANITOR_INTERVAL_MS", "-5")
	if _, err := FromEnv(); err == nil ||
		!strings.Contains(err.Error(), "PGMQTT_JANITOR_INTERVAL_MS") || !strings.Contains(err.Error(), "-5") {
		t.Errorf("PGMQTT_JANITOR_INTERVAL_MS=-5: got %v", err)
	}
	t.Setenv("PGMQTT_JANITOR_INTERVAL_MS", "0")
	if c, err := FromEnv(); err != nil || c.JanitorInterval != 0 {
		t.Errorf("PGMQTT_JANITOR_INTERVAL_MS=0: got %v, %v", c, err)
	}
}

func TestIntegerVariablesRejectOutOfRange(t *testing.T) {
	for _, tc := range []struct{ key, value string }{
		{"PGMQTT_RECEIVE_MAXIMUM", "0"},
		{"PGMQTT_RECEIVE_MAXIMUM", "-1"},
		{"PGMQTT_KEEPALIVE_MAX_SEC", "-1"},
		{"PGMQTT_BCRYPT_COST", "-1"},
		{"PGMQTT_SERVICE_PORT", "-1"},
		{"PGMQTT_SERVICE_WS_PORT", "65536"},
		{"PGMQTT_TLS_PORT", "65536"},
		{"PGMQTT_WSS_PORT", "-1"},
		{"PGMQTT_MAX_PACKET_SIZE", "268435456"},
		// The smallest int64 times a millisecond wraps to 0.
		{"PGMQTT_JANITOR_INTERVAL_MS", "-9223372036854775808"},
		{"PGMQTT_PG_STATEMENT_TIMEOUT_MS", "-9223372036854775808"},
		{"PGMQTT_KEEPALIVE_MAX_SEC", "-9223372036854775808"},
	} {
		t.Run(tc.key+"="+tc.value, func(t *testing.T) {
			t.Setenv("PGMQTT_DATABASE_URL", "postgres://x")
			t.Setenv(tc.key, tc.value)
			if _, err := FromEnv(); err == nil || !strings.Contains(err.Error(), tc.key) {
				t.Fatalf("got %v", err)
			}
		})
	}
}

// TestReceiveMaximumOutOfRangeIsRejected: the value used to be converted to
// uint16 unchecked, so 65536 became 0 and 70000 became 4464.
func TestReceiveMaximumOutOfRangeIsRejected(t *testing.T) {
	t.Setenv("PGMQTT_DATABASE_URL", "postgres://x/y")
	for _, v := range []string{"0", "65536", "70000"} {
		t.Setenv("PGMQTT_RECEIVE_MAXIMUM", v)
		if _, err := FromEnv(); err == nil {
			t.Errorf("PGMQTT_RECEIVE_MAXIMUM=%s accepted", v)
		}
	}
	t.Setenv("PGMQTT_RECEIVE_MAXIMUM", "65535")
	c, err := FromEnv()
	if err != nil || c.V5ReceiveMaximum != 65535 {
		t.Errorf("PGMQTT_RECEIVE_MAXIMUM=65535: %v, %v", c, err)
	}
}

func TestMaxFilterLevels(t *testing.T) {
	t.Setenv("PGMQTT_DATABASE_URL", "postgres://x/y")
	for v, want := range map[string]int{"": 128, "0": 0, "1": 1, "4096": 4096} {
		t.Setenv("PGMQTT_MAX_FILTER_LEVELS", v)
		c, err := FromEnv()
		if err != nil {
			t.Errorf("PGMQTT_MAX_FILTER_LEVELS=%q: %v", v, err)
			continue
		}
		if c.MaxFilterLevels != want {
			t.Errorf("PGMQTT_MAX_FILTER_LEVELS=%q: got %d want %d", v, c.MaxFilterLevels, want)
		}
	}
}

// A cap that silently fell back to its default, or to none, would only show
// up as SUBSCRIBEs refused or not refused.
func TestMaxFilterLevelsRejectsBadValues(t *testing.T) {
	t.Setenv("PGMQTT_DATABASE_URL", "postgres://x/y")
	for _, v := range []string{"-1", "abc", "1.28e+02", "128 ", "12x"} {
		t.Setenv("PGMQTT_MAX_FILTER_LEVELS", v)
		_, err := FromEnv()
		if err == nil {
			t.Errorf("PGMQTT_MAX_FILTER_LEVELS=%q accepted", v)
		} else if !strings.Contains(err.Error(), "PGMQTT_MAX_FILTER_LEVELS") {
			t.Errorf("PGMQTT_MAX_FILTER_LEVELS=%q: error does not name the variable: %v", v, err)
		}
	}
}

func TestAllowAnonymous(t *testing.T) {
	t.Setenv("PGMQTT_DATABASE_URL", "postgres://x")
	for value, want := range map[string]bool{"": false, "false": false, "true": true} {
		t.Setenv("PGMQTT_ALLOW_ANONYMOUS", value)
		c, err := FromEnv()
		if err != nil {
			t.Fatalf("%q: %v", value, err)
		}
		if c.AllowAnonymous != want {
			t.Errorf("%q: AllowAnonymous = %v, want %v", value, c.AllowAnonymous, want)
		}
	}
}

func TestAllowAnonymousRejectsOtherSpellings(t *testing.T) {
	t.Setenv("PGMQTT_DATABASE_URL", "postgres://x")
	for _, value := range []string{"1", "0", "TRUE", "True", "t", "yes", "false ", "no"} {
		t.Setenv("PGMQTT_ALLOW_ANONYMOUS", value)
		_, err := FromEnv()
		if err == nil {
			t.Errorf("%q was accepted", value)
			continue
		}
		for _, part := range []string{"PGMQTT_ALLOW_ANONYMOUS", `"true"`, `"false"`} {
			if !strings.Contains(err.Error(), part) {
				t.Errorf("%q: error %q does not mention %s", value, err, part)
			}
		}
	}
}

func TestIntegerLimitsAtTheirBounds(t *testing.T) {
	t.Setenv("PGMQTT_DATABASE_URL", "postgres://x")
	t.Setenv("PGMQTT_MAX_QUEUED_DELIVERIES_PER_CLIENT", "2147483647")
	t.Setenv("PGMQTT_KEEPALIVE_MAX_SEC", "65535")
	t.Setenv("PGMQTT_PG_STATEMENT_TIMEOUT_MS", "2147483647")
	t.Setenv("PGMQTT_JANITOR_INTERVAL_MS", "2147483647")
	c, err := FromEnv()
	if err != nil {
		t.Fatalf("FromEnv: %v", err)
	}
	if c.MaxQueuedDeliveriesPerClient != 2147483647 {
		t.Errorf("MaxQueuedDeliveriesPerClient = %d", c.MaxQueuedDeliveriesPerClient)
	}
	if want := 65535 * time.Second; c.V5KeepaliveMax != want {
		t.Errorf("V5KeepaliveMax = %v, want %v", c.V5KeepaliveMax, want)
	}
	if want := 2147483647 * time.Millisecond; c.PGStatementTimeout != want {
		t.Errorf("PGStatementTimeout = %v, want %v", c.PGStatementTimeout, want)
	}
	if want := 2147483647 * time.Millisecond; c.JanitorInterval != want {
		t.Errorf("JanitorInterval = %v, want %v", c.JanitorInterval, want)
	}
}

func TestIntegerLimitsRejectTooLarge(t *testing.T) {
	for _, tc := range []struct{ key, value, bound string }{
		{"PGMQTT_MAX_QUEUED_DELIVERIES_PER_CLIENT", "2147483648", "2147483647"},
		{"PGMQTT_KEEPALIVE_MAX_SEC", "65536", "65535"},
		// These three wrap when multiplied into a time.Duration: to a
		// negative value, and to under a millisecond.
		{"PGMQTT_KEEPALIVE_MAX_SEC", "9223372036854775807", "65535"},
		{"PGMQTT_PG_STATEMENT_TIMEOUT_MS", "18446744073710", "2147483647"},
		{"PGMQTT_JANITOR_INTERVAL_MS", "18446744073710", "2147483647"},
		{"PGMQTT_PG_STATEMENT_TIMEOUT_MS", "2147483648", "2147483647"},
		{"PGMQTT_JANITOR_INTERVAL_MS", "2147483648", "2147483647"},
	} {
		t.Run(tc.key+"="+tc.value, func(t *testing.T) {
			t.Setenv("PGMQTT_DATABASE_URL", "postgres://x")
			t.Setenv(tc.key, tc.value)
			_, err := FromEnv()
			if err == nil {
				t.Fatal("accepted")
			}
			for _, part := range []string{tc.key, "too large", tc.bound} {
				if !strings.Contains(err.Error(), part) {
					t.Errorf("error %q does not mention %q", err, part)
				}
			}
		})
	}
}

func TestDurationLowerBoundsStillHold(t *testing.T) {
	for key, value := range map[string]string{
		"PGMQTT_KEEPALIVE_MAX_SEC":       "0",
		"PGMQTT_PG_STATEMENT_TIMEOUT_MS": "-1",
	} {
		t.Run(key, func(t *testing.T) {
			t.Setenv("PGMQTT_DATABASE_URL", "postgres://x")
			t.Setenv(key, value)
			if _, err := FromEnv(); err == nil || !strings.Contains(err.Error(), key) {
				t.Fatalf("%s=%s: got %v", key, value, err)
			}
		})
	}
}
