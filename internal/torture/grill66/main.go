//go:build ignore

// Probe for issue #66: what an unauthenticated client can do to the
// metrics/health HTTP port. Run: HTTP=host:9090 MQTT=host:1883 HOLD=12 go run main.go idle|stall|flood N [dur path]
