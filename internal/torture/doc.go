// Package torture holds black-box probes that were used to hunt bugs in a
// running pgmqtt deployment: two broker processes on one Postgres, optionally
// with a streaming standby that is promoted mid-test.
//
// They are not part of the normal suite. Every file carries the "torture"
// build tag, and the tests expect brokers on 127.0.0.1:21881 and :21882 and
// Postgres on 127.0.0.1:54329 (standby on :54330), database "torture", with
// anonymous access on and the per-IP and inbound rate limits off. The failover
// and broker-kill probes also shell out to helper scripts under /workspace/tmp
// (start/stop Postgres, promote the standby, restart a broker); adapt those
// paths before running them elsewhere.
//
//	go test -tags torture ./internal/torture -run TestEmptyWillPayload -v
//
// Most probes log what they observed instead of asserting, because they were
// written to find out what the broker does. Read the output.
package torture
