package engine

import (
	"context"
	"time"

	"github.com/mochi-mqtt/server/v2/packets"
)

// EndOrphanedSessionsForTest runs one pass of the orphaned-session sweep.
func (e *Engine) EndOrphanedSessionsForTest(ctx context.Context) error {
	e.recordFailedEnds(ctx)
	return e.endOrphanedSessions(ctx)
}

// SetWriteTimeoutForTest shortens the per-packet write timeout. Not safe
// alongside parallel tests: call it from a test that does not use
// t.Parallel, and restore before returning.
func SetWriteTimeoutForTest(d time.Duration) (restore func()) {
	prev := writeTimeout
	writeTimeout = d
	return func() { writeTimeout = prev }
}

// ErrNotOwner is what a fenced statement reports for a connection whose
// session token is no longer on the sessions row.
var ErrNotOwner = errNotOwner

// SetBeforeClaimForTest installs a hook that every sender on this engine
// runs just before it claims a QoS>0 delivery. Call it before Serve.
func (e *Engine) SetBeforeClaimForTest(hook func(clientID string)) { e.beforeClaim = hook }

// SetAfterOwnershipForTest installs a hook that every CONNECT on this
// engine runs after its ownership transaction and before it registers.
// Call it before Serve.
func (e *Engine) SetAfterOwnershipForTest(hook func(clientID string)) { e.afterOwnership = hook }

// SetHoldSenderForTest keeps the senders of the clients hold picks from
// draining, so a test can drive their deliveries itself. They still carry
// out a requested close. Call it before Serve.
func (e *Engine) SetHoldSenderForTest(hold func(clientID string) bool) { e.holdSender = hold }

// ClaimInflightForTest claims one queued delivery as the sender would.
func (c *Conn) ClaimInflightForTest(ctx context.Context, deliveryID int64) (bool, error) {
	return c.claimInflight(ctx, deliveryID, &packets.Packet{})
}

// DeleteQueuedForTest deletes queued deliveries as the sender would.
func (c *Conn) DeleteQueuedForTest(ctx context.Context, ids []int64) ([]int64, error) {
	return c.deleteQueued(ctx, ids)
}

// DrainBatchForTest runs one sender batch.
func (c *Conn) DrainBatchForTest(ctx context.Context) (int, error) { return c.drainBatch(ctx) }

// IsClosedForTest reports whether the connection has been shut down, and
// whether as superseded by a takeover.
func (c *Conn) IsClosedForTest() (closed, takenOver bool) {
	return c.closing.Load(), c.takenOver.Load()
}
