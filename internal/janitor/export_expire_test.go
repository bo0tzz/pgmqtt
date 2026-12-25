package janitor

import "context"

// ExpireSessionsForTest runs the session expiry job alone, without the
// jobs a Tick would run after it.
func (j *Janitor) ExpireSessionsForTest(ctx context.Context) error {
	return j.expireSessions(ctx)
}
