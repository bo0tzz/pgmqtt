// Package listener owns the per-Pod dedicated Postgres connection that:
//
//   - Holds a pg_advisory_lock keyed on the Pod's UUID (its "I am alive"
//     signal — when the connection dies, the lock auto-releases)
//   - Subscribes to LISTEN pgmqtt_<uuid> (publish-NOTIFY fanout)
//   - Subscribes to LISTEN pgmqtt_takeover_<uuid> (close-stale-socket signal)
//
// The listener also drives engine.Deliver and Conn shutdown in response.
package listener

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"runtime/debug"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"

	"github.com/bo0tzz/pgmqtt/internal/db"
	"github.com/bo0tzz/pgmqtt/internal/engine"
	"github.com/bo0tzz/pgmqtt/internal/metrics"
)

const (
	advisoryLockNamespace = "pgmqtt:broker:"

	// A reconnecting listener terminates the sessions of this name that
	// still hold its lock, so nothing else may connect under it.
	listenerAppName = "pgmqttd-listener"

	// Reconnect backoff. On a NOTIFY wait error we tear down the
	// dedicated conn (which auto-releases the advisory lock) and try to
	// re-acquire LISTEN + lock. First attempt fires immediately — only a
	// FAILED attempt sleeps, with backoff doubling 1→2→4 s and then
	// staying at 4 s, so attempts keep landing until
	// LockReacquireDeadline. Then the Pod exits so kubelet replaces it
	// (advisory lock + LISTEN registration are per-conn so the new Pod
	// gets a clean state).
	reconnectInitialBackoff = 1 * time.Second
	reconnectMaxBackoff     = 4 * time.Second

	// LockReacquireDeadline is the longest a running broker may go
	// without holding its advisory lock. It is one half of the liveness
	// contract with the janitor: a broker that loses its lock either
	// holds it again within this deadline or exits, and peers only reap
	// a broker whose lock they have seen free for longer than this
	// (janitor.DeadBrokerGrace). Together those mean a broker that is
	// still serving clients is never reaped, however long Postgres takes
	// to come back and whichever broker reconnects first.
	LockReacquireDeadline = 20 * time.Second
)

// reconnectDeadline is LockReacquireDeadline, as a var so tests can
// shorten it.
var reconnectDeadline = LockReacquireDeadline

// osExit is a package-level indirection over os.Exit so tests can replace
// it without actually killing the test process. Production callers see the
// stdlib behaviour.
var osExit = os.Exit

// Listener owns one dedicated Postgres connection used purely for the Pod's
// LISTEN + advisory-lock identity. Stop it to release the lock and disconnect.
type Listener struct {
	uuid      uuid.UUID
	logger    *slog.Logger
	eng       *engine.Engine
	cancel    context.CancelFunc
	doneCh    chan struct{}
	closeOnce sync.Once
	mu        sync.Mutex // guards conn + url — both swapped from outside the run goroutine.
	conn      *pgx.Conn
	url       string
	mtx       *metrics.Metrics
	lockEpoch atomic.Uint64
}

// LockEpoch counts how many times this listener has lost its advisory
// lock. It moves when the loss is noticed, before any reconnect attempt,
// so two reads returning the same value while the lock is held mean it
// was held throughout.
func (l *Listener) LockEpoch() uint64 { return l.lockEpoch.Load() }

// loadURL returns the current connect URL under l.mu. The URL is
// effectively immutable in production; the lock exists only so
// SetURLForTest can race-safely swap it from a test goroutine.
func (l *Listener) loadURL() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.url
}

// SetMetrics installs a Metrics for listener counters. Call before Start
// returns or shortly after; nil is tolerated by every observation site.
func (l *Listener) SetMetrics(m *metrics.Metrics) { l.mtx = m }

// Start opens a dedicated *pgx.Conn against url, takes the broker advisory
// lock, registers LISTEN, and starts the dispatch goroutine. Returns once the
// lock is held and the LISTEN is registered.
func Start(parentCtx context.Context, url string, eng *engine.Engine, logger *slog.Logger) (*Listener, error) {
	id := uuid.New()
	conn, err := dialAndRegister(parentCtx, url, id, logger)
	if err != nil {
		return nil, err
	}

	ctx, cancel := context.WithCancel(parentCtx)
	l := &Listener{
		uuid:   id,
		logger: logger,
		eng:    eng,
		url:    url,
		cancel: cancel,
		doneCh: make(chan struct{}),
		conn:   conn,
	}
	go l.run(ctx)
	return l, nil
}

// dialAndRegister opens a fresh pgx conn, takes the per-broker advisory lock
// (using the supplied id), and registers all three LISTEN channels. Caller
// owns the returned conn's lifetime. Used by Start and by reconnect.
//
// Between the lock and the LISTENs it records a new lock epoch, which is
// how a janitor learns that this broker held its lock again. That write
// failing does not fail the call: taking the lock needs no writable
// Postgres, so a broker rides out a read-only or full primary, and it
// must not exit at the deadline for want of the epoch instead. A broker
// whose epoch did not move is judged by its lock alone.
func dialAndRegister(ctx context.Context, url string, id uuid.UUID, logger *slog.Logger) (*pgx.Conn, error) {
	cfg, err := pgx.ParseConfig(url)
	if err != nil {
		return nil, fmt.Errorf("parse config: %w", db.ScrubURLError(err, url))
	}
	cfg.RuntimeParams = mergeParams(cfg.RuntimeParams, map[string]string{
		// Server-side TCP keepalives; takes effect on this backend's outbound socket.
		// So that a dead or partitioned Pod's advisory lock is released
		// within ~25 s rather than ~2 h.
		"tcp_keepalives_idle":     strconv.Itoa(int(db.KeepaliveIdle.Seconds())),
		"tcp_keepalives_interval": strconv.Itoa(int(db.KeepaliveInterval.Seconds())),
		"tcp_keepalives_count":    strconv.Itoa(db.KeepaliveCount),
		"application_name":        listenerAppName,
	})
	// The same schedule on our end, so that on a silent partition this
	// broker notices it has lost its lock when Postgres drops the session,
	// not minutes later.
	cfg.DialFunc = db.KeepaliveDialer

	conn, err := pgx.ConnectConfig(ctx, cfg)
	if err != nil {
		return nil, fmt.Errorf("connect: %w", db.ScrubURLError(err, url))
	}

	// Linux sends no keepalive probes while data it sent is
	// unacknowledged, and a NOTIFY on its way when the path broke is such
	// data: the backend, and the lock with it, would then live until
	// retransmission gives up, 15 minutes or more.
	//
	// Set here and not at startup: a pooler rejects a startup parameter
	// it has not been told to ignore, and the broker could no longer
	// connect through one that is set up for the keepalive parameters.
	if _, err := conn.Exec(ctx,
		`SELECT set_config('tcp_user_timeout', $1, false)`,
		strconv.FormatInt(db.KeepaliveTimeout.Milliseconds(), 10)); err != nil {
		logger.Warn("could not set tcp_user_timeout on the listener session", "broker", id, "err", err)
	}

	// Best effort: without it the attempt is no worse off than before.
	if n, err := terminateStaleLockSessions(ctx, conn, id); err != nil {
		logger.Warn("could not look for an earlier listener session holding the broker lock",
			"broker", id, "err", err)
	} else if n > 0 {
		logger.Warn("terminated an earlier listener session that Postgres had not seen end",
			"broker", id, "backends", n)
	}

	if err := acquireBrokerLock(ctx, conn, id); err != nil {
		_ = conn.Close(ctx)
		return nil, err
	}
	if err := recordLockEpoch(ctx, conn, id); err != nil {
		logger.Warn("could not record the broker lock epoch; carrying on with the lock alone",
			"broker", id, "err", err)
	}

	if _, err := conn.Exec(ctx, `LISTEN `+pubChannel(id)); err != nil {
		_ = conn.Close(ctx)
		return nil, fmt.Errorf("listen pub: %w", err)
	}
	if _, err := conn.Exec(ctx, `LISTEN `+takeoverChannel(id)); err != nil {
		_ = conn.Close(ctx)
		return nil, fmt.Errorf("listen takeover: %w", err)
	}
	if _, err := conn.Exec(ctx, `LISTEN `+quotaChannel(id)); err != nil {
		_ = conn.Close(ctx)
		return nil, fmt.Errorf("listen quota: %w", err)
	}
	return conn, nil
}

// BrokerID returns the per-Pod UUID. Pass into engine.SetBrokerID.
func (l *Listener) BrokerID() uuid.UUID { return l.uuid }

// Stop cancels the dispatch goroutine and closes the dedicated connection
// (which releases the advisory lock).
func (l *Listener) Stop() {
	l.closeOnce.Do(func() {
		l.cancel()
		<-l.doneCh
		// Use a fresh context so close still runs after parent cancellation.
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		l.mu.Lock()
		conn := l.conn
		l.mu.Unlock()
		if conn != nil {
			_ = conn.Close(ctx)
		}
	})
}

func (l *Listener) run(ctx context.Context) {
	defer close(l.doneCh)
	defer func() {
		// This goroutine is the only thing that notices a lost lock. If
		// it dies the broker would go on serving clients with no lock
		// and no LISTEN, which is exactly the state peers reap.
		if r := recover(); r != nil {
			l.logger.Error("listener goroutine panic; exiting for kubelet replacement",
				"panic", r, "stack", string(debug.Stack()))
			osExit(1)
		}
	}()
	pubCh := unquotedPub(l.uuid)
	takeoverCh := unquotedTakeover(l.uuid)
	quotaCh := unquotedQuota(l.uuid)

	for {
		l.mu.Lock()
		conn := l.conn
		l.mu.Unlock()
		notif, err := conn.WaitForNotification(ctx)
		if err != nil {
			if ctx.Err() != nil {
				if l.mtx != nil {
					l.mtx.ListenerRestartsTotal.WithLabelValues("ctx_cancel").Inc()
				}
				return
			}
			// Any other wait error, a closed conn included. Tear down the conn
			// (releases the advisory lock as a side-effect) and try to
			// reconnect with exponential backoff. If reconnect succeeds
			// we resume the loop on the new conn; if all attempts fail
			// we exit the process so the kubelet replaces this Pod.
			l.logger.Warn("listener wait; reconnecting", "err", err)
			if l.mtx != nil {
				l.mtx.ListenerRestartsTotal.WithLabelValues("wait_error").Inc()
			}
			if !l.reconnect(ctx) {
				// Distinguish "ctx cancelled mid-reconnect" (clean Stop())
				// from "the deadline passed without the lock". The
				// former must return cleanly so graceful shutdown doesn't
				// crash the pod; the latter is the kubelet-replacement
				// path that signals failure via osExit.
				if ctx.Err() != nil {
					if l.mtx != nil {
						l.mtx.ListenerRestartsTotal.WithLabelValues("ctx_cancel").Inc()
					}
					return
				}
				l.logger.Error("listener could not re-take its lock in time; exiting for kubelet replacement",
					"broker", l.uuid, "deadline", reconnectDeadline)
				osExit(1)
				return
			}
			// Reconnect succeeded. The follow-up is database work, so it
			// is handed to the engine's dispatcher: this goroutine has
			// to be back in WaitForNotification to notice the next
			// loss. In order, the engine will
			//
			// 1) AttestOwnedSessions: re-assert broker_id + connected
			//    for every Conn it still holds, gated by session_token
			//    so a legitimate takeover isn't stomped. Peers do not
			//    reap a broker inside LockReacquireDeadline
			//    (janitor.DeadBrokerGrace), so the rows should be as we
			//    left them; this stays as a backstop because NOTIFY
			//    routing depends on broker_id pointing at us.
			//
			// 2) wake every connection's sender: NOTIFYs sent while we
			//    were away went nowhere, and their delivery rows are
			//    sitting queued.
			if l.eng != nil {
				l.eng.AfterListenerReconnect()
			}
			continue
		}
		l.dispatchNotification(ctx, notif, pubCh, takeoverCh, quotaCh)
	}
}

// reconnect tears down the current conn and tries to bring up a fresh one
// (re-acquiring the broker advisory lock + LISTEN registrations). Returns
// true if a new conn is in place. The per-broker UUID is preserved across
// reconnect.
//
// The whole call is bounded by reconnectDeadline, counted from the moment
// the loss was noticed: a dial that hangs (blackholed SYN, a server that
// accepts but never answers) is cut off there rather than leaving this
// broker serving clients without its lock indefinitely.
func (l *Listener) reconnect(ctx context.Context) bool {
	l.lockEpoch.Add(1)
	dctx, cancel := context.WithTimeout(ctx, reconnectDeadline)
	defer cancel()

	// Tear down the dead conn so the advisory lock + listen registrations
	// are released cleanly.
	l.mu.Lock()
	old := l.conn
	l.conn = nil
	l.mu.Unlock()
	if old != nil {
		closeCtx, closeCancel := context.WithTimeout(context.Background(), 2*time.Second)
		_ = old.Close(closeCtx)
		closeCancel()
	}

	// Fire the first attempt immediately and only sleep after a failed
	// one: for the common case where Postgres is back within
	// milliseconds, the lock is re-held before anything else notices.
	backoff := reconnectInitialBackoff
	for attempt := 1; ; attempt++ {
		// Bail before the dial on cancellation or deadline so Stop()
		// during reconnect returns promptly.
		if dctx.Err() != nil {
			return false
		}
		newConn, err := dialAndRegister(dctx, l.loadURL(), l.uuid, l.logger)
		if err == nil {
			l.mu.Lock()
			l.conn = newConn
			l.mu.Unlock()
			l.logger.Info("listener reconnected", "broker", l.uuid, "attempt", attempt)
			return true
		}
		l.logger.Warn("listener reconnect failed", "attempt", attempt, "err", err)
		select {
		case <-dctx.Done():
			return false
		case <-time.After(backoff):
		}
		backoff = min(backoff*2, reconnectMaxBackoff)
	}
}

// dispatchNotification handles a single NOTIFY. Wrapped in its own recover so
// a panic in Deliver / Shutdown / QuotaExceededLocally on one notification
// can't kill the listener — the broker stops fan-out for that pod entirely
// when the listener dies, so per-event isolation matters.
func (l *Listener) dispatchNotification(ctx context.Context, notif *pgconn.Notification, pubCh, takeoverCh, quotaCh string) {
	defer func() {
		if r := recover(); r != nil {
			l.logger.Error("listener dispatch panic",
				"channel", notif.Channel, "payload", notif.Payload,
				"panic", r, "stack", string(debug.Stack()))
		}
	}()
	switch notif.Channel {
	case pubCh:
		msgID, err := strconv.ParseInt(notif.Payload, 10, 64)
		if err != nil {
			l.logger.Warn("invalid publish payload", "payload", notif.Payload)
			return
		}
		l.logger.Debug("listener notify", "broker", l.uuid, "msg", msgID)
		l.eng.NotifyDelivery(msgID)
	case takeoverCh:
		// Payload format (current): <36-char prevToken><clientID>.
		// Forward-compat: a payload that doesn't parse as
		// "uuid-then-anything" is treated as a bare clientID — older
		// peers that haven't shipped the token-aware notify yet still
		// trigger a shutdown of any matching local Conn.
		prevToken, clientID, parsed := parseTakeoverPayload(notif.Payload)
		c, ok := l.eng.ConnFor(clientID)
		if !ok {
			return
		}
		if parsed && c.SessionToken() != prevToken {
			// Stale notification — the matching Conn over here was
			// taken over again since this NOTIFY was emitted, so
			// shutting it down would kill a healthy session.
			l.logger.Debug("stale takeover ignored",
				"client", clientID,
				"payload_token", prevToken,
				"current_token", c.SessionToken())
			return
		}
		l.logger.Info("takeover from peer", "client", clientID)
		// ShutdownForTakeover marks the Conn so finish
		// suppresses will firing — a takeover-driven shutdown is not
		// the same as the client dying (spec MQTT-3.1.2.5).
		c.ShutdownForTakeover()
	case quotaCh:
		// Payload format mirrors takeover: <36-char token><clientID>.
		// Forward-compat: a payload that doesn't parse as
		// "uuid-then-anything" is treated as a bare clientID — older
		// peers that emitted plain client_id still trigger a kick of
		// any matching local Conn.
		prevToken, clientID, parsed := parseTakeoverPayload(notif.Payload)
		if parsed {
			l.eng.QuotaExceededLocallyForToken(clientID, prevToken)
		} else {
			l.eng.QuotaExceededLocally(clientID)
		}
	}
}

// parseTakeoverPayload splits a takeover NOTIFY payload into the token of
// the Conn-being-superseded and the clientID. New format: <36-char UUID>
// followed immediately by the clientID. The boolean return is false for
// any payload that doesn't begin with a 36-char hyphenated UUID — those
// are treated as bare clientIDs by the caller for forward-compat with
// older peers that haven't shipped the token-aware notify yet.
func parseTakeoverPayload(payload string) (prev uuid.UUID, clientID string, ok bool) {
	if len(payload) < 36 {
		return uuid.Nil, payload, false
	}
	t, err := uuid.Parse(payload[:36])
	if err != nil {
		return uuid.Nil, payload, false
	}
	return t, payload[36:], true
}

// pubChannel / takeoverChannel produce a quoted identifier suitable for the
// LISTEN command (UUIDs contain hyphens and would otherwise be lexed as
// arithmetic). The matching unquotedPub / unquotedTakeover return the raw
// channel name as it appears in pg_notify payloads.

func pubChannel(id uuid.UUID) string      { return `"` + unquotedPub(id) + `"` }
func takeoverChannel(id uuid.UUID) string { return `"` + unquotedTakeover(id) + `"` }
func quotaChannel(id uuid.UUID) string    { return `"` + unquotedQuota(id) + `"` }
func unquotedPub(id uuid.UUID) string     { return "pgmqtt_" + id.String() }
func unquotedTakeover(id uuid.UUID) string {
	return "pgmqtt_takeover_" + id.String()
}
func unquotedQuota(id uuid.UUID) string {
	return "pgmqtt_quota_" + id.String()
}

func acquireBrokerLock(ctx context.Context, conn *pgx.Conn, id uuid.UUID) error {
	// hashtextextended turns a string into a stable bigint suitable for
	// pg_advisory_lock(bigint).
	_, err := conn.Exec(ctx,
		`SELECT pg_advisory_lock(hashtextextended($1, 0))`,
		advisoryLockNamespace+id.String())
	if err != nil {
		return fmt.Errorf("advisory lock: %w", err)
	}
	return nil
}

// terminateStaleLockSessions ends every other listener session that holds
// id's advisory lock or waits for it, and returns how many. The broker
// closes its listener connection before it dials a new one, so any such
// session is one whose end Postgres never heard of (the FIN was lost, or
// a proxy in between kept its side open). It would keep the lock until
// its own TCP timeouts ran out, and conn would queue behind it past
// LockReacquireDeadline. A session cut off while it waited is ended too:
// it would be granted the lock next.
//
// The sessions are found by lock key and application_name, not by a pid
// remembered from the last connection: that would miss a session that
// broke before its reconnect finished, and behind a pooler a remembered
// backend may by now serve another broker. Only this broker's listener
// ever takes this key under this name. A reaping janitor takes it on a
// pool connection, and a peer's listener takes its own key.
//
// A role may terminate its own backends, so this needs no privilege. For
// a backend of another role application_name reads as NULL and nothing
// matches.
func terminateStaleLockSessions(ctx context.Context, conn *pgx.Conn, id uuid.UUID) (int, error) {
	var n int
	err := conn.QueryRow(ctx, `
		SELECT count(*) FILTER (WHERE pg_terminate_backend(a.pid))
		  FROM pg_locks l
		  JOIN pg_stat_activity a ON a.pid = l.pid
		 WHERE l.locktype = 'advisory'
		   AND l.objsubid = 1
		   AND l.database = (SELECT oid FROM pg_database WHERE datname = current_database())
		   AND ((l.classid::bigint << 32) | l.objid::bigint) = hashtextextended($1, 0)
		   AND a.application_name = $2
		   AND a.pid <> pg_backend_pid()
	`, advisoryLockNamespace+id.String(), listenerAppName).Scan(&n)
	return n, err
}

// lockEpochWriteTimeout bounds the epoch write inside Postgres. A Go
// context would not do: pgx closes the connection when one expires
// mid-query, and the lock would go with it.
//
// listenReserve is what the write leaves of the caller's deadline for the
// LISTENs that follow it. A reconnect that took the lock late must not
// spend the rest of its deadline on a write it can do without.
const (
	lockEpochWriteTimeout = 5 * time.Second
	listenReserve         = 2 * time.Second
)

// recordLockEpoch gives id a new epoch in broker_locks. conn must hold
// id's advisory lock: the janitor's last read of the epoch before a reap
// is made under that lock, and is final only because no epoch is written
// without it.
//
// The commit is asynchronous so that it cannot wait for a synchronous
// standby that is gone, which is the state of a primary just after a
// failover. An epoch lost in a crash or failover is harmless: that ended
// every listener session, which restarts every janitor's clocks by itself.
func recordLockEpoch(ctx context.Context, conn *pgx.Conn, id uuid.UUID) error {
	timeout := lockEpochWriteTimeout
	if deadline, ok := ctx.Deadline(); ok {
		timeout = min(timeout, time.Until(deadline)-listenReserve)
	}
	if timeout < time.Millisecond {
		return errors.New("too close to the deadline to try")
	}
	tx, err := conn.Begin(ctx)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback(ctx) }()
	if _, err := tx.Exec(ctx,
		`SELECT set_config('synchronous_commit', 'off', true), set_config('statement_timeout', $1, true)`,
		strconv.FormatInt(timeout.Milliseconds(), 10)); err != nil {
		return err
	}
	if _, err := tx.Exec(ctx, `
		INSERT INTO broker_locks(broker_id, epoch) VALUES ($1, nextval('broker_lock_epoch_seq'))
		ON CONFLICT (broker_id) DO UPDATE SET epoch = EXCLUDED.epoch, taken_at = now()
	`, id); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

func mergeParams(base, extra map[string]string) map[string]string {
	out := map[string]string{}
	for k, v := range base {
		out[k] = v
	}
	for k, v := range extra {
		out[k] = v
	}
	return out
}
