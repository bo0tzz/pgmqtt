package engine

import (
	"context"
	"errors"
	"math"
	"slices"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	mqttwire "github.com/bo0tzz/pgmqtt/internal/mqtt"
)

// willMessage is a session's Will Message as given at CONNECT.
type willMessage struct {
	Topic   string
	Payload []byte
	QoS     byte
	Retain  bool
	Props   []byte
}

// sessionEnd describes a session whose network connection is over: which
// row it is, who must still own it, and what the client asked for at
// CONNECT (or changed at DISCONNECT).
type sessionEnd struct {
	ClientID string
	Token    uuid.UUID
	// Owner is the broker the row must still name. A row that has been
	// handed to another connection, or already ended, does not match.
	Owner uuid.UUID
	// Expiry is how long the session outlives its connection: nil never
	// expires, 0 ends with the connection, n lasts n seconds.
	Expiry *uint32
	// Will is nil when there is none or the client discarded it with a
	// normal DISCONNECT.
	Will      *willMessage
	WillDelay uint32
	// WillDiscarded and ExpiryChanged say what a DISCONNECT changed, which
	// the session's row does not know until its end is recorded.
	WillDiscarded bool
	ExpiryChanged bool
}

// endSessionTimeout bounds one endSession. It is generous because a
// broker shutting down ends every session it holds at once, through one
// pool; a session that misses it is ended by a peer's janitor instead.
const endSessionTimeout = 15 * time.Second

// endSession is the one place a session's connection ending is recorded.
// Whatever ended it (the client went away, the server closed it, its
// broker died), the same things have to happen and they have to happen
// together:
//
//   - the Will Message is published now, or scheduled if a Will Delay
//     applies [MQTT-3.1.2-8];
//   - a session that does not outlive its connection is deleted, and one
//     that does gets its expiry time;
//   - the row stops naming a broker.
//
// It all runs in one transaction that starts by locking the row on
// (client, token, owner). If the row no longer matches, a newer
// connection owns the session and nothing is done.
//
// If the will cannot be published, that transaction rolls back and a
// second one ends the session without it: the session must not outlive
// its expiry because of its will [MQTT-4.1.0-2], and a will is never
// dropped because publishing it failed. The will stays in the row, due
// now, for FireDueWills to retry. A session that ends with its connection
// loses everything but that row, which goes once the will is out. Only
// if the second transaction fails too is the row left as it was, still
// owned, for the next attempt.
//
// Returns whether the session was ended by this call.
func (e *Engine) endSession(ctx context.Context, s sessionEnd) (bool, error) {
	ended, err := e.endSessionTx(ctx, s, false)
	var failed *willPublishError
	if !errors.As(err, &failed) || errors.Is(ctx.Err(), context.Canceled) {
		return ended, err
	}
	e.countWillPublishFailed()
	// ctx may be what failed the publish, by running out.
	holdCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), holdWillTimeout)
	defer cancel()
	ended, holdErr := e.endSessionTx(holdCtx, s, true)
	if holdErr != nil {
		return false, errors.Join(err, holdErr)
	}
	if ended {
		e.logger.Error("will could not be published; its session is ended and the will is kept for retry",
			"client", s.ClientID, "topic", s.Will.Topic, "err", failed.err)
	}
	return ended, nil
}

// holdWillTimeout bounds the transaction that ends a session whose will
// could not be published. It publishes nothing, so it is short.
const holdWillTimeout = 5 * time.Second

// willPublishError is a transaction failing at or after the publish of a
// will, with the session's lock held: the will is not out, and the row
// can still be written without it.
type willPublishError struct {
	err error
	// token is the session whose will it was, where the caller did not
	// know it.
	token uuid.UUID
}

func (w *willPublishError) Error() string { return "publish will: " + w.err.Error() }
func (w *willPublishError) Unwrap() error { return w.err }

func (e *Engine) countWillPublishFailed() {
	if e.metrics != nil {
		e.metrics.WillPublishFailedTotal.Inc()
	}
}

// endSessionTx is one attempt at endSession. With holdWill it does not
// publish a will that is due, and keeps it in the row as due now.
func (e *Engine) endSessionTx(ctx context.Context, s sessionEnd, holdWill bool) (ended bool, err error) {
	tx, err := e.beginTxTimed(ctx, pgx.TxOptions{})
	if err != nil {
		return false, err
	}
	defer tx.Rollback(ctx)

	var one int
	err = tx.QueryRow(ctx, `
		SELECT 1 FROM sessions
		 WHERE client_id=$1 AND session_token=$2 AND broker_id=$3
		   FOR UPDATE
	`, s.ClientID, s.Token, s.Owner).Scan(&one)
	if errors.Is(err, pgx.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, err
	}

	ends := s.Expiry != nil && *s.Expiry == 0
	// [MQTT-3.1.3-9]: the will waits for the Will Delay or the end of the
	// session, whichever comes first.
	delay := s.WillDelay
	if s.Expiry != nil && *s.Expiry < delay {
		delay = *s.Expiry
	}

	var (
		willRes   publishResult
		published bool
	)
	if s.Will != nil && delay == 0 && !holdWill {
		defer func() {
			if err != nil {
				err = &willPublishError{err: err}
			}
		}()
		willRes, err = e.publishTx(ctx, tx, publishCore{
			Topic:      s.Will.Topic,
			Payload:    s.Will.Payload,
			QoS:        s.Will.QoS,
			Retain:     s.Will.Retain,
			Properties: s.Will.Props,
		})
		if err != nil {
			return false, err
		}
		published = true
	}

	keepWill := s.Will != nil && !published
	if ends && !keepWill {
		// deliveries does not cascade from sessions (migration 0006).
		if _, err := tx.Exec(ctx, `DELETE FROM deliveries WHERE client_id=$1`, s.ClientID); err != nil {
			return false, err
		}
		if _, err := tx.Exec(ctx, `DELETE FROM sessions WHERE client_id=$1`, s.ClientID); err != nil {
			return false, err
		}
	} else {
		// expiry_interval is rewritten with the interval that was
		// applied (a DISCONNECT may have changed it), NULL for "never",
		// so the row alone says what its session_expires_at should be.
		if _, err := tx.Exec(ctx, `
			UPDATE sessions SET
				connected=false,
				broker_id=NULL,
				last_seen=now(),
				will_fire_at       = CASE WHEN $2 THEN now() + $3::bigint * interval '1 second' END,
				will_retry_at      = NULL,
				session_expires_at = CASE WHEN $4 THEN now() + $5::bigint * interval '1 second' END,
				expiry_interval    = CASE WHEN $4 THEN LEAST($5::bigint, 2147483646)::int END,
				will_topic      = CASE WHEN $2 THEN will_topic END,
				will_payload    = CASE WHEN $2 THEN will_payload END,
				will_qos        = CASE WHEN $2 THEN will_qos END,
				will_retain     = CASE WHEN $2 THEN will_retain END,
				will_delay      = CASE WHEN $2 THEN will_delay END,
				will_properties = CASE WHEN $2 THEN will_properties END
			 WHERE client_id=$1
		`, s.ClientID, keepWill, int64(delay), s.Expiry != nil, int64(expirySeconds(s.Expiry))); err != nil {
			return false, err
		}
		if ends {
			// The session is over and only its row stays, for the will.
			if err := deleteSessionState(ctx, tx, s.ClientID); err != nil {
				return false, err
			}
		} else if _, err := tx.Exec(ctx,
			// QoS 0 is not queued for a session with no connection, so what
			// was queued for this one and not yet sent goes with it. So
			// does what was queued for an earlier session after this
			// connection's sender had looked for it.
			`DELETE FROM deliveries d USING sessions sess
			  WHERE d.client_id=$1 AND sess.client_id=d.client_id
			    AND ((d.qos=0 AND d.state=0) OR `+staleSQL+`)`, s.ClientID); err != nil {
			return false, err
		}
	}

	if err := tx.Commit(ctx); err != nil {
		return false, err
	}
	if published {
		e.afterWillPublished(ctx, willRes)
	}
	return true, nil
}

func expirySeconds(expiry *uint32) uint32 {
	if expiry == nil {
		return 0
	}
	return *expiry
}

// afterWillPublished runs the post-commit half of a will publish.
func (e *Engine) afterWillPublished(ctx context.Context, res publishResult) {
	e.observeOverflow(res)
	if e.metrics != nil {
		e.metrics.WillsFiredTotal.Inc()
	}
	if err := e.notify.Notify(ctx, res.BrokerIDs, res.MessageID); err != nil {
		// In production the post-commit Notifier hook is a no-op
		// (publishTx emits pg_notify in-tx) so this counter normally
		// stays at zero. In tests using InProcessNotifier it surfaces
		// rig-level cross-pod deliver failures.
		e.logger.Error("will notify failed; cross-pod subs may miss this will until next NOTIFY for this broker",
			"msg", res.MessageID, "brokers", res.BrokerIDs, "err", err)
		if e.metrics != nil {
			e.metrics.WillsNotifyFailedTotal.Inc()
		}
	}
	if len(res.OverflowClients) > 0 {
		e.dispatchQuotaExceeded(ctx, res.OverflowClients)
	}
}

// sessionEnd builds the description of this connection's session from
// what the client sent, including anything its DISCONNECT changed.
func (c *Conn) sessionEnd() sessionEnd {
	s := sessionEnd{
		ClientID: c.clientID,
		Token:    c.sessionToken,
		Owner:    c.eng.BrokerID(),
	}
	switch c.protocol {
	case mqttwire.ProtocolMQTT5:
		// [MQTT-3.1.2-23]: an absent Session Expiry Interval is 0, and
		// 0xFFFFFFFF means the session does not expire.
		var v uint32
		if c.sessionExpiry != nil {
			v = *c.sessionExpiry
		}
		if v != math.MaxUint32 {
			s.Expiry = &v
		}
		if c.willDelay != nil {
			s.WillDelay = *c.willDelay
		}
	default:
		if c.cleanStart {
			var zero uint32
			s.Expiry = &zero
		}
	}
	s.WillDiscarded = c.willDiscarded
	s.ExpiryChanged = c.expiryChanged
	if c.willTopic != "" {
		s.Will = &willMessage{
			Topic:   c.willTopic,
			Payload: c.willPayload,
			QoS:     c.willQoS,
			Retain:  c.willRetain,
			Props:   c.willProps,
		}
	}
	return s
}

// sessionEndFromRow is sessionEnd for a session nobody holds in memory:
// its broker died, or lost track of it.
func sessionEndFromRow(owner uuid.UUID, r sessionRow) sessionEnd {
	s := sessionEnd{ClientID: r.clientID, Token: r.token, Owner: owner}
	// expiry_interval holds 0 for a v3.1.1 clean session and NULL for a
	// persistent one; for v5 it is the interval clamped to MaxInt32,
	// which is how 0xFFFFFFFF ("never") is stored.
	if r.expiry != nil && *r.expiry < math.MaxInt32 {
		v := uint32(max(*r.expiry, 0))
		s.Expiry = &v
	}
	if r.willTopic != nil {
		s.Will = &willMessage{
			Topic:   *r.willTopic,
			Payload: r.willPayload,
			Retain:  r.willRetain != nil && *r.willRetain,
			Props:   r.willProps,
		}
		if r.willQoS != nil {
			s.Will.QoS = byte(*r.willQoS)
		}
		if r.willDelay != nil {
			s.WillDelay = uint32(max(*r.willDelay, 0))
		}
	}
	return s
}

type sessionRow struct {
	clientID    string
	token       uuid.UUID
	expiry      *int32
	willTopic   *string
	willPayload []byte
	willQoS     *int16
	willRetain  *bool
	willProps   []byte
	willDelay   *int32
}

const sessionRowColumns = `client_id, session_token, expiry_interval,
	will_topic, will_payload, will_qos, will_retain, will_properties, will_delay`

func scanSessionRows(rows pgx.Rows) ([]sessionRow, error) {
	defer rows.Close()
	var out []sessionRow
	for rows.Next() {
		var r sessionRow
		if err := rows.Scan(&r.clientID, &r.token, &r.expiry,
			&r.willTopic, &r.willPayload, &r.willQoS, &r.willRetain, &r.willProps, &r.willDelay); err != nil {
			return nil, err
		}
		out = append(out, r)
	}
	return out, rows.Err()
}

// EndSessionsOfBroker ends every session still owned by brokerID, which
// the caller has established is dead and holds the reap lock for. Returns
// how many it ended. A session that fails is logged and left owned, so
// the next reap attempt finds it again.
func (e *Engine) EndSessionsOfBroker(ctx context.Context, brokerID uuid.UUID) (int, error) {
	rows, err := e.pool.Query(ctx,
		`SELECT `+sessionRowColumns+` FROM sessions WHERE broker_id=$1`, brokerID)
	if err != nil {
		return 0, err
	}
	sessions, err := scanSessionRows(rows)
	if err != nil {
		return 0, err
	}
	ended := 0
	for _, r := range sessions {
		ok, err := e.endSession(ctx, sessionEndFromRow(brokerID, r))
		if err != nil {
			e.logger.Warn("end session of dead broker", "broker", brokerID, "client", r.clientID, "err", err)
			continue
		}
		if ok {
			ended++
		}
	}
	return ended, nil
}

// orphanGrace is how long a row must have named this broker before a
// missing connection counts as lost rather than still being set up:
// CONNECT writes the row before it registers the Conn.
const orphanGrace = 2 * connectTimeout

// endOrphanedSessions ends sessions whose row names this broker but that
// no local connection holds. It goes by the row, which for most of them
// is all there is, and by what this broker remembers of how the client
// left (rememberedEnd).
func (e *Engine) endOrphanedSessions(ctx context.Context) error {
	self := e.BrokerID()
	if self == uuid.Nil {
		return nil
	}
	rows, err := e.pool.Query(ctx, `
		SELECT `+sessionRowColumns+` FROM sessions
		 WHERE broker_id=$1 AND last_seen < now() - $2::float8 * interval '1 second'
	`, self, orphanGrace.Seconds())
	if err != nil {
		return err
	}
	sessions, err := scanSessionRows(rows)
	if err != nil {
		return err
	}
	for _, r := range sessions {
		if c, ok := e.ConnFor(r.clientID); ok && c.sessionToken == r.token {
			continue
		}
		if e.endPending(r.clientID, r.token) {
			continue
		}
		ended, err := e.endSessionFromRow(ctx, self, r, e.overrideFor(r.clientID, r.token))
		if err != nil {
			e.logger.Warn("end orphaned session", "client", r.clientID, "err", err)
			continue
		}
		if ended {
			e.logger.Warn("ended a session this broker owned but held no connection for", "client", r.clientID)
		}
	}
	return nil
}

// endSessionFromRow ends a session this broker owns but holds no
// connection for. With an override, the row is back as it was before
// this broker recorded its end (a failover lost the transaction), and
// what the DISCONNECT changed is applied to it again.
func (e *Engine) endSessionFromRow(ctx context.Context, self uuid.UUID, r sessionRow, o *disconnectOverride) (bool, error) {
	end := sessionEndFromRow(self, r)
	if o != nil {
		if o.willDiscarded {
			end.Will = nil
		}
		if o.expiryChanged {
			end.Expiry = sessionEnd{Expiry: o.expiry}.after(time.Since(o.closedAt)).Expiry
		}
	}
	return e.endSession(ctx, end)
}

// rememberedEnd is the end of a client's last connection to this broker,
// kept in memory until the session's row says it.
//
// The row cannot stand in for it: a DISCONNECT may have discarded the
// will the row still holds [MQTT-3.1.2-10], or changed the Session Expiry
// Interval, and until the end is recorded that is known nowhere else. It
// is lost with this process, and whoever ends the session then (a peer's
// reap) goes by the row.
type rememberedEnd struct {
	end      sessionEnd
	closedAt time.Time
	// failed: the connection's own attempt to record the end is over
	// and did not succeed, so it is the sweep's to retry.
	failed bool
}

// disconnectOverride is what a DISCONNECT changed in a session whose end
// has been recorded. It is kept for rememberEndFor, because a failover
// can lose the transaction that recorded it and bring the row back as it
// was. It holds no will: one that was published may not be published
// again from memory.
type disconnectOverride struct {
	token         uuid.UUID
	willDiscarded bool
	expiryChanged bool
	expiry        *uint32
	closedAt      time.Time
	recordedAt    time.Time
}

// rememberEndFor outlasts the time a broker takes to notice a failover
// and sweep its orphaned rows.
const rememberEndFor = 2 * time.Minute

// retryEndTimeout bounds one later attempt to record an end. It is short
// because the sweep and a CONNECT wait for it.
const retryEndTimeout = 5 * time.Second

// rememberEnd is called before the first attempt to record s.
func (e *Engine) rememberEnd(s sessionEnd) {
	e.endsMu.Lock()
	defer e.endsMu.Unlock()
	if e.ends == nil {
		e.ends = make(map[string]*rememberedEnd)
	}
	e.ends[s.ClientID] = &rememberedEnd{end: s, closedAt: time.Now()}
}

// endAttempted is called with the outcome of an attempt to record s.
func (e *Engine) endAttempted(s sessionEnd, err error) {
	e.endsMu.Lock()
	defer e.endsMu.Unlock()
	r := e.ends[s.ClientID]
	if r == nil || r.end.Token != s.Token {
		return
	}
	if err != nil {
		r.failed = true
		return
	}
	delete(e.ends, s.ClientID)
	if s.WillDiscarded || s.ExpiryChanged {
		if e.overrides == nil {
			e.overrides = make(map[string][]disconnectOverride)
		}
		e.overrides[s.ClientID] = append(e.overrides[s.ClientID], disconnectOverride{
			token:         s.Token,
			willDiscarded: s.WillDiscarded,
			expiryChanged: s.ExpiryChanged,
			expiry:        r.end.Expiry,
			closedAt:      r.closedAt,
			recordedAt:    time.Now(),
		})
	}
}

// endPending reports whether the end of this session is remembered and
// not yet recorded.
func (e *Engine) endPending(clientID string, token uuid.UUID) bool {
	e.endsMu.Lock()
	defer e.endsMu.Unlock()
	r := e.ends[clientID]
	return r != nil && r.end.Token == token
}

func (e *Engine) overrideFor(clientID string, token uuid.UUID) *disconnectOverride {
	e.endsMu.Lock()
	defer e.endsMu.Unlock()
	for _, o := range e.overrides[clientID] {
		if o.token == token {
			return &o
		}
	}
	return nil
}

// recordFailedEnds tries again to end the sessions whose end could not
// be recorded when their connection closed, and forgets the overrides
// that are old enough.
func (e *Engine) recordFailedEnds(ctx context.Context) {
	e.endsMu.Lock()
	var failed []rememberedEnd
	for _, r := range e.ends {
		if r.failed {
			failed = append(failed, *r)
		}
	}
	for clientID, os := range e.overrides {
		os = slices.DeleteFunc(os, func(o disconnectOverride) bool {
			return time.Since(o.recordedAt) > rememberEndFor
		})
		if len(os) == 0 {
			delete(e.overrides, clientID)
		} else {
			e.overrides[clientID] = os
		}
	}
	e.endsMu.Unlock()
	for _, r := range failed {
		// What failed one most likely fails the rest, each after a wait.
		if err := e.recordRememberedEnd(ctx, r); err != nil {
			return
		}
	}
}

// recordEndBeforeConnect makes the row say how clientID's last connection
// here ended, so that the CONNECT that follows judges that and not the
// row as it was at the last CONNECT. An error means the row may still
// not say it: taking it over then would resume a session the client
// ended, and put it out of reach of a later retry.
func (e *Engine) recordEndBeforeConnect(ctx context.Context, clientID string) error {
	e.endsMu.Lock()
	var pending *rememberedEnd
	if r := e.ends[clientID]; r != nil {
		pending = new(*r)
	}
	overrides := slices.Clone(e.overrides[clientID])
	e.endsMu.Unlock()
	if pending != nil {
		if err := e.recordRememberedEnd(ctx, *pending); err != nil {
			return err
		}
	}
	if len(overrides) == 0 {
		return nil
	}
	self := e.BrokerID()
	ctx, cancel := context.WithTimeout(ctx, retryEndTimeout)
	defer cancel()
	rows, err := e.pool.Query(ctx, `
		SELECT `+sessionRowColumns+` FROM sessions
		 WHERE client_id=$1 AND broker_id=$2
	`, clientID, self)
	if err != nil {
		return err
	}
	sessions, err := scanSessionRows(rows)
	if err != nil {
		return err
	}
	for _, r := range sessions {
		for _, o := range overrides {
			if o.token != r.token {
				continue
			}
			if _, err := e.endSessionFromRow(ctx, self, r, &o); err != nil {
				return err
			}
		}
	}
	return nil
}

func (e *Engine) recordRememberedEnd(ctx context.Context, r rememberedEnd) error {
	ctx, cancel := context.WithTimeout(ctx, retryEndTimeout)
	defer cancel()
	ended, err := e.endSession(ctx, r.end.after(time.Since(r.closedAt)))
	e.endAttempted(r.end, err)
	if err != nil {
		e.logger.Warn("end session, retried", "client", r.end.ClientID, "err", err)
		return err
	}
	if ended {
		e.logger.Info("recorded the end of a session late", "client", r.end.ClientID,
			"after", time.Since(r.closedAt).Round(time.Millisecond))
	}
	return nil
}

// after is s as it is to be recorded when the connection has been closed
// for d already: its intervals count from the close.
func (s sessionEnd) after(d time.Duration) sessionEnd {
	gone := uint32(min(d/time.Second, math.MaxUint32))
	if s.Expiry != nil {
		left := *s.Expiry - min(*s.Expiry, gone)
		s.Expiry = &left
	}
	s.WillDelay -= min(s.WillDelay, gone)
	return s
}

// FireDueWills publishes every scheduled will whose time has come, each
// in its own transaction with the clearing of its row, so one will
// failing to publish neither loses that will nor holds up the others.
// A will that fails is tried again later, at growing intervals, for as
// long as it takes. Returns how many were published.
func (e *Engine) FireDueWills(ctx context.Context) (int, error) {
	rows, err := e.pool.Query(ctx, `
		SELECT client_id FROM sessions
		 WHERE `+dueWill+`
	`)
	if err != nil {
		return 0, err
	}
	due, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		return 0, err
	}
	fired := 0
	for _, clientID := range due {
		ok, err := e.fireDueWill(ctx, clientID)
		var failed *willPublishError
		if errors.As(err, &failed) {
			e.countWillPublishFailed()
			retryIn, deferErr := e.deferWillRetry(ctx, clientID, failed.token)
			if deferErr != nil {
				e.logger.Warn("hold back retry of will", "client", clientID, "err", deferErr)
			}
			e.logger.Warn("will could not be published; it is kept for retry",
				"client", clientID, "retry_in", retryIn.Round(time.Second), "err", failed.err)
			continue
		}
		if err != nil {
			e.logger.Warn("fire due will", "client", clientID, "err", err)
			continue
		}
		if ok {
			fired++
		}
	}
	return fired, nil
}

// dueWill is the condition under which a row's will is to be published
// now. NOT connected: a client that came back owns the row again, and its
// will_* are the new connection's.
const dueWill = `will_fire_at <= now() AND will_topic IS NOT NULL AND NOT connected
	AND (will_retry_at IS NULL OR will_retry_at <= now())`

const (
	willRetryMin = time.Second
	willRetryMax = time.Minute
)

// deferWillRetry holds back the due will of clientID's session token
// after a failed attempt, for as long as the will is overdue, within [willRetryMin, willRetryMax].
// So the wait doubles from one failure to the next without the row having
// to count them. It is stored in the row, so the brokers share it: one of
// them retries, not each. Returns the wait, 0 if the will is no longer due.
func (e *Engine) deferWillRetry(ctx context.Context, clientID string, token uuid.UUID) (time.Duration, error) {
	var seconds float64
	err := e.pool.QueryRow(ctx, `
		UPDATE sessions SET will_retry_at = now() + LEAST(GREATEST(now() - will_fire_at,
		           $2::float8 * interval '1 second'), $3::float8 * interval '1 second')
		 WHERE client_id=$1 AND session_token=$4 AND `+dueWill+`
		RETURNING extract(epoch FROM will_retry_at - now())::float8
	`, clientID, willRetryMin.Seconds(), willRetryMax.Seconds(), token).Scan(&seconds)
	if errors.Is(err, pgx.ErrNoRows) {
		return 0, nil
	}
	if err != nil {
		return 0, err
	}
	return time.Duration(seconds * float64(time.Second)), nil
}

// WillOverdueAfter is how long past its time a will must be to count in
// pgmqtt_wills_overdue: longer than a will waits for the janitor, or for
// a single retry early in the backoff.
const WillOverdueAfter = 30 * time.Second

// OverdueWills counts the wills that became due more than
// WillOverdueAfter ago and are still to be published.
func (e *Engine) OverdueWills(ctx context.Context) (int64, error) {
	var n int64
	err := e.pool.QueryRow(ctx, `
		SELECT count(*) FROM sessions
		 WHERE will_topic IS NOT NULL AND NOT connected
		   AND will_fire_at <= now() - $1::float8 * interval '1 second'
	`, WillOverdueAfter.Seconds()).Scan(&n)
	return n, err
}

func (e *Engine) fireDueWill(ctx context.Context, clientID string) (fired bool, err error) {
	tx, err := e.beginTxTimed(ctx, pgx.TxOptions{})
	if err != nil {
		return false, err
	}
	defer tx.Rollback(ctx)

	// SKIP LOCKED: another janitor has this one.
	var token uuid.UUID
	err = tx.QueryRow(ctx, `
		SELECT session_token FROM sessions
		 WHERE client_id=$1 AND `+dueWill+`
		   FOR UPDATE SKIP LOCKED
	`, clientID).Scan(&token)
	if errors.Is(err, pgx.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	defer func() {
		if err != nil {
			err = &willPublishError{err: err, token: token}
		}
	}()

	will, err := e.publishRowWill(ctx, tx, clientID)
	if err != nil {
		return false, err
	}
	if _, err := tx.Exec(ctx, `
		UPDATE sessions SET will_fire_at=NULL, will_retry_at=NULL,
		    will_topic=NULL, will_payload=NULL, will_qos=NULL,
		    will_retain=NULL, will_delay=NULL, will_properties=NULL
		 WHERE client_id=$1
	`, clientID); err != nil {
		return false, err
	}
	if err := tx.Commit(ctx); err != nil {
		return false, err
	}
	e.afterRowWillPublished(ctx, will)
	return true, nil
}

// rowWill is a will published from a session row, for the caller to
// report once its transaction has committed.
type rowWill struct {
	res publishResult
	// fireAt is nil when the row had a will and no time for it.
	fireAt *time.Time
}

// publishRowWill publishes the will that clientID's row holds. The caller
// holds the row's lock and knows the row has a will. The will is read
// here and not by the caller's locking read: its payload can be megabytes,
// and most readers of a row find no will to publish.
func (e *Engine) publishRowWill(ctx context.Context, tx pgx.Tx, clientID string) (rowWill, error) {
	var (
		w      willMessage
		qos    *int16
		retain *bool
		will   rowWill
	)
	err := tx.QueryRow(ctx, `
		SELECT will_topic, will_payload, will_qos, will_retain, will_properties, will_fire_at
		  FROM sessions WHERE client_id=$1
	`, clientID).Scan(&w.Topic, &w.Payload, &qos, &retain, &w.Props, &will.fireAt)
	if err != nil {
		return rowWill{}, err
	}
	if qos != nil {
		w.QoS = byte(*qos)
	}
	w.Retain = retain != nil && *retain
	will.res, err = e.publishTx(ctx, tx, publishCore{
		Topic: w.Topic, Payload: w.Payload, QoS: w.QoS, Retain: w.Retain, Properties: w.Props,
	})
	return will, err
}

func (e *Engine) afterRowWillPublished(ctx context.Context, will rowWill) {
	e.afterWillPublished(ctx, will.res)
	if e.metrics != nil && will.fireAt != nil {
		e.metrics.WillFireLatenessSeconds.Observe(max(time.Since(*will.fireAt).Seconds(), 0))
	}
}
