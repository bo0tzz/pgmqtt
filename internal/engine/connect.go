package engine

import (
	"context"
	"errors"
	"fmt"
	"math"
	"strconv"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/mochi-mqtt/server/v2/packets"

	mqttwire "github.com/bo0tzz/pgmqtt/internal/mqtt"
)

// MQTT v5 Connack reason codes used here:
//
//	0x00 Success
//	0x80 Unspecified error
//	0x84 Unsupported protocol version
//	0x85 Client identifier not valid
//	0x86 Bad username or password
//	0x87 Not authorized
//	0x8C Bad authentication method
const (
	cackSuccess             byte = 0x00
	cackUnsupportedProtocol byte = 0x84
	cackBadCredentials      byte = 0x86
	cackNotAuthorized       byte = 0x87
	cackClientIDInvalid     byte = 0x85
	cackUnspecified         byte = 0x80
	cackBadAuthMethod       byte = 0x8C
	cackTopicNameInvalid    byte = 0x90
)

func (c *Conn) handleConnect(ctx context.Context, pk *packets.Packet) error {
	// Reject anything that isn't a well-formed CONNECT (bad protocol name,
	// reserved bits, will-no-payload, etc.). mochi's ConnectValidate covers
	// MQTT-3.1.2-{1..N}; we close the socket without CONNACK because the
	// protocol level is untrusted at this point.
	// Two of mochi's checks are stricter than the spec, which requires
	// the password and the will payload to be *present* when their flags
	// are set, not non-empty [MQTT-3.1.2-9, -19]. A zero-length will
	// payload is how a client asks for its retained status to be cleared
	// when it dies. (An empty will topic, which mochi folds into the
	// same code, is caught by the topic check below.)
	code := pk.ConnectValidate()
	if code == packets.ErrProtocolViolationFlagNoPassword ||
		(code == packets.ErrProtocolViolationWillFlagNoPayload && pk.Connect.WillTopic != "") {
		code = packets.CodeSuccess
	}
	if code.Code != 0 {
		return fmt.Errorf("connect validate: %s", code.Reason)
	}
	pv := pk.ProtocolVersion
	if pv != mqttwire.ProtocolMQTT311 && pv != mqttwire.ProtocolMQTT5 {
		_ = c.writeConnackReject(pv, cackUnsupportedProtocol)
		return fmt.Errorf("protocol version %d unsupported", pv)
	}
	c.protocol = pv

	// Resolve client ID.
	//
	// v3.1.1 [MQTT-3.1.3-7]: empty client id is allowed only if Clean=1.
	// v5    [MQTT-3.1.3-6]:  empty client id requires CleanStart=1 AND
	//                       SessionExpiryInterval == 0 (or absent).
	//                       The server then assigns one and reflects it
	//                       back via AssignedClientIdentifier.
	clientID := pk.Connect.ClientIdentifier
	if clientID == "" {
		switch pv {
		case mqttwire.ProtocolMQTT5:
			seNonZero := pk.Properties.SessionExpiryIntervalFlag &&
				pk.Properties.SessionExpiryInterval != 0
			if !pk.Connect.Clean || seNonZero {
				_ = c.writeConnackReject(pv, cackClientIDInvalid)
				return fmt.Errorf("empty client id with clean_start=%v session_expiry=%v",
					pk.Connect.Clean, pk.Properties.SessionExpiryInterval)
			}
		default:
			if !pk.Connect.Clean {
				_ = c.writeConnackReject(pv, cackClientIDInvalid)
				return fmt.Errorf("empty client id with clean=false")
			}
		}
		clientID = "auto-" + uuid.NewString()
	}
	// Cap client_id length defensively. MQTT-5 allows arbitrary UTF-8
	// length, but storing absurd lengths bloats sessions/subscriptions
	// indexes and would push pg_notify payloads (which carry the
	// client_id for takeover/quota signals) past the 8 KB hard limit.
	if len(clientID) > 256 {
		_ = c.writeConnackReject(pv, cackClientIDInvalid)
		return fmt.Errorf("client id too long: %d bytes", len(clientID))
	}
	c.clientID = clientID
	c.cleanStart = pk.Connect.Clean
	clientKeepalive := time.Duration(pk.Connect.Keepalive) * time.Second
	c.keepalive = clientKeepalive
	// Server keepalive policy applies to v5 only, where CONNACK's Server
	// Keep Alive tells the client what it must now use. A v3.1.1 client
	// cannot be told: capping it silently means it keeps pinging at its
	// own interval, is cut off at 1.5x ours, fires its will, reconnects,
	// and does it again. Its keepalive is taken as given, 0 ("none")
	// included; a dead v3.1.1 peer is then found by TCP keepalive.
	keepaliveOverridden := false
	if pv == mqttwire.ProtocolMQTT5 {
		maxAllowedKeepalive := c.eng.maxAllowedKeepalive()
		if c.keepalive == 0 {
			c.keepalive = defaultKeepalive
			keepaliveOverridden = true
		}
		if c.keepalive > maxAllowedKeepalive {
			c.keepalive = maxAllowedKeepalive
			keepaliveOverridden = true
		}
	}

	// Reject MQTT 5 enhanced authentication. We don't advertise any
	// authentication method on CONNACK, so a client shouldn't send one;
	// if it does, MQTT-4.12.0-1 says we MAY return CONNACK 0x8C
	// (Bad authentication method). We do — silently ignoring the property
	// (current behaviour) is a spec hazard because the client thinks
	// password auth was bypassed in favour of its enhanced flow.
	if pv == mqttwire.ProtocolMQTT5 && len(pk.Properties.AuthenticationMethod) > 0 {
		_ = c.writeConnackReject(pv, cackBadAuthMethod)
		return fmt.Errorf("enhanced auth method %q not supported",
			pk.Properties.AuthenticationMethod)
	}

	// Authenticate. PGMQTT_ALLOW_ANONYMOUS=true skips this when no username
	// is supplied (still validates credentials when one is).
	username := string(pk.Connect.Username)
	password := string(pk.Connect.Password)
	if username != "" || !c.eng.cfg.AllowAnonymous {
		if err := Authenticate(ctx, c.eng.pool, username, password); err != nil {
			if !errors.Is(err, ErrAuthFailed) {
				return c.dropConnectOnInfraError("authenticate", err)
			}
			// Tick the per-IP auth-failure bucket so a stream of
			// bad-credential CONNECTs from a single source IP
			// eventually trips the penalty box (subsequent CONNECTs
			// are dropped pre-bcrypt). Done before the CONNACK
			// reject write so a connection refused mid-write still
			// counts towards the IP's failure budget.
			c.eng.recordAuthFailureFor(c.nc.RemoteAddr())
			_ = c.writeConnackReject(pv, cackBadCredentials)
			return err
		}
	}

	// Capture will from the CONNECT (decoded by codec).
	if pk.Connect.WillFlag {
		c.willTopic = pk.Connect.WillTopic
		c.willPayload = append([]byte(nil), pk.Connect.WillPayload...)
		c.willQoS = pk.Connect.WillQos
		c.willRetain = pk.Connect.WillRetain
		if pv == mqttwire.ProtocolMQTT5 {
			if b, err := propsToJSON(pk.Connect.WillProperties); err == nil {
				c.willProps = b
			}
			d := pk.Connect.WillProperties.WillDelayInterval
			c.willDelay = &d
		}
		// The will is published as an ordinary PUBLISH later, by code
		// that has no client to reject it to. A wildcard here would go
		// out as a topic name, and with will-retain would leave a
		// retained message no client is allowed to clear.
		if err := mqttwire.ValidateTopicName(c.willTopic); err != nil {
			if pv == mqttwire.ProtocolMQTT5 {
				_ = c.writeConnackReject(pv, cackTopicNameInvalid)
			}
			return fmt.Errorf("CONNECT will topic %q: %w", c.willTopic, err)
		}
	}
	// SessionExpiryInterval / ReceiveMaximum / MaximumPacketSize / TopicAliasMaximum (v5).
	if pv == mqttwire.ProtocolMQTT5 {
		// Only set sessionExpiry when the property was actually present
		// in the CONNECT — nil distinguishes "client said nothing" (which
		// the spec defines as 0) from "client said 0 explicitly," which
		// matters for the DISCONNECT increase-from-0 invalid-flag check
		// in handleGracefulDisconnect.
		if pk.Properties.SessionExpiryIntervalFlag {
			v := pk.Properties.SessionExpiryInterval
			c.sessionExpiry = &v
		}
		// [MQTT-3.1.2-25]: MaximumPacketSize=0 is a Protocol Error. mochi's
		// codec doesn't surface a presence flag for this property (a missing
		// property and value=0 both decode to MaximumPacketSize==0), so we
		// re-walk the raw CONNECT body to disambiguate. A present-and-zero
		// would otherwise disable our outbound size cap entirely
		// (c.write treats c.maxPacketSize==0 as "unlimited").
		present, mps, err := mqttwire.V5ConnectMaximumPacketSize(c.reader.LastConnectBody)
		if err != nil {
			_ = c.writeConnackReject(pv, cackUnspecified)
			return fmt.Errorf("parse CONNECT mps: %w", err)
		}
		if present && mps == 0 {
			_ = c.writeConnackReject(pv, 0x95) // Packet too large
			return fmt.Errorf("CONNECT MaximumPacketSize=0 is a Protocol Error")
		}
		c.maxPacketSize = pk.Properties.MaximumPacketSize
		c.receiveMaximum = pk.Properties.ReceiveMaximum
		c.topicAliasMaximumOut = pk.Properties.TopicAliasMaximum
		if c.topicAliasMaximumOut > 0 {
			c.aliasOut = make(map[string]uint16)
		}
	}
	if c.receiveMaximum == 0 {
		c.receiveMaximum = 65535 // [MQTT-3.1.2-26] default
	}
	// Honor the client's ReceiveMaximum but never allocate more than
	// `maxConcurrentInflight` slots — even at the spec default of 65535
	// per v5 Conn, this is purely server-side memory and a runaway
	// outbound queue is a bigger risk than capping a client's
	// theoretical inflight ceiling.
	inflightCap := int(c.receiveMaximum)
	if inflightCap > maxConcurrentInflight {
		inflightCap = maxConcurrentInflight
	}
	c.inflight = make(chan struct{}, inflightCap)
	c.drainKick = make(chan struct{}, 1)

	// Lift the pre-CONNECT 1 MiB inbound size cap to the configured
	// server policy (PGMQTT_MAX_PACKET_SIZE; default 16 MiB). The
	// client's CONNECT MaximumPacketSize property only governs what WE
	// send TO them (handled in c.write), not what we accept from them;
	// the inbound cap is purely server policy.
	inboundCap := c.eng.maxPacketSize()
	if inboundCap <= 0 {
		// "No cap" means the protocol's own limit, not the pre-CONNECT
		// one the reader would otherwise keep.
		inboundCap = mqttwire.MaxPacketSize
	}
	c.reader.SetMaxPacketSize(uint32(inboundCap))
	if ws, ok := c.nc.(*wsConnAdapter); ok {
		ws.ws.SetReadLimit(int64(inboundCap) + wsFrameAllowance)
	}

	// Take ownership in a single transaction.
	prevBroker, prevToken, newSession, err := c.takeOwnershipAndRegister(ctx, pk)
	if err != nil {
		return c.dropConnectOnInfraError("take ownership", err)
	}
	c.eng.logger.Debug("takeover", "client", c.clientID,
		"prev_broker", prevBroker, "new_broker", c.eng.BrokerID(),
		"new_session", newSession)

	// Notify the prior owner Pod (if any and different) so it can close
	// the stale socket. prevToken pins which Conn over there is stale —
	// the receiver shuts down only the Conn whose sessionToken == prevToken
	// so that a late-arriving notification can't kill a Conn that has
	// since been re-taken-over back to that Pod.
	if prevBroker != uuid.Nil && prevBroker != c.eng.BrokerID() {
		if err := c.eng.takeover.NotifyTakeover(ctx, prevBroker, c.clientID, prevToken); err != nil {
			c.eng.logger.Warn("takeover notify", "prev", prevBroker, "err", err)
		}
	}

	// Clean-start drops any persisted state from a prior session, and
	// in any case we cancel pending will + session-expiry timers (the
	// client beat the timer to reconnect). All three writes share one
	// tx so a partial failure can't leave (e.g.) orphan subscriptions
	// after a "session is gone" CONNACK or, conversely, the prior
	// will_fire_at active after a successful clean reconnect.
	cleanupStart := time.Now()
	tx, err := c.eng.beginTxTimed(ctx, pgx.TxOptions{})
	if err != nil {
		return c.dropConnectOnInfraError("session cleanup", err)
	}
	defer tx.Rollback(ctx)
	if c.cleanStart {
		if err := deleteSessionState(ctx, tx, c.clientID); err != nil {
			return c.dropConnectOnInfraError("session cleanup", err)
		}
	}
	if _, err := tx.Exec(ctx,
		`UPDATE sessions SET will_fire_at=NULL, session_expires_at=NULL WHERE client_id=$1`,
		c.clientID); err != nil {
		return c.dropConnectOnInfraError("session cleanup", err)
	}
	if err := tx.Commit(ctx); err != nil {
		return c.dropConnectOnInfraError("session cleanup", err)
	}
	c.eng.logSlowStage("connect", "session_cleanup", time.Since(cleanupStart), "client", c.clientID)

	sessionPresent := !c.cleanStart && !newSession

	cack := &packets.Packet{
		FixedHeader:    packets.FixedHeader{Type: packets.Connack},
		SessionPresent: sessionPresent,
		ReasonCode:     cackSuccess,
	}
	if pv == mqttwire.ProtocolMQTT5 {
		// Echo a few reasonable server caps; nothing exotic.
		cack.Properties.MaximumQos = 2
		cack.Properties.MaximumQosFlag = true
		cack.Properties.RetainAvailable = 1
		cack.Properties.RetainAvailableFlag = true
		cack.Properties.WildcardSubAvailable = 1
		cack.Properties.WildcardSubAvailableFlag = true
		cack.Properties.SubIDAvailable = 1
		cack.Properties.SubIDAvailableFlag = true
		cack.Properties.SharedSubAvailable = 0
		cack.Properties.SharedSubAvailableFlag = true
		if pk.Connect.ClientIdentifier == "" {
			cack.Properties.AssignedClientID = c.clientID
		}
		if keepaliveOverridden {
			cack.Properties.ServerKeepAlive = uint16(c.keepalive / time.Second)
			cack.Properties.ServerKeepAliveFlag = true
		}
		cack.Properties.ReceiveMaximum = c.eng.serverReceiveMaximum()
		cack.Properties.TopicAliasMaximum = c.eng.serverTopicAliasMaximum()
		// Advertise our inbound MaximumPacketSize so well-behaved
		// clients don't blast a 50 MiB PUBLISH and then get a surprise
		// DISCONNECT 0x95. Spec default if absent is 256 MiB; we cap
		// well below that. Skip advertising when policy is "no cap".
		if cap := c.eng.maxPacketSize(); cap > 0 {
			cack.Properties.MaximumPacketSize = uint32(cap)
		}
	}
	if err := c.write(cack); err != nil {
		return err
	}

	// A resumed session first gets back what it had in flight, then the
	// sender takes over and works through the queued backlog and
	// whatever arrives after it, in order.
	if !c.cleanStart {
		// QoS 2 publishes the client sent on an earlier connection and
		// has not released yet still count against our Receive Maximum,
		// and their PUBRELs will count them back down.
		var awaitingRelease int32
		if err := c.eng.pool.QueryRow(ctx,
			`SELECT count(*) FROM inbound_qos2 WHERE client_id=$1`, c.clientID).Scan(&awaitingRelease); err != nil {
			c.eng.logger.Warn("count inbound qos2", "client", c.clientID, "err", err)
		}
		c.inboundInflight.Store(awaitingRelease)
		if err := c.resumeInflight(ctx); err != nil {
			c.eng.logger.Warn("resume in-flight deliveries", "client", c.clientID, "err", err)
			if c.eng.metrics != nil {
				c.eng.metrics.DrainSessionQueueFailuresTotal.WithLabelValues("reconnect").Inc()
			}
		} else if c.eng.metrics != nil {
			c.eng.metrics.DrainSessionQueueTotal.WithLabelValues("reconnect").Inc()
		}
	}

	// Registered on the engine WaitGroup so shutdown waits for it before
	// the pool is closed.
	c.senderActive.Store(true)
	c.eng.wg.Add(1)
	go func() {
		defer c.eng.wg.Done()
		c.runSender(ctx)
	}()
	c.KickDrain()
	return nil
}

// errConnectInfra marks a CONNECT that failed on broker-side infrastructure
// (Postgres unreachable, pool closed, query timeout, engine shutting down)
// rather than on anything the client sent.
var errConnectInfra = errors.New("connect dropped on infrastructure error")

// dropConnectOnInfraError handles a CONNECT that failed for reasons that
// are ours, not the client's. We close the socket WITHOUT a CONNACK:
//
//   - A CONNACK reject is a verdict on the client's request, and every
//     reject code is treated as final by common client libraries. MQTT.js
//     (zigbee2mqtt, Home Assistant add-ons, Node-RED) sets
//     reconnectSuppressed on ANY non-zero CONNACK reason code — 0x88
//     Server unavailable included — and never retries unless the app
//     opted into reconnectOnConnackError, which zigbee2mqtt doesn't
//     (#43). A bare socket close is the one outcome every client's
//     normal reconnect/backoff path handles.
//   - Nothing is recorded against the client's IP: a DB blip during a
//     reconnect storm must not land a NAT'd fleet in the penalty box
//     for 60 s after Postgres is back.
//   - Counted under connect_dropped_total{reason="db_error"} rather than
//     auth_failures_total, so an outage doesn't read as credential
//     stuffing on the dashboard.
//
// Both MQTT 3.1.1 [MQTT-3.1.4-1] and 5.0 [MQTT-3.1.4-6] allow the server
// to close the Network Connection without sending a CONNACK.
func (c *Conn) dropConnectOnInfraError(stage string, err error) error {
	if c.eng.metrics != nil {
		c.eng.metrics.ConnectDroppedTotal.WithLabelValues("db_error").Inc()
	}
	c.eng.logger.Warn("connect dropped on database error; closing without CONNACK so the client retries",
		"client", c.clientID, "remote", c.nc.RemoteAddr(), "stage", stage, "err", err)
	return fmt.Errorf("%w: %s: %v", errConnectInfra, stage, err)
}

func (c *Conn) writeConnackReject(pv byte, reason byte) error {
	if c.eng.metrics != nil {
		c.eng.metrics.AuthFailuresTotal.WithLabelValues(authReasonLabel(reason)).Inc()
	}
	// Per [MQTT-3.1.4-5], when the protocol version is unsupported or
	// otherwise unknown, send a v3.1.1-shaped CONNACK with reason 0x01.
	// Echoing back the client's raw `pv` byte (which could be 0xFF or any
	// garbage) would produce a malformed wire CONNACK from the client's
	// point of view, so coerce to a valid version for the encoder.
	wirePV := pv
	if wirePV != mqttwire.ProtocolMQTT311 && wirePV != mqttwire.ProtocolMQTT5 {
		wirePV = mqttwire.ProtocolMQTT311
	}
	pk := &packets.Packet{
		FixedHeader:     packets.FixedHeader{Type: packets.Connack},
		ProtocolVersion: wirePV,
		ReasonCode:      reason,
	}
	if wirePV != mqttwire.ProtocolMQTT5 {
		// v3.1.1 has its own CONNACK return-code enum; map a few.
		switch reason {
		case cackBadCredentials:
			pk.ReasonCode = 0x04
		case cackNotAuthorized:
			pk.ReasonCode = 0x05
		case cackUnsupportedProtocol:
			pk.ReasonCode = 0x01
		case cackClientIDInvalid:
			pk.ReasonCode = 0x02
		default:
			pk.ReasonCode = 0x03
		}
	}
	c.protocol = wirePV
	return c.write(pk)
}

func authReasonLabel(reason byte) string {
	switch reason {
	case cackBadCredentials:
		return "bad_credentials"
	case cackNotAuthorized:
		return "not_authorized"
	case cackBadAuthMethod:
		return "bad_auth_method"
	case cackClientIDInvalid:
		return "client_id_invalid"
	case cackUnsupportedProtocol:
		return "unsupported_protocol"
	case cackTopicNameInvalid:
		return "topic_name_invalid"
	default:
		return "other"
	}
}

// takeOwnershipAndRegister takes the sessions row and then registers this
// Conn locally, in the same order as any other CONNECT for the client on
// this broker (see lockConnect).
func (c *Conn) takeOwnershipAndRegister(ctx context.Context, pk *packets.Packet) (prevBroker uuid.UUID, prevToken uuid.UUID, newSession bool, err error) {
	unlock := c.eng.lockConnect(c.clientID)
	defer unlock()

	start := time.Now()
	prevBroker, prevToken, newSession, err = c.takeOwnership(ctx, pk)
	c.eng.logSlowStage("connect", "take_ownership", time.Since(start), "client", c.clientID)
	if err != nil {
		return uuid.Nil, uuid.Nil, false, err
	}
	if hook := c.eng.afterOwnership; hook != nil {
		hook(c.clientID)
	}
	// If the prior owner was this broker, close its Conn. Marked as
	// taken over so that its finish suppresses the will: a same-pod
	// takeover is also a session migration, not the client dying
	// (MQTT-3.1.2.5).
	if prev := c.eng.registerConn(c.clientID, c); prev != nil {
		prev.takenOver.Store(true)
		prev.shutdown()
	}
	return prevBroker, prevToken, newSession, nil
}

// takeOwnership performs the CONNECT take-over upsert. Returns the previous
// broker_id (uuid.Nil if first session), the previous session_token (uuid.Nil
// if no prior session), and whether this is a brand-new row.
//
// Every takeOwnership rotates the row's session_token so a peer's stale
// finish can guard its DELETE on the token captured at takeover
// time and roll back instead of wiping the new conn's row. The previous
// token is also handed back so NotifyTakeover can target only the truly
// stale Conn on the prior owner pod (and not a newer Conn that might have
// since been re-taken-over back). Token is stored on Conn.sessionToken
// for finish to read later.
func (c *Conn) takeOwnership(ctx context.Context, pk *packets.Packet) (prevBroker uuid.UUID, prevToken uuid.UUID, newSession bool, err error) {
	self := c.eng.BrokerID()
	tx, err := c.eng.beginTxTimed(ctx, pgx.TxOptions{})
	if err != nil {
		return uuid.Nil, uuid.Nil, false, err
	}
	defer tx.Rollback(ctx)

	expiry := defaultExpiryFor(pk)
	var willPayload []byte
	if c.willTopic != "" {
		willPayload = c.willPayload
	}

	var existed bool
	var existingBroker *uuid.UUID
	var existingToken *uuid.UUID
	var newToken uuid.UUID
	// expired and will_due are the janitor's tests (expireSessions,
	// fireDueWill, repairSessions) on the clock that wrote the times, so
	// CONNECT and the janitor agree whichever reaches the row first.
	var connected, expired, willDue, hasWill bool
	var endsWithConn, willImmediate bool
	for {
		err = tx.QueryRow(ctx, `
			SELECT broker_id, session_token, connected,
			       COALESCE(session_expires_at <= now(), false) OR COALESCE(expiry_interval = 0, false),
			       COALESCE(will_fire_at <= now(), true),
			       will_topic IS NOT NULL,
			       COALESCE(expiry_interval = 0, false),
			       COALESCE(will_delay, 0) = 0
			  FROM sessions WHERE client_id=$1 FOR UPDATE`, c.clientID).
			Scan(&existingBroker, &existingToken, &connected, &expired, &willDue, &hasWill,
				&endsWithConn, &willImmediate)
		if err == nil {
			existed = true
			break
		}
		if !errors.Is(err, pgx.ErrNoRows) {
			return uuid.Nil, uuid.Nil, false, err
		}
		// FOR UPDATE locks nothing when there is no row, so two CONNECTs
		// for a new client can both get here. The INSERT of the second
		// waits for the first to commit and then inserts nothing; the row
		// is there for its next SELECT.
		err = tx.QueryRow(ctx, `
			INSERT INTO sessions
			    (client_id, broker_id, connected, protocol_version, clean_start, expiry_interval,
			     will_topic, will_payload, will_qos, will_retain, will_delay, will_properties,
			     session_token)
			VALUES ($1, $2, true, $3, $4, $5, $6, $7, $8, $9, $10, $11, gen_random_uuid())
			ON CONFLICT (client_id) DO NOTHING
			RETURNING session_token
		`,
			c.clientID, self, c.protocol, c.cleanStart, expiry,
			nullStr(c.willTopic), willPayload, nullByte(c.willQoS, c.willTopic != ""),
			nullBool(c.willRetain, c.willTopic != ""), willDelaySeconds(pk),
			nullJSON(c.willProps),
		).Scan(&newToken)
		if err == nil {
			break
		}
		if !errors.Is(err, pgx.ErrNoRows) {
			return uuid.Nil, uuid.Nil, false, err
		}
	}
	if existingBroker != nil {
		prevBroker = *existingBroker
	}
	if existingToken != nil {
		prevToken = *existingToken
	}

	// A connected row's timers are not read: AttestOwnedSessions restores
	// ownership after a wrong reap and leaves them, so they can be stale
	// while the client is live. What its connection asked for at CONNECT
	// is read: that connection ends here, whoever holds it.
	away := existed && !connected
	superseded := existed && connected
	ended := away && expired || superseded && endsWithConn
	willOwed := away && (willDue || expired) ||
		superseded && (endsWithConn || willImmediate && (c.cleanStart || grillTakeoverWill()))
	// The row of a connection on this broker that has read its DISCONNECT
	// holds the will until that connection's end is recorded, which waits
	// for the lock held here.
	if prev, ok := c.eng.ConnFor(c.clientID); ok && superseded && existingToken != nil &&
		prev.sessionToken == *existingToken && prev.willDiscarded.Load() {
		willOwed = false
	}
	var owedWill *rowWill
	if hasWill && willOwed {
		// [MQTT-3.1.2-8]. Published before the row is rewritten and
		// before CONNACK, so that it precedes whatever the new
		// connection publishes: a retained "offline" must not land on
		// top of the client's next "online".
		owedWill, err = c.publishOwedWill(ctx, tx)
		if err != nil {
			return uuid.Nil, uuid.Nil, false, err
		}
	}
	if ended {
		// [MQTT-4.1.0-2]: the session is over, whether or not a janitor
		// has swept it yet. Its row is kept and rewritten below: another
		// CONNECT for this client may be waiting for the row's lock, and
		// one that waited for a row that was then deleted would see no
		// row at all, not the one inserted in its place.
		if err := deleteSessionState(ctx, tx, c.clientID); err != nil {
			return uuid.Nil, uuid.Nil, false, err
		}
	}

	if existed {
		err = tx.QueryRow(ctx, `
			UPDATE sessions SET
				broker_id=$2,
				connected=true,
				protocol_version=$3,
				clean_start=$4,
				expiry_interval=$5,
				will_topic=$6,
				will_payload=$7,
				will_qos=$8,
				will_retain=$9,
				will_delay=$10,
				will_properties=$11,
				will_fire_at=NULL,
				will_retry_at=NULL,
				session_expires_at=NULL,
				session_token=gen_random_uuid(),
				last_seen=now()
			WHERE client_id=$1
			RETURNING session_token
		`,
			c.clientID, self, c.protocol, c.cleanStart, expiry,
			nullStr(c.willTopic), willPayload, nullByte(c.willQoS, c.willTopic != ""),
			nullBool(c.willRetain, c.willTopic != ""), willDelaySeconds(pk),
			nullJSON(c.willProps),
		).Scan(&newToken)
		if err != nil {
			return uuid.Nil, uuid.Nil, false, err
		}
	}
	if err := tx.Commit(ctx); err != nil {
		return uuid.Nil, uuid.Nil, false, err
	}
	c.sessionToken = newToken
	if owedWill != nil {
		c.eng.afterRowWillPublished(ctx, *owedWill)
	}
	if ended && c.eng.metrics != nil {
		c.eng.metrics.SessionsExpired.Inc()
	}
	return prevBroker, prevToken, !existed || ended, nil
}

// deleteSessionState deletes what a session owns and keeps its row, for a
// new session that starts on the same row.
func deleteSessionState(ctx context.Context, tx pgx.Tx, clientID string) error {
	// inbound_qos2 too: a stale row there would swallow a QoS 2 PUBLISH of
	// the new session that reuses the packet id (ON CONFLICT DO NOTHING in
	// publishTx).
	for _, q := range []string{
		`DELETE FROM subscriptions WHERE client_id=$1`,
		`DELETE FROM deliveries WHERE client_id=$1`,
		`DELETE FROM inbound_qos2 WHERE client_id=$1`,
	} {
		if _, err := tx.Exec(ctx, q, clientID); err != nil {
			return err
		}
	}
	return nil
}

// owedWillTimeout is well under connectTimeout: a will that cannot be
// published may cost the reconnecting client this long, not its CONNECT.
const owedWillTimeout = 3 * time.Second

// publishOwedWill publishes the will that the row holds from a connection
// that is over, in a savepoint. If the publish fails the will is dropped
// and (nil, nil) returned: a client whose old will cannot be published
// must still be able to connect. An error means tx is no longer usable.
func (c *Conn) publishOwedWill(ctx context.Context, tx pgx.Tx) (*rowWill, error) {
	sp, err := tx.Begin(ctx)
	if err != nil {
		return nil, err
	}
	limited := &deadlineTx{Tx: sp, deadline: time.Now().Add(owedWillTimeout)}
	will, err := c.eng.publishRowWill(ctx, limited, c.clientID)
	if err == nil {
		_, err = sp.Exec(ctx, `SET LOCAL statement_timeout TO DEFAULT`)
	}
	if err != nil {
		// Rolling back to the savepoint also undoes its SET LOCAL.
		if rerr := sp.Rollback(ctx); rerr != nil {
			return nil, errors.Join(err, rerr)
		}
		c.eng.logger.Error("will owed by the previous connection could not be published; dropped",
			"client", c.clientID, "err", err)
		c.eng.countWillPublishFailed()
		if c.eng.metrics != nil {
			c.eng.metrics.WillsDroppedAtConnectTotal.Inc()
		}
		return nil, nil
	}
	if err := sp.Commit(ctx); err != nil {
		return nil, err
	}
	return &will, nil
}

// deadlineTx gives all statements run through it one shared deadline,
// enforced by Postgres: each gets what is left as its statement_timeout.
// Cancelling a context instead would close the connection, and with it
// the transaction around the savepoint.
type deadlineTx struct {
	pgx.Tx
	deadline time.Time
}

func (d *deadlineTx) limit(ctx context.Context) error {
	left := time.Until(d.deadline).Milliseconds()
	if left <= 0 {
		return context.DeadlineExceeded
	}
	_, err := d.Tx.Exec(ctx, `SELECT set_config('statement_timeout', $1, true)`, strconv.FormatInt(left, 10))
	return err
}

func (d *deadlineTx) Exec(ctx context.Context, sql string, args ...any) (pgconn.CommandTag, error) {
	if err := d.limit(ctx); err != nil {
		return pgconn.CommandTag{}, err
	}
	return d.Tx.Exec(ctx, sql, args...)
}

func (d *deadlineTx) Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error) {
	if err := d.limit(ctx); err != nil {
		return nil, err
	}
	return d.Tx.Query(ctx, sql, args...)
}

func (d *deadlineTx) QueryRow(ctx context.Context, sql string, args ...any) pgx.Row {
	if err := d.limit(ctx); err != nil {
		return errRow{err}
	}
	return d.Tx.QueryRow(ctx, sql, args...)
}

type errRow struct{ err error }

func (r errRow) Scan(...any) error { return r.err }

func defaultExpiryFor(pk *packets.Packet) *int32 {
	if pk.ProtocolVersion == mqttwire.ProtocolMQTT5 {
		// v5 SessionExpiryInterval; 0 = no persistence beyond network connection.
		// Spec field is uint32. The DB column expiry_interval is INT (int32);
		// values > MaxInt32 are absurd in practice (~68 years) so clamp to
		// MaxInt32. The in-memory sessionExpiry preserves the full uint32
		// range — this just bounds what we persist for record-keeping.
		v := clampUint32ToInt32(pk.Properties.SessionExpiryInterval)
		return &v
	}
	if pk.Connect.Clean {
		zero := int32(0)
		return &zero
	}
	return nil // v3.1.1 clean=false → infinite
}

func willDelaySeconds(pk *packets.Packet) *int32 {
	if pk.ProtocolVersion != mqttwire.ProtocolMQTT5 {
		return nil
	}
	if !pk.Connect.WillFlag {
		return nil
	}
	v := clampUint32ToInt32(pk.Connect.WillProperties.WillDelayInterval)
	return &v
}

// clampUint32ToInt32 clamps a uint32 to [0, MaxInt32] for storage in an
// INT column. Any value above MaxInt32 (~68 years in seconds) becomes
// MaxInt32 — for the SessionExpiryInterval / WillDelayInterval use case
// this is functionally equivalent to "indefinite" anyway.
func clampUint32ToInt32(v uint32) int32 {
	if v > uint32(math.MaxInt32) {
		return math.MaxInt32
	}
	return int32(v)
}

func nullStr(s string) any {
	if s == "" {
		return nil
	}
	return s
}
func nullByte(v byte, present bool) any {
	if !present {
		return nil
	}
	return v
}
func nullBool(v bool, present bool) any {
	if !present {
		return nil
	}
	return v
}
func nullJSON(b []byte) any {
	if len(b) == 0 {
		return nil
	}
	return b
}
