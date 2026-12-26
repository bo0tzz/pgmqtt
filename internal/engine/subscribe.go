package engine

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/mochi-mqtt/server/v2/packets"

	mqttwire "github.com/bo0tzz/pgmqtt/internal/mqtt"
)

// SUBACK reason codes. 3.1.1 allows only the first four [MQTT-3.9.3-2].
const (
	subackQoS0               byte = 0x00
	subackQoS1               byte = 0x01
	subackQoS2               byte = 0x02
	subackUnspec             byte = 0x80
	subackTopicFilterInvalid byte = 0x8F
	subackSharedSubNotSupp   byte = 0x9E
)

const sharedFilterPrefix = "$share/"

// errMalformedFilter closes a 3.1.1 connection. It is the client's error,
// so the read loop does not warn about it.
var errMalformedFilter = errors.New("subscribe: malformed topic filter")

func (c *Conn) handleSubscribe(ctx context.Context, pk *packets.Packet) error {
	// [MQTT-3.8.3-2]: SUBSCRIBE MUST contain at least one Topic Filter.
	// A zero-filter SUBSCRIBE previously produced an empty SUBACK, which
	// some clients treat as "all filters accepted" and silently never
	// receive any messages.
	if len(pk.Filters) == 0 {
		// 3.1.1 has no server-sent DISCONNECT.
		if c.protocol == mqttwire.ProtocolMQTT5 {
			_ = c.write(&packets.Packet{
				FixedHeader: packets.FixedHeader{Type: packets.Disconnect},
				ReasonCode:  0x82, // Protocol Error
			})
		}
		return errors.New("SUBSCRIBE with zero filters")
	}

	// [MQTT-4.7.1-2], [MQTT-4.7.1-3] with [MQTT-4.8.0-1]: 3.1.1 has no
	// SUBACK code for a malformed filter, so the connection is closed,
	// before anything from the packet is stored.
	if c.protocol != mqttwire.ProtocolMQTT5 {
		for _, f := range pk.Filters {
			if err := mqttwire.ValidateTopicFilter(f.Filter); err != nil {
				return fmt.Errorf("%w: %q", errMalformedFilter, f.Filter)
			}
		}
	}

	tx, err := c.eng.beginTxTimed(ctx, pgx.TxOptions{})
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)

	// The row is locked until the commit, so that these subscriptions
	// land wholly before or wholly after a discard of the session's state
	// (deleteSessionState). One that committed in the middle of a discard
	// would outlive it, and what was queued for it meanwhile would carry
	// the generation from before and never be sent.
	//
	// The token says which side of a discard this is: after a takeover
	// the session is another connection's, and so are its subscriptions.
	var generation int64
	err = tx.QueryRow(ctx, `
		SELECT generation FROM sessions
		 WHERE client_id=$1 AND session_token=$2
		   FOR SHARE
	`, c.clientID, c.sessionToken).Scan(&generation)
	if errors.Is(err, pgx.ErrNoRows) {
		return c.superseded(errNotOwner)
	}
	if err != nil {
		return err
	}

	subID := 0
	if c.protocol == mqttwire.ProtocolMQTT5 && len(pk.Properties.SubscriptionIdentifier) > 0 {
		// [MQTT-3.8.2.1.2 / Reason Code 0x91]: a SUBSCRIBE Properties may
		// carry at most one SubscriptionIdentifier, range 1..268435455.
		// Multiple, zero, or out-of-range values are a Protocol Error
		// → DISCONNECT 0x82. Previously we silently took [0] and ignored
		// the rest, which gave non-conforming clients undefined dispatch.
		if len(pk.Properties.SubscriptionIdentifier) > 1 {
			_ = c.write(&packets.Packet{
				FixedHeader: packets.FixedHeader{Type: packets.Disconnect},
				ReasonCode:  0x82, // Protocol Error
			})
			return errors.New("subscribe: multiple SubscriptionIdentifier")
		}
		v := pk.Properties.SubscriptionIdentifier[0]
		if v <= 0 || v > 268435455 {
			_ = c.write(&packets.Packet{
				FixedHeader: packets.FixedHeader{Type: packets.Disconnect},
				ReasonCode:  0x82, // Protocol Error
			})
			return errors.New("subscribe: SubscriptionIdentifier out of range")
		}
		subID = v
	}

	codes := make([]byte, 0, len(pk.Filters))
	type retainedDispatch struct {
		filter string
		opts   subscriptionOpts
	}
	var dispatches []retainedDispatch

	for _, f := range pk.Filters {
		filter := f.Filter
		// Shared subscriptions are not implemented (CONNACK says so on
		// 5.0), and every filter under $share/ is reserved for them, also
		// one that is not a complete $share/{group}/{filter}.
		if strings.HasPrefix(filter, sharedFilterPrefix) {
			if c.protocol == mqttwire.ProtocolMQTT5 {
				codes = append(codes, subackSharedSubNotSupp)
			} else {
				codes = append(codes, subackUnspec)
			}
			continue
		}
		if err := mqttwire.ValidateTopicFilter(filter); err != nil {
			codes = append(codes, subackTopicFilterInvalid)
			continue
		}
		if max := c.eng.maxFilterLevels; max > 0 && strings.Count(filter, "/")+1 > max {
			if c.protocol == mqttwire.ProtocolMQTT5 {
				codes = append(codes, subackTopicFilterInvalid)
			} else {
				codes = append(codes, subackUnspec)
			}
			continue
		}
		opts := subscriptionOpts{
			QoS:               f.Qos,
			NoLocal:           f.NoLocal,
			RetainAsPublished: f.RetainAsPublished,
			RetainHandling:    f.RetainHandling,
			SubscriptionID:    subID,
		}
		// xmax=0 marks an INSERT; non-zero marks an UPDATE. We need this for
		// retain handling option 1 ("send retained only on new subscription").
		var subWasNew bool
		if err := tx.QueryRow(ctx, `
			INSERT INTO subscriptions
			    (client_id, topic_filter, qos, no_local, retain_as_published, retain_handling, subscription_id)
			VALUES ($1, $2, $3, $4, $5, $6, $7)
			ON CONFLICT (client_id, filter_hash) DO UPDATE SET
			    qos=EXCLUDED.qos,
			    no_local=EXCLUDED.no_local,
			    retain_as_published=EXCLUDED.retain_as_published,
			    retain_handling=EXCLUDED.retain_handling,
			    subscription_id=EXCLUDED.subscription_id
			WHERE subscriptions.topic_filter = EXCLUDED.topic_filter
			RETURNING (xmax = 0) AS new_row
		`, c.clientID, filter, f.Qos, f.NoLocal, f.RetainAsPublished, f.RetainHandling, nullInt(opts.SubscriptionID)).Scan(&subWasNew); err != nil {
			return err
		}
		switch f.Qos {
		case 0:
			codes = append(codes, subackQoS0)
		case 1:
			codes = append(codes, subackQoS1)
		case 2:
			codes = append(codes, subackQoS2)
		default:
			codes = append(codes, subackUnspec)
		}
		// Retain handling:
		//   0 = send retained on subscribe (always)
		//   1 = send retained only on a new subscription
		//   2 = never send retained on subscribe
		shouldDispatchRetained := false
		switch f.RetainHandling {
		case 0:
			shouldDispatchRetained = true
		case 1:
			shouldDispatchRetained = subWasNew
		case 2:
			shouldDispatchRetained = false
		}
		if shouldDispatchRetained {
			dispatches = append(dispatches, retainedDispatch{filter: filter, opts: opts})
		}
	}

	if err := tx.Commit(ctx); err != nil {
		return err
	}

	resp := &packets.Packet{
		FixedHeader: packets.FixedHeader{Type: packets.Suback},
		PacketID:    pk.PacketID,
		ReasonCodes: codes,
	}
	if err := c.write(resp); err != nil {
		return err
	}
	if c.eng.metrics != nil {
		c.eng.metrics.SubscribesTotal.Inc()
	}

	for _, d := range dispatches {
		if err := c.dispatchRetainedForFilter(ctx, d.filter, d.opts, generation); err != nil {
			// SUBACK already left the broker; the client cannot distinguish
			// "no retained existed" from "retained existed but failed to
			// deliver." Surface the counter so an operator can alert when
			// retained-replay is silently broken for a subscriber.
			c.eng.logger.Error("retained dispatch failed (post-SUBACK)",
				"client", c.clientID, "filter", logTopic(d.filter), "err", err)
			if c.eng.metrics != nil {
				c.eng.metrics.RetainedDispatchFailedTotal.Inc()
			}
		}
	}
	return nil
}

type subscriptionOpts struct {
	QoS               byte
	NoLocal           bool
	RetainAsPublished bool
	RetainHandling    byte
	SubscriptionID    int
}

// dispatchRetainedForFilter sends every retained message matching filter to
// this Conn as a PUBLISH (with retain=1 unless RetainAsPublished overrides it
// — but only published-not-as-retained logic applies for fresh sends; for
// retained-on-subscribe we always set retain=1 per [MQTT-3.3.1-8]).
//
// generation is the session's when the subscription was stored.
func (c *Conn) dispatchRetainedForFilter(ctx context.Context, filter string, opts subscriptionOpts, generation int64) error {
	// [MQTT-3.3.2.3.3]: filter out expired retained rows here, not just at
	// janitor sweep time. The janitor runs every 5s, so without this
	// filter a SUBSCRIBE landing during the window between expiry and
	// sweep would replay an expired retained — and worse, would forward
	// the original MessageExpiryInterval verbatim instead of the
	// remaining budget. SELECT expires_at so we can rewrite MEI on the
	// outgoing PUBLISH.
	rows, err := c.eng.pool.Query(ctx, `
		SELECT topic, payload, qos, properties, expires_at
		  FROM retained
		 WHERE mqtt_topic_match($1, topic)
		   AND (expires_at IS NULL OR expires_at > now())
	`, filter)
	if err != nil {
		return err
	}
	defer rows.Close()

	type retained struct {
		topic     string
		payload   []byte
		qos       int
		props     []byte
		expiresAt *time.Time
	}
	var batch []retained
	for rows.Next() {
		var r retained
		if err := rows.Scan(&r.topic, &r.payload, &r.qos, &r.props, &r.expiresAt); err != nil {
			return err
		}
		batch = append(batch, r)
	}
	if err := rows.Err(); err != nil {
		return err
	}

	queued := false
	for _, r := range batch {
		effectiveQoS := byte(r.qos)
		if opts.QoS < effectiveQoS {
			effectiveQoS = opts.QoS
		}
		pk := &packets.Packet{
			FixedHeader: packets.FixedHeader{Type: packets.Publish, Retain: true, Qos: effectiveQoS},
			TopicName:   r.topic,
			Payload:     r.payload,
		}
		if len(r.props) > 0 {
			var p packets.Properties
			if err := json.Unmarshal(r.props, &p); err == nil {
				pk.Properties = p
			}
		}
		// v5: rewrite MessageExpiryInterval to the remaining budget so a
		// subscriber joining N seconds after the retained PUBLISH sees
		// MEI-N, not the original MEI. Mirrors deliver.go:154-160.
		if r.expiresAt != nil && c.protocol == mqttwire.ProtocolMQTT5 {
			remaining := time.Until(*r.expiresAt).Seconds()
			if remaining < 1 {
				remaining = 1
			}
			pk.Properties.MessageExpiryInterval = uint32(remaining)
		}
		if opts.SubscriptionID != 0 && c.protocol == mqttwire.ProtocolMQTT5 {
			pk.Properties.SubscriptionIdentifier = []int{opts.SubscriptionID}
		}
		if effectiveQoS > 0 {
			// Queued like any other QoS>0 delivery, so that it goes out
			// under the client's Receive Maximum and is resent if the
			// connection drops first. The sender picks it up below.
			if err := c.queueRetained(ctx, r.topic, r.payload, effectiveQoS, r.props, generation); err != nil {
				return err
			}
			queued = true
			continue
		}
		if err := c.write(pk); err != nil {
			if errors.Is(err, errPacketTooLarge) {
				// Too big for this client; the rest may still fit.
				c.eng.metrics.ObserveDeliveryDropped("oversized")
				continue
			}
			return err
		}
	}
	if queued {
		c.KickDrain()
	}
	return nil
}

// queueRetained queues one retained message for this client alone: a
// messages row of its own and a deliveries row marked retained, so the
// PUBLISH carries RETAIN=1 [MQTT-3.3.1-8].
//
// generation is the one read with the subscription, not the row's now:
// the replay runs after the SUBSCRIBE has committed, and if the session
// was discarded since, its replay must not reach the next one.
func (c *Conn) queueRetained(ctx context.Context, topic string, payload []byte, qos byte, props []byte, generation int64) error {
	tx, err := c.eng.beginTxTimed(ctx, pgx.TxOptions{})
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)
	var msgID int64
	if err := tx.QueryRow(ctx, `
		INSERT INTO messages(topic, payload, qos, retain, properties)
		VALUES ($1, $2, $3, true, $4) RETURNING id
	`, topic, payload, qos, jsonOrNil(props)).Scan(&msgID); err != nil {
		return err
	}
	if _, err := tx.Exec(ctx, `
		INSERT INTO deliveries(client_id, message_id, qos, state, retained, session_generation)
		VALUES ($1, $2, $3, 0, true, $4)
	`, c.clientID, msgID, qos, generation); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

func nullInt(v int) any {
	if v == 0 {
		return nil
	}
	return v
}
