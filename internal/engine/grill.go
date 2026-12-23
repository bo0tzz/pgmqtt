package engine

import (
	"os"
	"strconv"
	"time"
)

// Prototype switches for the #58 grill. Not for merging.
//
//	PGMQTT_GRILL=             current behaviour
//	PGMQTT_GRILL=A            claim conditional on session token (snapshot read)
//	PGMQTT_GRILL=AL           same, taking FOR KEY SHARE on the session row
//	PGMQTT_GRILL=B            failed write after a claim puts the row back to state 0
//	PGMQTT_GRILL=AB / ALB     both
//	PGMQTT_GRILL_PAUSE_MS=n   sender sleeps n ms between claim and write
//	PGMQTT_GRILL_SLOWCLAIM_MS=n  the claim statement itself takes n ms
var (
	grillMode      = os.Getenv("PGMQTT_GRILL")
	grillPause     = grillMS("PGMQTT_GRILL_PAUSE_MS")
	grillSlowClaim = float64(grillMS("PGMQTT_GRILL_SLOWCLAIM_MS")) / float64(time.Second)
)

func grillMS(k string) time.Duration {
	n, _ := strconv.Atoi(os.Getenv(k))
	return time.Duration(n) * time.Millisecond
}

func grillA() bool    { return grillMode == "A" || grillMode == "AB" }
func grillAL() bool   { return grillMode == "AL" || grillMode == "ALB" }
func grillB() bool    { return grillMode == "B" || grillMode == "AB" || grillMode == "ALB" }

const claimPlain = `
	UPDATE deliveries SET packet_id=$1, state=1
	 WHERE id=$2 AND state=0
	   AND ($3::text IS NOT NULL) AND ($4::uuid IS NOT NULL)
	   AND (SELECT true FROM pg_sleep($5))`

const claimToken = `
	UPDATE deliveries SET packet_id=$1, state=1
	 WHERE id=$2 AND state=0
	   AND EXISTS (SELECT 1 FROM sessions WHERE client_id=$3 AND session_token=$4)
	   AND (SELECT true FROM pg_sleep($5))`

const claimTokenLocked = `
	WITH owner AS MATERIALIZED (
	  SELECT 1 FROM sessions WHERE client_id=$3 AND session_token=$4 FOR KEY SHARE
	)
	UPDATE deliveries SET packet_id=$1, state=1
	 WHERE id=$2 AND state=0
	   AND EXISTS (SELECT 1 FROM owner)
	   AND (SELECT true FROM pg_sleep($5))`

func claimSQL() string {
	switch {
	case grillAL():
		return claimTokenLocked
	case grillA():
		return claimToken
	}
	return claimPlain
}
