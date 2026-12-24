package engine

import "os"

// Prototype switch for the grill of #75, not for merging: whether a
// takeover that continues the session publishes the old connection's will
// when it has no Will Delay. "suppress" is what Mosquitto does.
func grillTakeoverWill() bool { return os.Getenv("PGMQTT_GRILL_TAKEOVER_WILL") != "suppress" }
