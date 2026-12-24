package engine

import (
	"log/slog"
	"strconv"
	"unicode/utf8"
)

const logTopicMaxBytes = 200

// logTopic is a topic or filter as a log attribute. A topic can be 65,535
// bytes and comes from the client, so a long one is logged as its first
// logTopicMaxBytes bytes and its length.
type logTopic string

func (t logTopic) LogValue() slog.Value {
	if len(t) <= logTopicMaxBytes {
		return slog.StringValue(string(t))
	}
	cut := logTopicMaxBytes
	for cut > 0 && !utf8.RuneStart(t[cut]) {
		cut--
	}
	return slog.StringValue(string(t[:cut]) + "… (" + strconv.Itoa(len(t)) + " bytes)")
}
