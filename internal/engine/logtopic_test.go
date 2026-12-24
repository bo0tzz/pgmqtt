package engine

import (
	"bytes"
	"encoding/json"
	"log/slog"
	"strings"
	"testing"
)

func TestLogTopicCutsLongTopics(t *testing.T) {
	short := strings.Repeat("a", logTopicMaxBytes)
	// The cut would fall inside the two-byte é.
	long := strings.Repeat("a", logTopicMaxBytes-1) + "é" + strings.Repeat("b", 65535-logTopicMaxBytes-1)

	var buf bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&buf, nil))
	logger.Info("x", "short", logTopic(short), "long", logTopic(long))

	var got struct{ Short, Long string }
	if err := json.Unmarshal(buf.Bytes(), &got); err != nil {
		t.Fatal(err)
	}
	if got.Short != short {
		t.Errorf("a %d-byte topic was changed: %q", len(short), got.Short)
	}
	if want := strings.Repeat("a", logTopicMaxBytes-1) + "… (65535 bytes)"; got.Long != want {
		t.Errorf("long topic logged as %q, want %q", got.Long, want)
	}
}
