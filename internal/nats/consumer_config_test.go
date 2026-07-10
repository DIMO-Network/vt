package nats

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestConsumerConfig_DefaultBackOffStartsAtAckWait pins the scale-review #1
// fix: nats-server silently sets the consumer's effective AckWait to
// BackOff[0] whenever a BackOff ladder is present (server/consumer.go). The
// old DefaultBackOff started at 1s, so the ACK_WAIT env was dead config and
// the real ack deadline was 1 second — premature redelivery under load. The
// ladder must now be BUILT FROM AckWait so the configured deadline actually
// governs.
func TestConsumerConfig_DefaultBackOffStartsAtAckWait(t *testing.T) {
	t.Parallel()
	cfg, raised := consumerConfig(ConsumerSpec{
		Stream:  "S",
		Durable: "d",
	})
	require.False(t, raised, "no explicit BackOff was passed, nothing to raise")
	// Defaults: AckWait 45s, MaxDeliver 5 -> ladder of MaxDeliver-1 rungs.
	require.Len(t, cfg.BackOff, 4, "JetStream requires MaxDeliver > len(BackOff)")
	assert.Equal(t, 45*time.Second, cfg.AckWait)
	assert.Equal(t, cfg.AckWait, cfg.BackOff[0],
		"BackOff[0] must equal AckWait — the server overrides AckWait with BackOff[0]")
	// Doubling ladder: 45s, 90s, 3m, 6m.
	assert.Equal(t, []time.Duration{45 * time.Second, 90 * time.Second, 3 * time.Minute, 6 * time.Minute}, cfg.BackOff)
}

// TestConsumerConfig_LadderRespectsCustomAckWait: tuning ACK_WAIT must move
// the whole ladder, not be silently ignored.
func TestConsumerConfig_LadderRespectsCustomAckWait(t *testing.T) {
	t.Parallel()
	cfg, _ := consumerConfig(ConsumerSpec{AckWait: 30 * time.Second, MaxDeliver: 5})
	assert.Equal(t, 30*time.Second, cfg.AckWait)
	assert.Equal(t, 30*time.Second, cfg.BackOff[0])
}

// TestConsumerConfig_LadderCappedAtMax: rungs double but never exceed the
// 10-minute ceiling (the old ladder's terminal rung), and stay monotonic
// non-decreasing even when AckWait itself exceeds the cap.
func TestConsumerConfig_LadderCappedAtMax(t *testing.T) {
	t.Parallel()
	cfg, _ := consumerConfig(ConsumerSpec{AckWait: 4 * time.Minute, MaxDeliver: 6})
	// 4m, 8m, then capped at 10m.
	assert.Equal(t, []time.Duration{4 * time.Minute, 8 * time.Minute, 10 * time.Minute, 10 * time.Minute, 10 * time.Minute}, cfg.BackOff)

	// AckWait above the cap: BackOff[0] must still be >= AckWait or the
	// server-side override would silently SHORTEN the configured deadline.
	cfg, _ = consumerConfig(ConsumerSpec{AckWait: 20 * time.Minute, MaxDeliver: 3})
	assert.Equal(t, 20*time.Minute, cfg.BackOff[0])
	for i := 1; i < len(cfg.BackOff); i++ {
		assert.GreaterOrEqual(t, cfg.BackOff[i], cfg.BackOff[i-1], "ladder must be monotonic non-decreasing")
	}
}

// TestConsumerConfig_LadderTrimmedForLowMaxDeliver: JetStream rejects
// len(BackOff) >= MaxDeliver, so a low MAX_DELIVER env must trim the ladder
// rather than crash startup.
func TestConsumerConfig_LadderTrimmedForLowMaxDeliver(t *testing.T) {
	t.Parallel()
	cfg, _ := consumerConfig(ConsumerSpec{AckWait: 45 * time.Second, MaxDeliver: 2})
	require.Len(t, cfg.BackOff, 1)
	assert.Equal(t, 45*time.Second, cfg.BackOff[0])

	// MaxDeliver=1: no redelivery, no ladder at all.
	cfg, _ = consumerConfig(ConsumerSpec{AckWait: 45 * time.Second, MaxDeliver: 1})
	assert.Empty(t, cfg.BackOff)
}

// TestConsumerConfig_ExplicitBackOffBelowAckWaitIsRaised: a caller-supplied
// ladder whose first rung undercuts AckWait would re-introduce the silent
// server-side override, so BackOff[0] is raised to AckWait and the caller is
// told (raised=true -> EnsureConsumer logs a warning).
func TestConsumerConfig_ExplicitBackOffBelowAckWaitIsRaised(t *testing.T) {
	t.Parallel()
	explicit := []time.Duration{time.Second, 5 * time.Second, 30 * time.Second}
	cfg, raised := consumerConfig(ConsumerSpec{
		AckWait:    45 * time.Second,
		MaxDeliver: 5,
		BackOff:    explicit,
	})
	require.True(t, raised, "an undercutting BackOff[0] must be flagged for the warning log")
	assert.Equal(t, 45*time.Second, cfg.BackOff[0], "BackOff[0] must be raised to AckWait")
	assert.Equal(t, []time.Duration{5 * time.Second, 30 * time.Second}, cfg.BackOff[1:], "later rungs stay caller-controlled")
	// The caller's slice must not be mutated (specs may be reused/shared).
	assert.Equal(t, time.Second, explicit[0])
}

// TestConsumerConfig_ExplicitBackOffAtOrAboveAckWaitKept: a valid explicit
// ladder passes through untouched.
func TestConsumerConfig_ExplicitBackOffAtOrAboveAckWaitKept(t *testing.T) {
	t.Parallel()
	explicit := []time.Duration{time.Minute, 5 * time.Minute}
	cfg, raised := consumerConfig(ConsumerSpec{
		AckWait:    45 * time.Second,
		MaxDeliver: 5,
		BackOff:    explicit,
	})
	require.False(t, raised)
	assert.Equal(t, explicit, cfg.BackOff)
}
