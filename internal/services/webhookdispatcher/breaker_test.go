package webhookdispatcher

import (
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestBreaker_OpensAfterThreshold(t *testing.T) {
	t.Parallel()
	now := time.Unix(0, 0)
	b := NewBreaker(3, 30*time.Second, 100)
	b.now = func() time.Time { return now }

	const key = "host-a"
	b.RecordFailure(key)
	b.RecordFailure(key)
	require.False(t, b.Tripped(key), "below threshold must not trip")
	require.True(t, b.Allow(key), "below threshold must allow")

	b.RecordFailure(key) // 3rd consecutive failure -> open
	require.True(t, b.Tripped(key))
	require.False(t, b.Allow(key), "open within cooldown must fail fast")
}

func TestBreaker_HalfOpenTrialAfterCooldown(t *testing.T) {
	t.Parallel()
	now := time.Unix(0, 0)
	b := NewBreaker(1, 30*time.Second, 100)
	b.now = func() time.Time { return now }

	const key = "host"
	b.RecordFailure(key) // opens until now+30s
	require.False(t, b.Allow(key))

	now = now.Add(31 * time.Second) // cooldown elapsed
	require.True(t, b.Allow(key), "first request past cooldown is the half-open trial")
	require.False(t, b.Allow(key), "trial re-arms the window so concurrent callers still fail fast")
}

func TestBreaker_SuccessCloses(t *testing.T) {
	t.Parallel()
	b := NewBreaker(2, time.Minute, 100)

	const key = "host"
	b.RecordFailure(key)
	b.RecordFailure(key)
	require.True(t, b.Tripped(key))

	b.RecordSuccess(key)
	require.False(t, b.Tripped(key))
	require.True(t, b.Allow(key))

	// The consecutive-failure count reset, so one more failure must not
	// immediately re-open at threshold 2.
	b.RecordFailure(key)
	require.False(t, b.Tripped(key))
}

func TestBreaker_TrippedDoesNotConsumeTrial(t *testing.T) {
	t.Parallel()
	now := time.Unix(0, 0)
	b := NewBreaker(1, 30*time.Second, 100)
	b.now = func() time.Time { return now }

	const key = "host"
	b.RecordFailure(key)
	now = now.Add(31 * time.Second)

	// Observing via Tripped must not re-arm the window or consume the trial.
	require.False(t, b.Tripped(key))
	require.False(t, b.Tripped(key))
	require.True(t, b.Allow(key), "the half-open trial must still be available")
}

func TestBreaker_NilSafe(t *testing.T) {
	t.Parallel()
	var b *Breaker
	require.False(t, b.Tripped("x"))
	require.True(t, b.Allow("x"))
	b.RecordFailure("x") // must not panic
	b.RecordSuccess("x") // must not panic
}

func TestBreaker_Bounded(t *testing.T) {
	t.Parallel()
	now := time.Unix(0, 0)
	b := NewBreaker(1, time.Hour, 4) // opens on first failure, long cooldown
	b.now = func() time.Time { return now }

	for i := 0; i < 200; i++ {
		now = now.Add(time.Second)
		b.RecordFailure(fmt.Sprintf("host-%d", i))
	}

	b.mu.Lock()
	n := len(b.entries)
	b.mu.Unlock()
	require.LessOrEqual(t, n, 4, "breaker map must stay bounded by maxKeys")
}

// TestBreaker_CoercesZeroCooldown pins finding #4c: a non-positive cooldown must be
// coerced to a default, not leave a tripped key silently closed (openUntil == now).
func TestBreaker_CoercesZeroCooldown(t *testing.T) {
	t.Parallel()
	b := NewBreaker(1, 0, 100) // zero cooldown
	b.RecordFailure("k")
	require.True(t, b.Tripped("k"), "a zero cooldown must be coerced, not silently disable the breaker")
}
