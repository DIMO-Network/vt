package webhookdispatcher

import (
	"errors"
	"testing"
	"time"

	"github.com/DIMO-Network/server-garage/pkg/richerrors"
	"github.com/DIMO-Network/vt/internal/services/webhooksender"
	"github.com/rs/zerolog"
	"github.com/stretchr/testify/require"
)

func webhookFailure() error {
	return richerrors.Error{Code: webhooksender.WebhookFailureCode, Err: errors.New("receiver down")}
}

// TestDispatcher_HostCircuitBreakerFailsFast proves finding #3(e): once a
// host has failed enough, further sends to it are skipped instead of parking
// a worker on a doomed delivery.
func TestDispatcher_HostCircuitBreakerFailsFast(t *testing.T) {
	t.Parallel()
	sender := &fakeSender{err: webhookFailure()}
	d := New(Config{
		Workers:              0, // synchronous: Enqueue runs process inline
		QueueSize:            1,
		MaxFailureCount:      100,
		RetryAttempts:        0,
		HostBreakerThreshold: 3,
		BreakerCooldown:      time.Minute,
	}, sender, nil, nil, nil, zerolog.Nop())

	job := sampleJob()
	job.Trigger.TargetURI = "https://dead.example.com/hook"

	// First 3 sends hit the receiver and fail, tripping the host breaker.
	for i := 0; i < 3; i++ {
		require.NoError(t, d.Enqueue(t.Context(), job))
	}
	require.EqualValues(t, 3, sender.calls.Load())

	// The host circuit is now open: further jobs fail fast with no send.
	for i := 0; i < 5; i++ {
		require.NoError(t, d.Enqueue(t.Context(), job))
	}
	require.EqualValues(t, 3, sender.calls.Load(), "open host circuit must skip the send")
}

// TestDispatcher_TriggerGateTripsOnFailures proves finding #3(d): the live
// per-trigger gate the dispatcher updates trips after the threshold and closes
// again on a success, so ShouldAttemptWebhook can stop enqueueing in seconds.
func TestDispatcher_TriggerGateTripsOnFailures(t *testing.T) {
	t.Parallel()
	sender := &fakeSender{err: webhookFailure()}
	gate := NewBreaker(3, time.Minute, 100)
	d := New(Config{
		Workers:              0,
		QueueSize:            1,
		MaxFailureCount:      100,
		RetryAttempts:        0,
		HostBreakerThreshold: -1, // disable host breaker so every send lands
		BreakerCooldown:      time.Minute,
	}, sender, nil, nil, nil, zerolog.Nop()).WithTriggerBreaker(gate)

	job := sampleJob() // trigger ID "t-1"
	require.False(t, gate.Tripped("t-1"))

	for i := 0; i < 3; i++ {
		require.NoError(t, d.Enqueue(t.Context(), job))
	}
	require.True(t, gate.Tripped("t-1"), "trigger gate must trip after threshold failures")

	// A successful delivery closes the gate again.
	sender.err = nil
	require.NoError(t, d.Enqueue(t.Context(), job))
	require.False(t, gate.Tripped("t-1"), "a success must close the trigger gate")
}

// TestDispatcher_CircuitOpenSkipAdvancesTriggerGate proves the two mechanisms
// compose: even when the host breaker fast-fails a send, the skip still counts
// toward the trigger gate so a dead target eventually stops being enqueued.
func TestDispatcher_CircuitOpenSkipAdvancesTriggerGate(t *testing.T) {
	t.Parallel()
	sender := &fakeSender{err: webhookFailure()}
	gate := NewBreaker(5, time.Minute, 100)
	d := New(Config{
		Workers:              0,
		QueueSize:            1,
		MaxFailureCount:      100,
		RetryAttempts:        0,
		HostBreakerThreshold: 2, // host opens before the trigger gate
		BreakerCooldown:      time.Minute,
	}, sender, nil, nil, nil, zerolog.Nop()).WithTriggerBreaker(gate)

	job := sampleJob()
	job.Trigger.TargetURI = "https://dead.example.com/hook"

	for i := 0; i < 5; i++ {
		require.NoError(t, d.Enqueue(t.Context(), job))
	}
	// 2 real sends tripped the host; the remaining 3 were fast-failed skips.
	require.EqualValues(t, 2, sender.calls.Load())
	// All 5 (real failures + fast-fail skips) advanced the trigger gate.
	require.True(t, gate.Tripped("t-1"), "circuit-open skips must still trip the trigger gate")
}
