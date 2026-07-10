package webhookdispatcher

import (
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/DIMO-Network/server-garage/pkg/richerrors"
	"github.com/DIMO-Network/vt/internal/services/webhooksender"
	"github.com/rs/zerolog"
	"github.com/stretchr/testify/require"
)

// webhookRateLimited mirrors what the sender returns for a 429: a webhook
// failure wrapping ErrRateLimited.
func webhookRateLimited() error {
	return richerrors.Error{Code: webhooksender.WebhookFailureCode,
		Err: fmt.Errorf("%w: webhook returned status code 429", webhooksender.ErrRateLimited)}
}

// TestDispatcher_RateLimitedSkipsInWorkerRetry pins scale-review #15: a 429
// means the receiver asked us to slow down - retrying in-worker (100ms,
// 500ms) hammers a rate-limiting receiver and parks the worker. The sender
// must be called exactly once per job; the failure still counts toward the
// trigger bookkeeping like any delivery failure.
func TestDispatcher_RateLimitedSkipsInWorkerRetry(t *testing.T) {
	t.Parallel()
	sender := &fakeSender{err: webhookRateLimited()}
	gate := NewBreaker(3, time.Minute, 100)
	d := New(Config{
		Workers:              0,
		QueueSize:            1,
		MaxFailureCount:      100,
		RetryAttempts:        2, // would retry twice if 429 were treated transient
		RetryInitialDelay:    time.Millisecond,
		HostBreakerThreshold: -1, // isolate the retry behavior from the breaker
	}, sender, nil, nil, nil, zerolog.Nop()).WithTriggerBreaker(gate)

	require.NoError(t, d.Enqueue(t.Context(), sampleJob()))
	require.EqualValues(t, 1, sender.calls.Load(), "a rate-limited job must not be retried in-worker")
}

// TestDispatcher_RateLimitedTripsHostBreaker: 429s must feed the per-host
// circuit breaker - a receiver 429-ing the fleet is host-level backpressure,
// and once the breaker trips further sends fail fast instead of burning the
// receiver's (and our workers') budget.
func TestDispatcher_RateLimitedTripsHostBreaker(t *testing.T) {
	t.Parallel()
	sender := &fakeSender{err: webhookRateLimited()}
	d := New(Config{
		Workers:              0,
		QueueSize:            1,
		MaxFailureCount:      100,
		RetryAttempts:        0,
		HostBreakerThreshold: 3,
		BreakerCooldown:      time.Minute,
	}, sender, nil, nil, nil, zerolog.Nop())

	job := sampleJob()
	job.Trigger.TargetURI = "https://throttling.example.com/hook"

	// First 3 sends hit the receiver's 429, tripping the host breaker.
	for i := 0; i < 3; i++ {
		require.NoError(t, d.Enqueue(t.Context(), job))
	}
	require.EqualValues(t, 3, sender.calls.Load())

	// Breaker open: further jobs fast-fail without touching the receiver.
	for i := 0; i < 5; i++ {
		require.NoError(t, d.Enqueue(t.Context(), job))
	}
	require.EqualValues(t, 3, sender.calls.Load(), "an open breaker must fast-fail 429-storm sends")
}

// TestDispatcher_500StillRetriesInWorker: the 429 carve-out must not change
// 5xx handling - a transient server error keeps the in-worker retry loop
// (cheaper than JetStream redelivery re-running CEL + perms + KV).
func TestDispatcher_500StillRetriesInWorker(t *testing.T) {
	t.Parallel()
	sender := &fakeSender{err: richerrors.Error{Code: webhooksender.WebhookFailureCode,
		Err: errors.New("webhook returned status code 500")}}
	d := New(Config{
		Workers:              0,
		QueueSize:            1,
		MaxFailureCount:      100,
		RetryAttempts:        2,
		RetryInitialDelay:    time.Millisecond,
		HostBreakerThreshold: -1,
	}, sender, nil, nil, nil, zerolog.Nop())

	require.NoError(t, d.Enqueue(t.Context(), sampleJob()))
	require.EqualValues(t, 3, sender.calls.Load(), "5xx keeps the first attempt + 2 in-worker retries")
}
