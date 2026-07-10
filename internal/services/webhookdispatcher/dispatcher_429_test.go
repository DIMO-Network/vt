package webhookdispatcher

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/DIMO-Network/server-garage/pkg/richerrors"
	"github.com/DIMO-Network/vt/internal/db/models"
	"github.com/DIMO-Network/vt/internal/services/webhooksender"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/rs/zerolog"
	"github.com/stretchr/testify/require"
)

// webhookRateLimited mirrors what the sender returns for a 429: a webhook
// failure wrapping RateLimitedError (which carries the parsed Retry-After
// hint and unwraps to ErrRateLimited).
func webhookRateLimited() error {
	return richerrors.Error{Code: webhooksender.WebhookFailureCode,
		Err: &webhooksender.RateLimitedError{
			RetryAfter: 30 * time.Second,
			Err:        fmt.Errorf("%w: webhook returned status code 429", webhooksender.ErrRateLimited),
		}}
}

// fakeFailureRepo counts the failure-count bookkeeping calls so tests can pin
// which delivery outcomes touch the persistent FailureCount.
type fakeFailureRepo struct {
	mu         sync.Mutex
	increments int
	resets     int
}

func (r *fakeFailureRepo) ResetTriggerFailureCount(context.Context, *models.Trigger) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.resets++
	return nil
}

func (r *fakeFailureRepo) IncrementTriggerFailureCount(context.Context, *models.Trigger, error, int) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.increments++
	return nil
}

func (r *fakeFailureRepo) counts() (increments, resets int) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.increments, r.resets
}

// TestDispatcher_RateLimitedSkipsInWorkerRetry pins scale-review #15: a 429
// means the receiver asked us to slow down - retrying in-worker (100ms,
// 500ms) hammers a rate-limiting receiver and parks the worker. The sender
// must be called exactly once per job.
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

// TestDispatcher_RateLimitedDoesNotTripHostBreaker pins adversarial-review
// F1: a receiver answering 429 is alive and asking to slow down - it must NOT
// feed the shared per-host breaker. An open breaker fails EVERY job to that
// host (errHostCircuitOpen carries WebhookFailureCode), so innocent sibling
// triggers on a shared receiver host would accumulate failure counts and
// eventually be permanently disabled by someone else's rate limit.
func TestDispatcher_RateLimitedDoesNotTripHostBreaker(t *testing.T) {
	t.Parallel()
	sender := &fakeSender{err: webhookRateLimited()}
	d := New(Config{
		Workers:              0,
		QueueSize:            1,
		MaxFailureCount:      100,
		RetryAttempts:        0,
		HostBreakerThreshold: 3, // would open after 3 if 429s counted
		BreakerCooldown:      time.Minute,
	}, sender, nil, nil, nil, zerolog.Nop())

	job := sampleJob()
	job.Trigger.TargetURI = "https://throttling.example.com/hook"

	// Well past the threshold: every send must still reach the receiver.
	for i := 0; i < 6; i++ {
		require.NoError(t, d.Enqueue(t.Context(), job))
	}
	require.EqualValues(t, 6, sender.calls.Load(), "429s must not open the host breaker")

	// A sibling trigger on the SAME host must still get its attempt - the
	// cross-tenant blast radius the F1 fix removes.
	sibling := sampleJob()
	sibling.Trigger.ID = "t-2"
	sibling.Trigger.TargetURI = "https://throttling.example.com/other-hook"
	require.NoError(t, d.Enqueue(t.Context(), sibling))
	require.EqualValues(t, 7, sender.calls.Load(), "a sibling trigger on the rate-limited host must still be attempted")
}

// TestDispatcher_RateLimitedIsNeitherFailureNorSuccess: a 429 outcome must
// not increment the persistent FailureCount (at MAX_WEBHOOK_FAILURE_COUNT the
// trigger flips StatusFailed and drops from the cache permanently), must not
// advance the live trigger gate, and must not reset the failure count either
// - it is a third outcome, not a success.
func TestDispatcher_RateLimitedIsNeitherFailureNorSuccess(t *testing.T) {
	t.Parallel()
	sender := &fakeSender{err: webhookRateLimited()}
	repo := &fakeFailureRepo{}
	gate := NewBreaker(1, time.Minute, 100) // trips on the FIRST failure if 429 counted
	d := New(Config{
		Workers:              0,
		QueueSize:            1,
		MaxFailureCount:      5,
		RetryAttempts:        0,
		HostBreakerThreshold: -1,
		FailureFlushInterval: -1, // no coalescer: repo calls are immediate
	}, sender, nil, nil, repo, zerolog.Nop()).WithTriggerBreaker(gate)

	job := sampleJob()
	job.Trigger.FailureCount = 2 // nonzero so a success WOULD reset it

	for i := 0; i < 4; i++ {
		require.NoError(t, d.Enqueue(t.Context(), job))
	}
	require.EqualValues(t, 4, sender.calls.Load())

	increments, resets := repo.counts()
	require.Zero(t, increments, "a 429 must not increment the persistent FailureCount")
	require.Zero(t, resets, "a 429 is not a success; it must not reset the failure count")
	require.False(t, gate.Tripped(job.Trigger.ID), "a 429 must not advance the live trigger gate")
}

// TestDispatcher_RateLimitedIncrementsMetric: the dropped fire must be
// observable via vt_webhook_rate_limited_total (receiver-requested shed is a
// distinct outcome from delivery failure). Not parallel: it asserts a delta
// on a process-global counter that other 429 tests also bump.
func TestDispatcher_RateLimitedIncrementsMetric(t *testing.T) {
	before := testutil.ToFloat64(rateLimitedTotal)
	sender := &fakeSender{err: webhookRateLimited()}
	d := New(Config{
		Workers:              0,
		QueueSize:            1,
		MaxFailureCount:      100,
		RetryAttempts:        0,
		HostBreakerThreshold: -1,
	}, sender, nil, nil, nil, zerolog.Nop())

	require.NoError(t, d.Enqueue(t.Context(), sampleJob()))
	require.Equal(t, before+1, testutil.ToFloat64(rateLimitedTotal), "a rate-limited drop must tick vt_webhook_rate_limited_total")
}

// TestDispatcher_StatusFailureStillCountsFailure pins that the F1 carve-out
// is 429-only: a 5xx delivery failure keeps the existing bookkeeping - the
// persistent FailureCount increments and the trigger gate advances.
func TestDispatcher_StatusFailureStillCountsFailure(t *testing.T) {
	t.Parallel()
	sender := &fakeSender{err: richerrors.Error{Code: webhooksender.WebhookFailureCode,
		Err: errors.New("webhook returned status code 500")}}
	repo := &fakeFailureRepo{}
	gate := NewBreaker(1, time.Minute, 100)
	d := New(Config{
		Workers:              0,
		QueueSize:            1,
		MaxFailureCount:      5,
		RetryAttempts:        0,
		HostBreakerThreshold: -1,
		FailureFlushInterval: -1,
	}, sender, nil, nil, repo, zerolog.Nop()).WithTriggerBreaker(gate)

	require.NoError(t, d.Enqueue(t.Context(), sampleJob()))
	increments, _ := repo.counts()
	require.Equal(t, 1, increments, "a 500 must keep incrementing the persistent FailureCount")
	require.True(t, gate.Tripped("t-1"), "a 500 must keep advancing the trigger gate")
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
