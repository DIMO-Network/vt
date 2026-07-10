package auditqueue

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/nats-io/nats.go/jetstream"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/rs/zerolog"
	"github.com/stretchr/testify/require"
)

type fakePublisher struct {
	calls atomic.Uint64
	delay time.Duration
	err   error
}

func (f *fakePublisher) PublishTriggerFiredAsync(ctx context.Context, _ string, _ []byte) (jetstream.PubAckFuture, error) {
	f.calls.Add(1)
	if f.delay > 0 {
		select {
		case <-time.After(f.delay):
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	if f.err != nil {
		return nil, f.err
	}
	return ackedFuture(), nil
}

func TestQueueDrains(t *testing.T) {
	t.Parallel()
	p := &fakePublisher{}
	q := New(Config{Workers: 2, Buffer: 64, PublishTimeout: time.Second}, p, zerolog.Nop())
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- q.Run(ctx) }()

	for i := 0; i < 32; i++ {
		require.True(t, q.Submit(Entry{Owner: "0xdead", Record: []byte("{}")}))
	}
	require.Eventually(t, func() bool { return p.calls.Load() == 32 }, 2*time.Second, 10*time.Millisecond)
	cancel()
	// Await Run so no drainer goroutine outlives the test and bumps the
	// process-global counters during a later test's delta assertion.
	require.NoError(t, <-done)
}

// TestQueueDrainsBufferOnShutdown asserts that cancelling ctx flushes entries
// still sitting in the buffer rather than dropping them. The dispatcher emits
// its final audit records during its own drain, so the audit queue must flush
// what's buffered when it is stopped (after the dispatcher) or those records
// are lost on every deploy.
func TestQueueDrainsBufferOnShutdown(t *testing.T) {
	t.Parallel()
	// Slow publisher so a backlog builds in the buffer before we cancel.
	p := &fakePublisher{delay: 10 * time.Millisecond}
	const N = 32
	q := New(Config{Workers: 2, Buffer: N, PublishTimeout: time.Second}, p, zerolog.Nop())
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- q.Run(ctx) }()

	for range N {
		require.True(t, q.Submit(Entry{Owner: "0xdead", Record: []byte("{}")}))
	}
	// Cancel while most entries are still buffered; Run must drain them all
	// before returning.
	require.Eventually(t, func() bool { return p.calls.Load() >= 1 }, time.Second, time.Millisecond)
	cancel()

	require.NoError(t, <-done)
	require.EqualValues(t, N, p.calls.Load(), "graceful shutdown must flush every buffered audit record")
}

// blockingPublisher signals when its first publish begins and then blocks
// every publish until release is closed. Lets shutdown tests pin the worker
// mid-batch deterministically.
type blockingPublisher struct {
	called  chan struct{} // closed when the first publish begins
	release chan struct{} // close to let publishes complete
	once    sync.Once
}

func (p *blockingPublisher) PublishTriggerFiredAsync(context.Context, string, []byte) (jetstream.PubAckFuture, error) {
	p.once.Do(func() { close(p.called) })
	<-p.release
	return ackedFuture(), nil
}

// TestQueueShutdownDeadlineCountsRemainderDropped pins adversarial-review
// F4a: the shutdown flush is bounded by ShutdownTimeout, and whatever is
// still buffered when the deadline passes is counted into dropped_total so
// SIGTERM loss is visible instead of silent. Previously the flush loop had
// no bound at all - a stalled broker could hold shutdown for
// Buffer/Workers/batch x PublishTimeout (~minutes at the defaults). Not
// parallel: asserts a delta on the process-global dropped_total counter.
func TestQueueShutdownDeadlineCountsRemainderDropped(t *testing.T) {
	droppedBefore := testutil.ToFloat64(droppedTotal)
	p := &blockingPublisher{called: make(chan struct{}), release: make(chan struct{})}
	q := New(Config{
		Workers:         1,
		Buffer:          8,
		PublishTimeout:  time.Second,
		ShutdownTimeout: time.Nanosecond, // expire the flush window immediately
	}, p, zerolog.Nop())
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- q.Run(ctx) }()

	// Park the single worker inside its first batch, then back up the buffer.
	require.True(t, q.Submit(Entry{DevLicense: "0xa", Record: []byte("{}")}))
	<-p.called
	for i := 0; i < 7; i++ {
		require.True(t, q.Submit(Entry{DevLicense: "0xa", Record: []byte("{}")}))
	}

	cancel()
	<-q.stop         // shutdown observed: flushDeadline is set (and already past)
	close(p.release) // in-flight batch completes; deadline already passed

	select {
	case err := <-done:
		require.NoError(t, err)
	case <-time.After(5 * time.Second):
		t.Fatal("Run did not return within the shutdown deadline bound")
	}
	require.Equal(t, droppedBefore+7, testutil.ToFloat64(droppedTotal),
		"entries still buffered past the shutdown deadline must be counted dropped")
}

func TestQueueDropsWhenFull(t *testing.T) {
	t.Parallel()
	p := &fakePublisher{delay: 200 * time.Millisecond}
	q := New(Config{Workers: 1, Buffer: 1, PublishTimeout: time.Second}, p, zerolog.Nop())
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- q.Run(ctx) }()

	// Fill the worker slot + 1 buffer slot, then expect drop.
	require.True(t, q.Submit(Entry{}))
	require.Eventually(t, func() bool { return p.calls.Load() == 1 }, time.Second, 5*time.Millisecond)
	require.True(t, q.Submit(Entry{}))
	require.False(t, q.Submit(Entry{}), "should drop on full buffer")
	// Await Run: the slow publisher's late acks otherwise land AFTER this
	// test and bump published_total during a later test's delta assertion.
	cancel()
	require.NoError(t, <-done)
}

func TestQueuePublishTriggerFiredAdapter(t *testing.T) {
	t.Parallel()
	p := &fakePublisher{}
	q := New(Config{Workers: 1, Buffer: 4, PublishTimeout: time.Second}, p, zerolog.Nop())
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- q.Run(ctx) }()

	// AuditPublisher adapter must return nil even on full queue, because
	// dispatcher cannot do anything with the error.
	require.NoError(t, q.PublishTriggerFired(t.Context(), "0xa", []byte("{}")))
	require.Eventually(t, func() bool { return p.calls.Load() == 1 }, time.Second, 5*time.Millisecond)
	cancel()
	require.NoError(t, <-done)
}

func TestQueuePublishErrorObservable(t *testing.T) {
	t.Parallel()
	p := &fakePublisher{err: errors.New("boom")}
	q := New(Config{Workers: 1, Buffer: 4, PublishTimeout: time.Second}, p, zerolog.Nop())
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- q.Run(ctx) }()

	require.True(t, q.Submit(Entry{}))
	require.Eventually(t, func() bool { return p.calls.Load() == 1 }, time.Second, 5*time.Millisecond)
	cancel()
	require.NoError(t, <-done)
	// Errors don't surface in Submit return; ops sees them via
	// vt_audit_publish_errors_total.
}
