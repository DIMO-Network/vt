package auditqueue

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/rs/zerolog"
	"github.com/stretchr/testify/require"
)

// fakeFuture is a hand-rolled jetstream.PubAckFuture that resolves to either
// an ack or an error, mirroring what the JetStream client hands back from
// PublishAsync.
type fakeFuture struct {
	ok  chan *jetstream.PubAck
	err chan error
}

func ackedFuture() *fakeFuture {
	f := &fakeFuture{ok: make(chan *jetstream.PubAck, 1), err: make(chan error, 1)}
	f.ok <- &jetstream.PubAck{Stream: "AUDIT", Sequence: 1}
	return f
}

func nackedFuture(err error) *fakeFuture {
	f := &fakeFuture{ok: make(chan *jetstream.PubAck, 1), err: make(chan error, 1)}
	f.err <- err
	return f
}

// pendingFuture never resolves - simulates a server that persists nothing
// and never replies (ack timeout path).
func pendingFuture() *fakeFuture {
	return &fakeFuture{ok: make(chan *jetstream.PubAck), err: make(chan error)}
}

func (f *fakeFuture) Ok() <-chan *jetstream.PubAck { return f.ok }
func (f *fakeFuture) Err() <-chan error            { return f.err }
func (f *fakeFuture) Msg() *nats.Msg               { return nil }

// futurePublisher returns a preconfigured future per publish.
type futurePublisher struct {
	future jetstream.PubAckFuture
	err    error
}

func (p *futurePublisher) PublishTriggerFiredAsync(context.Context, string, []byte) (jetstream.PubAckFuture, error) {
	if p.err != nil {
		return nil, p.err
	}
	return p.future, nil
}

// TestQueueCountsAcksNotEnqueues pins the scale-review #7 fix: published_total
// must count server-side ACKS, not client-side enqueues. A server ack bumps
// published_total; nothing else does.
func TestQueueCountsAcksNotEnqueues(t *testing.T) {
	publishedBefore := testutil.ToFloat64(publishedTotal)
	failedBefore := testutil.ToFloat64(failedTotal)

	q := New(Config{Workers: 1, Buffer: 4, PublishTimeout: time.Second}, &futurePublisher{future: ackedFuture()}, zerolog.Nop())
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	go func() { _ = q.Run(ctx) }()

	require.True(t, q.Submit(Entry{Owner: "0xa", Record: []byte("{}")}))
	require.Eventually(t, func() bool {
		return testutil.ToFloat64(publishedTotal) == publishedBefore+1
	}, 2*time.Second, 5*time.Millisecond, "an acked publish must bump published_total")
	require.Equal(t, failedBefore, testutil.ToFloat64(failedTotal))
}

// TestQueueCountsNackAsFailed: a future that resolves to an error (no quorum,
// stream rejecting writes) must bump failed_total and must NOT bump
// published_total - the record was enqueued client-side but never persisted,
// which is exactly the silent billing loss the fix makes visible.
func TestQueueCountsNackAsFailed(t *testing.T) {
	publishedBefore := testutil.ToFloat64(publishedTotal)
	failedBefore := testutil.ToFloat64(failedTotal)

	q := New(Config{Workers: 1, Buffer: 4, PublishTimeout: time.Second}, &futurePublisher{future: nackedFuture(errors.New("no quorum"))}, zerolog.Nop())
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	go func() { _ = q.Run(ctx) }()

	require.True(t, q.Submit(Entry{Owner: "0xa", Record: []byte("{}")}))
	require.Eventually(t, func() bool {
		return testutil.ToFloat64(failedTotal) == failedBefore+1
	}, 2*time.Second, 5*time.Millisecond, "a nacked publish must bump failed_total")
	require.Equal(t, publishedBefore, testutil.ToFloat64(publishedTotal), "a nacked publish must NOT count as published")
}

// TestQueueCountsAckTimeoutAsFailed: a future that never resolves within
// PublishTimeout counts as failed - persistence unconfirmed is the same
// billing hole as a NACK.
func TestQueueCountsAckTimeoutAsFailed(t *testing.T) {
	publishedBefore := testutil.ToFloat64(publishedTotal)
	failedBefore := testutil.ToFloat64(failedTotal)

	q := New(Config{Workers: 1, Buffer: 4, PublishTimeout: 50 * time.Millisecond}, &futurePublisher{future: pendingFuture()}, zerolog.Nop())
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	go func() { _ = q.Run(ctx) }()

	require.True(t, q.Submit(Entry{Owner: "0xa", Record: []byte("{}")}))
	require.Eventually(t, func() bool {
		return testutil.ToFloat64(failedTotal) == failedBefore+1
	}, 2*time.Second, 5*time.Millisecond, "an ack timeout must bump failed_total")
	require.Equal(t, publishedBefore, testutil.ToFloat64(publishedTotal))
}
