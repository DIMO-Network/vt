package metriclistener

import (
	"context"
	"encoding/json"
	"errors"
	"sync"
	"testing"

	"github.com/DIMO-Network/vt/internal/db/models"
	vtnats "github.com/DIMO-Network/vt/internal/nats"
	"github.com/DIMO-Network/vt/internal/services/triggerevaluator"
	"github.com/DIMO-Network/vt/internal/services/triggersrepo"
	"github.com/DIMO-Network/vt/internal/services/webhookcache"
	"github.com/DIMO-Network/vt/internal/services/webhookdispatcher"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// selectiveDispatcher fails Enqueue for a chosen trigger ID and records every
// attempt. Mutex-guarded: fanoutAndFire enqueues from concurrent goroutines.
type selectiveDispatcher struct {
	mu       sync.Mutex
	failID   string
	failErr  error
	attempts []string
}

func (d *selectiveDispatcher) Enqueue(_ context.Context, j webhookdispatcher.Job) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.attempts = append(d.attempts, j.Trigger.ID)
	if j.Trigger.ID == d.failID {
		return d.failErr
	}
	return nil
}

func (d *selectiveDispatcher) attempted() []string {
	d.mu.Lock()
	defer d.mu.Unlock()
	return append([]string(nil), d.attempts...)
}

func threeWebhooks() []*webhookcache.Webhook {
	return []*webhookcache.Webhook{
		{Trigger: &models.Trigger{ID: "A", Status: triggersrepo.StatusEnabled}},
		{Trigger: &models.Trigger{ID: "B", Status: triggersrepo.StatusEnabled}},
		{Trigger: &models.Trigger{ID: "C", Status: triggersrepo.StatusEnabled}},
	}
}

// TestFanoutAndFire_AttemptsAllSiblingsOnBackpressure pins the scale-review
// #6 fanout fix: a single ErrQueueFull must NOT cancel un-attempted siblings
// via the errgroup — every webhook gets its Enqueue attempt, so each delivery
// round makes maximal progress and redelivery has less left to do. The
// backpressure error still propagates at the end so the message NAKs.
func TestFanoutAndFire_AttemptsAllSiblingsOnBackpressure(t *testing.T) {
	t.Parallel()
	disp := &selectiveDispatcher{failID: "B", failErr: webhookdispatcher.ErrQueueFull}
	m := &MetricListener{dispatcher: disp, maxFailureCount: 100}

	err := fanoutAndFire(context.Background(), m, threeWebhooks(), "did:dimo:veh42",
		json.RawMessage("{}"), &triggerevaluator.SignalEvaluationData{}, fireResult(nil), okBuild, false, nil)

	require.Error(t, err, "backpressure must still propagate so the message NAKs")
	assert.True(t, errors.Is(err, vtnats.ErrBackpressure))
	assert.ElementsMatch(t, []string{"A", "B", "C"}, disp.attempted(),
		"one full queue hit must not cancel the siblings' enqueue attempts")
}

// TestFanoutAndFire_RedeliverySkipsAlreadyEnqueued pins the redelivery dedup:
// webhooks successfully enqueued on a prior delivery of the SAME stream
// message (identified by stream sequence) are skipped when the message comes
// back (NumDelivered > 1), so a full-queue NAK doesn't re-enqueue the
// siblings that already made it through — the feedback loop that kept the
// queue full. Only the webhook that failed to enqueue is retried.
func TestFanoutAndFire_RedeliverySkipsAlreadyEnqueued(t *testing.T) {
	t.Parallel()
	disp := &selectiveDispatcher{failID: "B", failErr: webhookdispatcher.ErrQueueFull}
	m := &MetricListener{
		dispatcher:      disp,
		enqueued:        newEnqueueDedup(1024),
		maxFailureCount: 100,
	}

	// First delivery: A and C enqueue, B hits the full queue -> NAK.
	ctx1 := vtnats.WithMsgMeta(context.Background(), vtnats.MsgMeta{Stream: "SIG", StreamSeq: 7, NumDelivered: 1})
	err := fanoutAndFire(ctx1, m, threeWebhooks(), "did:dimo:veh42",
		json.RawMessage("{}"), &triggerevaluator.SignalEvaluationData{}, fireResult(nil), okBuild, false, nil)
	require.Error(t, err)
	require.ElementsMatch(t, []string{"A", "B", "C"}, disp.attempted())

	// The fanout NAK'd, so the successfully-enqueued siblings' marks must be
	// in the ring (they are what the redelivery consults); the webhook that
	// FAILED to enqueue must not be marked or the redelivery would skip it.
	require.True(t, m.enqueued.Contains(enqueueKey{stream: "SIG", seq: 7, triggerID: "A"}))
	require.True(t, m.enqueued.Contains(enqueueKey{stream: "SIG", seq: 7, triggerID: "C"}))
	require.False(t, m.enqueued.Contains(enqueueKey{stream: "SIG", seq: 7, triggerID: "B"}),
		"the backpressured webhook must not be marked - the redelivery has to retry it")

	// Redelivery of the same stream message: the queue has drained. Only B
	// may be attempted; re-enqueueing A/C would duplicate sends and feed the
	// full-queue wedge.
	disp.mu.Lock()
	disp.attempts = nil
	disp.failErr = nil // queue drained; B succeeds now
	disp.mu.Unlock()
	ctx2 := vtnats.WithMsgMeta(context.Background(), vtnats.MsgMeta{Stream: "SIG", StreamSeq: 7, NumDelivered: 2})
	err = fanoutAndFire(ctx2, m, threeWebhooks(), "did:dimo:veh42",
		json.RawMessage("{}"), &triggerevaluator.SignalEvaluationData{}, fireResult(nil), okBuild, false, nil)
	require.NoError(t, err)
	assert.Equal(t, []string{"B"}, disp.attempted(), "redelivery must skip already-enqueued siblings")

	// A DIFFERENT stream message with the same trigger IDs must not be
	// confused with the deduped one — the key is (stream, seq, trigger).
	disp.mu.Lock()
	disp.attempts = nil
	disp.mu.Unlock()
	ctx3 := vtnats.WithMsgMeta(context.Background(), vtnats.MsgMeta{Stream: "SIG", StreamSeq: 8, NumDelivered: 1})
	require.NoError(t, fanoutAndFire(ctx3, m, threeWebhooks(), "did:dimo:veh42",
		json.RawMessage("{}"), &triggerevaluator.SignalEvaluationData{}, fireResult(nil), okBuild, false, nil))
	assert.ElementsMatch(t, []string{"A", "B", "C"}, disp.attempted())
}

// TestFanoutAndFire_AckedFanoutLeavesRingUnmarked pins adversarial-review F3:
// marks exist only to dedup the redelivery of a NAK'd message. A fanout that
// fully succeeds ACKs the message — it never redelivers, so marking its
// enqueues would only burn ring slots. At sustained load, all-traffic marking
// churned the 64k ring faster than the ~30s NAK redelivery window, evicting
// the marks that actually mattered.
func TestFanoutAndFire_AckedFanoutLeavesRingUnmarked(t *testing.T) {
	t.Parallel()
	disp := &selectiveDispatcher{} // every Enqueue succeeds -> fanout ACKs
	m := &MetricListener{
		dispatcher:      disp,
		enqueued:        newEnqueueDedup(1024),
		maxFailureCount: 100,
	}

	ctx := vtnats.WithMsgMeta(context.Background(), vtnats.MsgMeta{Stream: "SIG", StreamSeq: 42, NumDelivered: 1})
	require.NoError(t, fanoutAndFire(ctx, m, threeWebhooks(), "did:dimo:veh42",
		json.RawMessage("{}"), &triggerevaluator.SignalEvaluationData{}, fireResult(nil), okBuild, false, nil))
	require.ElementsMatch(t, []string{"A", "B", "C"}, disp.attempted())

	for _, id := range []string{"A", "B", "C"} {
		assert.False(t, m.enqueued.Contains(enqueueKey{stream: "SIG", seq: 42, triggerID: id}),
			"an ACK'd fanout must not consume ring capacity - no redelivery will ever read the marks")
	}
}

// TestEnqueueDedup_Bounded: the mark set must stay bounded — oldest entries
// are evicted FIFO once the cap is hit. Entries only matter for the
// redelivery window (~minutes), so FIFO eviction is safe: a miss just means
// a harmless re-enqueue that the receiver dedups by webhook ID.
func TestEnqueueDedup_Bounded(t *testing.T) {
	t.Parallel()
	d := newEnqueueDedup(2)
	k1 := enqueueKey{stream: "S", seq: 1, triggerID: "t"}
	k2 := enqueueKey{stream: "S", seq: 2, triggerID: "t"}
	k3 := enqueueKey{stream: "S", seq: 3, triggerID: "t"}
	d.Add(k1)
	d.Add(k2)
	require.True(t, d.Contains(k1))
	require.True(t, d.Contains(k2))
	d.Add(k3) // evicts k1
	assert.False(t, d.Contains(k1), "oldest entry must be evicted at the cap")
	assert.True(t, d.Contains(k2))
	assert.True(t, d.Contains(k3))

	// Re-adding an existing key is a no-op, not a duplicate slot.
	d.Add(k3)
	assert.True(t, d.Contains(k2))
}

// scriptedDispatcher fails Enqueue for the trigger IDs in fail at call time.
// The test changes fail between samples; samples fan out one after another.
type scriptedDispatcher struct {
	mu       sync.Mutex
	fail     map[string]bool
	attempts []string
}

func (d *scriptedDispatcher) Enqueue(_ context.Context, j webhookdispatcher.Job) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.attempts = append(d.attempts, j.Trigger.ID)
	if d.fail[j.Trigger.ID] {
		return webhookdispatcher.ErrQueueFull
	}
	return nil
}

func (d *scriptedDispatcher) script(fail ...string) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.fail = map[string]bool{}
	for _, id := range fail {
		d.fail[id] = true
	}
	d.attempts = nil
}

func (d *scriptedDispatcher) attempted() []string {
	d.mu.Lock()
	defer d.mu.Unlock()
	return append([]string(nil), d.attempts...)
}

// fanoutSamples fans out each sample of one message under a shared scope and
// finishes the scope as HandleSignalPayload does, returning per-sample
// attempts. fails[i] lists the triggers whose enqueue fails for sample i.
func fanoutSamples(t *testing.T, m *MetricListener, disp *scriptedDispatcher, meta vtnats.MsgMeta, fails ...[]string) [][]string {
	t.Helper()
	ctx := vtnats.WithMsgMeta(context.Background(), meta)
	scope := newMessageScope()
	attempts := make([][]string, len(fails))
	var errs error
	for i, fail := range fails {
		disp.script(fail...)
		errs = errors.Join(errs, fanoutAndFire(ctx, m, threeWebhooks(), "did:dimo:veh42",
			json.RawMessage("{}"), &triggerevaluator.SignalEvaluationData{}, fireResult(nil), okBuild, false, scope.forSample(i)))
		attempts[i] = disp.attempted()
	}
	scope.finish(m.enqueued, errs)
	return attempts
}

// Marks are message-scoped: when one sample of a message backpressures, the
// whole message NAKs, so a sibling sample whose fanout fully enqueued must be
// skipped on the redelivery too, not re-fired.
func TestHandleMessage_RedeliverySkipsFullyEnqueuedSiblingSample(t *testing.T) {
	t.Parallel()
	disp := &scriptedDispatcher{}
	m := &MetricListener{dispatcher: disp, enqueued: newEnqueueDedup(1024), maxFailureCount: 100}

	// Delivery 1: sample 0 enqueues everything; sample 1 hits a full queue on B.
	fanoutSamples(t, m, disp, vtnats.MsgMeta{Stream: "SIG", StreamSeq: 9, NumDelivered: 1}, nil, []string{"B"})

	// Delivery 2, queue drained: sample 0 has nothing left, sample 1 only B.
	got := fanoutSamples(t, m, disp, vtnats.MsgMeta{Stream: "SIG", StreamSeq: 9, NumDelivered: 2}, nil, nil)
	assert.Empty(t, got[0], "a sample that fully enqueued must not re-fire when a sibling sample NAKs the message")
	assert.Equal(t, []string{"B"}, got[1])
}

// Marks carry the sample index: two samples of one metric in one message must
// not skip each other's failed webhooks on the redelivery.
func TestHandleMessage_MarksAreKeyedBySample(t *testing.T) {
	t.Parallel()
	disp := &scriptedDispatcher{}
	m := &MetricListener{dispatcher: disp, enqueued: newEnqueueDedup(1024), maxFailureCount: 100}

	// Delivery 1: sample 0 fails B, sample 1 fails A.
	fanoutSamples(t, m, disp, vtnats.MsgMeta{Stream: "SIG", StreamSeq: 11, NumDelivered: 1}, []string{"B"}, []string{"A"})

	// Delivery 2: each sample retries exactly the webhook it failed.
	got := fanoutSamples(t, m, disp, vtnats.MsgMeta{Stream: "SIG", StreamSeq: 11, NumDelivered: 2}, nil, nil)
	assert.Equal(t, []string{"B"}, got[0], "sample 0 must retry B even though sample 1 enqueued B")
	assert.Equal(t, []string{"A"}, got[1], "sample 1 must retry A even though sample 0 enqueued A")
}
