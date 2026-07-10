package metriclistener

import (
	"context"
	"encoding/json"
	"errors"
	"sync"
	"testing"

	"github.com/DIMO-Network/cloudevent"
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

	err := fanoutAndFire(context.Background(), m, threeWebhooks(), cloudevent.ERC721DID{},
		json.RawMessage("{}"), &triggerevaluator.SignalEvaluationData{}, fireResult(nil), okBuild, false)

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
	err := fanoutAndFire(ctx1, m, threeWebhooks(), cloudevent.ERC721DID{},
		json.RawMessage("{}"), &triggerevaluator.SignalEvaluationData{}, fireResult(nil), okBuild, false)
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
	err = fanoutAndFire(ctx2, m, threeWebhooks(), cloudevent.ERC721DID{},
		json.RawMessage("{}"), &triggerevaluator.SignalEvaluationData{}, fireResult(nil), okBuild, false)
	require.NoError(t, err)
	assert.Equal(t, []string{"B"}, disp.attempted(), "redelivery must skip already-enqueued siblings")

	// A DIFFERENT stream message with the same trigger IDs must not be
	// confused with the deduped one — the key is (stream, seq, trigger).
	disp.mu.Lock()
	disp.attempts = nil
	disp.mu.Unlock()
	ctx3 := vtnats.WithMsgMeta(context.Background(), vtnats.MsgMeta{Stream: "SIG", StreamSeq: 8, NumDelivered: 1})
	require.NoError(t, fanoutAndFire(ctx3, m, threeWebhooks(), cloudevent.ERC721DID{},
		json.RawMessage("{}"), &triggerevaluator.SignalEvaluationData{}, fireResult(nil), okBuild, false))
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
	require.NoError(t, fanoutAndFire(ctx, m, threeWebhooks(), cloudevent.ERC721DID{},
		json.RawMessage("{}"), &triggerevaluator.SignalEvaluationData{}, fireResult(nil), okBuild, false))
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
