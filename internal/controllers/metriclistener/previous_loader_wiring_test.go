package metriclistener

import (
	"context"
	"sync"
	"testing"

	"github.com/DIMO-Network/cloudevent"
	"github.com/DIMO-Network/model-garage/pkg/vss"
	"github.com/DIMO-Network/vt/internal/db/models"
	"github.com/DIMO-Network/vt/internal/services/triggerevaluator"
	"github.com/DIMO-Network/vt/internal/services/triggersrepo"
	"github.com/DIMO-Network/vt/internal/services/webhookcache"
	"github.com/google/cel-go/cel"
	"github.com/stretchr/testify/require"
)

// staticCache returns a fixed webhook list for any lookup.
type staticCache struct {
	webhooks []*webhookcache.Webhook
}

func (c *staticCache) GetWebhooks(string, string, string) []*webhookcache.Webhook { return c.webhooks }
func (c *staticCache) ScheduleRefresh(context.Context)                            {}
func (c *staticCache) InvalidateVehicleTrigger(string, string)                    {}

// captureEvaluator records the SignalEvaluationData pointers it is handed so
// tests can assert what the listener wires into the fanout. Mutex-guarded:
// fanoutAndFire calls it from concurrent errgroup goroutines.
type captureEvaluator struct {
	mu   sync.Mutex
	seen []*triggerevaluator.SignalEvaluationData
}

func (e *captureEvaluator) EvaluateSignalTrigger(_ context.Context, _ *models.Trigger, _ cel.Program, _ bool, s *triggerevaluator.SignalEvaluationData) (*triggerevaluator.TriggerEvaluationResult, error) {
	e.mu.Lock()
	e.seen = append(e.seen, s)
	e.mu.Unlock()
	return &triggerevaluator.TriggerEvaluationResult{ShouldFire: false, ConditionNotMet: true}, nil
}

func (e *captureEvaluator) EvaluateEventTrigger(context.Context, *models.Trigger, cel.Program, bool, *triggerevaluator.EventEvaluationData) (*triggerevaluator.TriggerEvaluationResult, error) {
	return &triggerevaluator.TriggerEvaluationResult{ShouldFire: false, ConditionNotMet: true}, nil
}

// TestProcessSingleSignal_WiresFreshPreviousLoaderPerMessage asserts the
// listener side of the scale-review #5 fix: every inbound signal gets ONE
// fresh PreviousSignalLoader shared by its whole fanout (so the signal_history
// KV read is memoized within the message), and a NEW loader per message (so
// the memo can never go stale across messages — replicas would diverge if the
// cache outlived a single fanout).
func TestProcessSingleSignal_WiresFreshPreviousLoaderPerMessage(t *testing.T) {
	t.Parallel()
	eval := &captureEvaluator{}
	m := &MetricListener{
		webhookCache: &staticCache{webhooks: []*webhookcache.Webhook{
			{Trigger: &models.Trigger{ID: "t1", Status: triggersrepo.StatusEnabled, MetricName: "vss.speed"}},
			{Trigger: &models.Trigger{ID: "t2", Status: triggersrepo.StatusEnabled, MetricName: "vss.speed"}},
		}},
		triggerEvaluator: eval,
		maxFailureCount:  100,
	}
	sig := vss.Signal{Data: vss.SignalData{Name: "speed", ValueNumber: 60}}

	require.NoError(t, m.processSingleSignal(context.Background(), sig, cloudevent.ERC721DID{}))
	require.Len(t, eval.seen, 2)
	require.NotNil(t, eval.seen[0].PrevLoader, "the fanout must carry a memoizing previous-signal loader")
	require.Same(t, eval.seen[0], eval.seen[1], "one shared SignalEvaluationData (and loader) per message fanout")

	// A second message must get its own loader — the memo is strictly
	// per-message, never a cross-message cache.
	first := eval.seen[0].PrevLoader
	eval.seen = nil
	require.NoError(t, m.processSingleSignal(context.Background(), sig, cloudevent.ERC721DID{}))
	require.Len(t, eval.seen, 2)
	require.NotSame(t, first, eval.seen[0].PrevLoader, "a new inbound message must not reuse the previous message's memo")
}
