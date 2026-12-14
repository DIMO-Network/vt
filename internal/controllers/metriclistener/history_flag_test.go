package metriclistener

import (
	"context"
	"testing"

	"github.com/DIMO-Network/model-garage/pkg/vss"
	"github.com/DIMO-Network/vt/internal/db/models"
	"github.com/DIMO-Network/vt/internal/services/triggerevaluator"
	"github.com/DIMO-Network/vt/internal/services/triggersrepo"
	"github.com/DIMO-Network/vt/internal/services/webhookcache"
	"github.com/DIMO-Network/vt/internal/services/webhookdispatcher"
	"github.com/google/cel-go/cel"
	"github.com/stretchr/testify/require"
)

// recordingDispatcher captures every enqueued job. No mutex needed for the
// single-webhook cases; the multi-webhook test reads only after fanout
// returns, and fanoutAndFire's group.Wait is the happens-before edge — but
// keep it simple and reuse selectiveDispatcher-style locking anyway.
type recordingDispatcher struct {
	jobs chan webhookdispatcher.Job
}

func newRecordingDispatcher(n int) *recordingDispatcher {
	return &recordingDispatcher{jobs: make(chan webhookdispatcher.Job, n)}
}

func (d *recordingDispatcher) Enqueue(_ context.Context, j webhookdispatcher.Job) error {
	d.jobs <- j
	return nil
}

func (d *recordingDispatcher) drain() []webhookdispatcher.Job {
	out := make([]webhookdispatcher.Job, 0, len(d.jobs))
	for {
		select {
		case j := <-d.jobs:
			out = append(out, j)
		default:
			return out
		}
	}
}

// TestProcessSingleSignal_HistoryReferencedIsMetricScoped pins the
// scale-review #17a semantics: the signal_history baseline write is worth
// paying only when SOME subscriber on this (vehicle, metric) has a
// transition condition. The flag is metric-scoped, not trigger-scoped — a
// firing trigger that doesn't reference previous must still request the
// write when a SIBLING on the same metric does, because that sibling reads
// the baseline this fire establishes.
func TestProcessSingleSignal_HistoryReferencedIsMetricScoped(t *testing.T) {
	t.Parallel()
	sig := vss.Signal{Data: vss.SignalData{Name: "speed", ValueNumber: 60}}

	t.Run("no transition subscriber -> flag false", func(t *testing.T) {
		t.Parallel()
		disp := newRecordingDispatcher(4)
		m := &MetricListener{
			webhookCache: &staticCache{webhooks: []*webhookcache.Webhook{
				{Trigger: &models.Trigger{ID: "a", Status: triggersrepo.StatusEnabled, MetricName: "vss.speed"}},
				{Trigger: &models.Trigger{ID: "b", Status: triggersrepo.StatusEnabled, MetricName: "vss.speed"}},
			}},
			triggerEvaluator: &fireAllEvaluator{},
			dispatcher:       disp,
			maxFailureCount:  100,
		}
		require.NoError(t, m.processSingleSignal(context.Background(), sig, "did:dimo:veh42", nil))
		jobs := disp.drain()
		require.Len(t, jobs, 2)
		for _, j := range jobs {
			require.False(t, j.HistoryReferenced, "no subscriber references previous -> the history Put is pure waste and must be skipped")
		}
	})

	t.Run("one transition subscriber -> flag true on every job", func(t *testing.T) {
		t.Parallel()
		disp := newRecordingDispatcher(4)
		m := &MetricListener{
			webhookCache: &staticCache{webhooks: []*webhookcache.Webhook{
				{Trigger: &models.Trigger{ID: "plain", Status: triggersrepo.StatusEnabled, MetricName: "vss.speed"}},
				{Trigger: &models.Trigger{ID: "transition", Status: triggersrepo.StatusEnabled, MetricName: "vss.speed"}, ReferencesPrevious: true},
			}},
			triggerEvaluator: &fireAllEvaluator{},
			dispatcher:       disp,
			maxFailureCount:  100,
		}
		require.NoError(t, m.processSingleSignal(context.Background(), sig, "did:dimo:veh42", nil))
		jobs := disp.drain()
		require.Len(t, jobs, 2)
		for _, j := range jobs {
			require.True(t, j.HistoryReferenced,
				"a transition sibling on the metric reads the baseline, so EVERY fire on the metric must write it (trigger %s)", j.Trigger.ID)
		}
	})
}

// TestProcessSingleEvent_NeverRequestsHistory: the event path never reads
// signal_history (event transition state rides trigger_state, keyed per
// trigger), so event fires must never request the baseline write — even for
// transition event triggers.
func TestProcessSingleEvent_NeverRequestsHistory(t *testing.T) {
	t.Parallel()
	disp := newRecordingDispatcher(4)
	m := &MetricListener{
		webhookCache: &staticCache{webhooks: []*webhookcache.Webhook{
			{Trigger: &models.Trigger{ID: "ev", Status: triggersrepo.StatusEnabled, Service: triggersrepo.ServiceEvent, MetricName: "behavior.harshBraking"}, ReferencesPrevious: true},
		}},
		triggerEvaluator: &fireAllEvaluator{},
		dispatcher:       disp,
		maxFailureCount:  100,
	}
	ev := vss.Event{Data: vss.EventData{Name: "behavior.harshBraking"}}
	ev.Subject = "did:erc721:137:0xbA5738a18d83D41847dfFbDC6101d37C69c9B0cF:42"
	require.NoError(t, m.processSingleEvent(context.Background(), ev, nil))
	jobs := disp.drain()
	require.Len(t, jobs, 1)
	require.False(t, jobs[0].HistoryReferenced, "signal_history is never read on the event path; the write must be skipped")
}

// fireAllEvaluator fires unconditionally on both paths.
type fireAllEvaluator struct{}

func (fireAllEvaluator) EvaluateSignalTrigger(context.Context, *models.Trigger, cel.Program, bool, *triggerevaluator.SignalEvaluationData) (*triggerevaluator.TriggerEvaluationResult, error) {
	return &triggerevaluator.TriggerEvaluationResult{ShouldFire: true}, nil
}

func (fireAllEvaluator) EvaluateEventTrigger(context.Context, *models.Trigger, cel.Program, bool, *triggerevaluator.EventEvaluationData) (*triggerevaluator.TriggerEvaluationResult, error) {
	return &triggerevaluator.TriggerEvaluationResult{ShouldFire: true}, nil
}
