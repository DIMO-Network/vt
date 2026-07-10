package metriclistener

import (
	"context"
	"encoding/json"
	"errors"
	"testing"

	"github.com/DIMO-Network/cloudevent"
	"github.com/DIMO-Network/vt/internal/controllers/webhook"
	"github.com/DIMO-Network/vt/internal/db/models"
	vtnats "github.com/DIMO-Network/vt/internal/nats"
	"github.com/DIMO-Network/vt/internal/services/triggerevaluator"
	"github.com/DIMO-Network/vt/internal/services/triggersrepo"
	"github.com/DIMO-Network/vt/internal/services/webhookcache"
	"github.com/DIMO-Network/vt/internal/services/webhookdispatcher"
	"github.com/google/cel-go/cel"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type fakeDispatcher struct {
	err   error
	calls int
}

func (f *fakeDispatcher) Enqueue(context.Context, webhookdispatcher.Job) error {
	f.calls++
	return f.err
}

func fireResult(*triggerevaluator.TriggerEvaluationResult) triggerEvalFn[triggerevaluator.SignalEvaluationData] {
	return func(context.Context, *models.Trigger, cel.Program, bool, *triggerevaluator.SignalEvaluationData) (*triggerevaluator.TriggerEvaluationResult, error) {
		return &triggerevaluator.TriggerEvaluationResult{ShouldFire: true}, nil
	}
}

func okBuild(*models.Trigger, *triggerevaluator.SignalEvaluationData) (*cloudevent.CloudEvent[webhook.WebhookPayload], error) {
	return &cloudevent.CloudEvent[webhook.WebhookPayload]{}, nil
}

func oneWebhook() []*webhookcache.Webhook {
	return []*webhookcache.Webhook{{Trigger: &models.Trigger{ID: "t1", Status: triggersrepo.StatusEnabled}}}
}

// TestFanoutAndFire_PropagatesBackpressure pins the scale-review #3 fix: when the dispatch
// queue is full, Enqueue returns ErrQueueFull (wrapping ErrBackpressure) and fanoutAndFire
// MUST propagate it so the JetStream message is NAK'd + redelivered — not swallowed, which
// ACKs the message and silently loses the fire.
func TestFanoutAndFire_PropagatesBackpressure(t *testing.T) {
	m := &MetricListener{dispatcher: &fakeDispatcher{err: webhookdispatcher.ErrQueueFull}, maxFailureCount: 100}
	err := fanoutAndFire(context.Background(), m, oneWebhook(), cloudevent.ERC721DID{},
		json.RawMessage("{}"), &triggerevaluator.SignalEvaluationData{},
		fireResult(nil), okBuild, false)
	require.Error(t, err, "a full dispatch queue must NOT be swallowed (that would ACK + silently drop the fire)")
	assert.True(t, errors.Is(err, vtnats.ErrBackpressure), "must wrap ErrBackpressure so the consumer NAKs + redelivers")
}

// TestFanoutAndFire_SwallowsPerWebhookEvalError keeps the existing contract: a per-webhook
// failure (bad CEL, build error) is logged and swallowed so one bad webhook can't poison
// (NAK/redeliver) the whole inbound message.
func TestFanoutAndFire_SwallowsPerWebhookEvalError(t *testing.T) {
	m := &MetricListener{dispatcher: &fakeDispatcher{}, maxFailureCount: 100}
	failEval := func(context.Context, *models.Trigger, cel.Program, bool, *triggerevaluator.SignalEvaluationData) (*triggerevaluator.TriggerEvaluationResult, error) {
		return nil, errors.New("bad CEL condition")
	}
	err := fanoutAndFire(context.Background(), m, oneWebhook(), cloudevent.ERC721DID{},
		json.RawMessage("{}"), &triggerevaluator.SignalEvaluationData{}, failEval, okBuild, false)
	assert.NoError(t, err, "a per-webhook eval failure must be swallowed, not NAK the whole message")
}
