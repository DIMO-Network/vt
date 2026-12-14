package metriclistener

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"time"

	"github.com/DIMO-Network/cloudevent"
	"github.com/DIMO-Network/vt/internal/config"
	"github.com/DIMO-Network/vt/internal/controllers/webhook"
	"github.com/DIMO-Network/vt/internal/db/models"
	vtnats "github.com/DIMO-Network/vt/internal/nats"
	"github.com/DIMO-Network/vt/internal/services/triggerevaluator"
	"github.com/DIMO-Network/vt/internal/services/triggersrepo"
	"github.com/DIMO-Network/vt/internal/services/webhookcache"
	"github.com/DIMO-Network/vt/internal/services/webhookdispatcher"
	"github.com/google/cel-go/cel"
	"github.com/google/uuid"
)

// TriggerRepo is the listener's narrowed view of triggersrepo. The listener
// only deletes vehicle subscriptions when permissions are revoked; failure-
// count writes and reset live with the dispatcher post-Kafka deletion.
type TriggerRepo interface {
	DeleteVehicleSubscription(ctx context.Context, triggerID string, assetDid string) (int64, error)
}

type TriggerEvaluator interface {
	EvaluateSignalTrigger(ctx context.Context, trigger *models.Trigger, program cel.Program, referencesPrevious bool, signal *triggerevaluator.SignalEvaluationData) (*triggerevaluator.TriggerEvaluationResult, error)
	EvaluateEventTrigger(ctx context.Context, trigger *models.Trigger, program cel.Program, referencesPrevious bool, ev *triggerevaluator.EventEvaluationData) (*triggerevaluator.TriggerEvaluationResult, error)
}

type WebhookCache interface {
	GetWebhooks(vehicleDID string, service string, metricName string) []*webhookcache.Webhook
	ScheduleRefresh(ctx context.Context)
	InvalidateVehicleTrigger(assetDID, triggerID string)
}

// WebhookDispatcher is the sink for evaluated triggers. The production
// implementation lives in internal/services/webhookdispatcher and owns
// send + state + audit + failure-count bookkeeping.
type WebhookDispatcher interface {
	Enqueue(ctx context.Context, j webhookdispatcher.Job) error
}

// TriggerGate is the live, in-memory failure gate keyed by trigger ID (finding
// #3d). The dispatcher writes delivery failures to Postgres, which the cached
// webhook struct only reflects after the ~5-min refresh; this gate is updated
// by the dispatcher in real time so ShouldAttemptWebhook stops enqueueing a
// dead target within seconds. nil disables the live gate (falls back to the
// cached failure count alone).
type TriggerGate interface {
	Tripped(triggerID string) bool
}

// MetricListener parses inbound CloudEvent payloads, runs each matching
// trigger's CEL condition against the per-vehicle state snapshot, and hands
// firing triggers off to the dispatcher.
//
// Post-Kafka rip the listener owns only evaluation; delivery, state, audit,
// and circuit-breaker live in webhookdispatcher.Dispatcher. The dispatcher
// is required - inline delivery has been removed because it duplicated
// every responsibility the dispatcher already owned.
type MetricListener struct {
	webhookCache     WebhookCache
	repo             TriggerRepo
	triggerEvaluator TriggerEvaluator
	dispatcher       WebhookDispatcher
	triggerGate      TriggerGate
	maxFailureCount  int
	// enqueued marks (stream message, trigger) pairs whose webhook was
	// successfully handed to the dispatcher ON A FANOUT THAT ENDED IN A
	// BACKPRESSURE NAK, so the redelivery of that message skips them instead
	// of re-feeding the full queue (scale review #6). Fully-ACK'd fanouts
	// never write marks - no redelivery will ever read them (adversarial
	// review F3). nil (tests) disables the dedup — enqueueDedup methods are
	// nil-safe.
	enqueued *enqueueDedup
}

// NewMetricsListener constructs a listener wired to the supplied dispatcher.
// The dispatcher may be nil in unit tests that don't exercise the fire path;
// fanoutAndFire short-circuits when no webhook subscribers match. gate may be
// nil to fall back to the cached failure count alone.
func NewMetricsListener(wc WebhookCache,
	repo TriggerRepo,
	triggerEvaluator TriggerEvaluator,
	dispatcher WebhookDispatcher,
	gate TriggerGate,
	settings *config.Settings,
) *MetricListener {
	failureCount := int(settings.MaxWebhookFailureCount)
	if failureCount < 1 {
		failureCount = 1
	}
	return &MetricListener{
		webhookCache:     wc,
		repo:             repo,
		triggerEvaluator: triggerEvaluator,
		dispatcher:       dispatcher,
		triggerGate:      gate,
		maxFailureCount:  failureCount,
		enqueued:         newEnqueueDedup(defaultEnqueueDedupSize),
	}
}

// handleTriggeredWebhook is the post-eval hand-off: the circuit-breaker
// check stays here so we never enqueue work for disabled/failed triggers,
// then we Enqueue. ErrQueueFull bubbles back to the JetStream handler which
// nak's it with the long backpressure delay. historyReferenced flags whether
// the signal_history baseline write has any reader on this metric (see
// anyReferencesPrevious). scope collects the successful enqueue for this
// sample of the message; the message's handler flushes it into the dedup ring
// only if the message ends up NAK'ing (adversarial review F3 - an ACK'd message never
// redelivers, so its marks would only churn the ring).
func (m *MetricListener) handleTriggeredWebhook(ctx context.Context, trigger *models.Trigger, metricData []byte, payload *cloudevent.CloudEvent[webhook.WebhookPayload], historyReferenced bool, scope *messageScope) error {
	if !m.ShouldAttemptWebhook(trigger) {
		return nil
	}
	if m.dispatcher == nil {
		// Test mode: no dispatcher wired. Silently swallow so tests that
		// exercise only the eval path don't have to thread a mock through.
		return nil
	}
	if err := m.dispatcher.Enqueue(ctx, webhookdispatcher.Job{
		Trigger:           trigger,
		Payload:           payload,
		Snapshot:          metricData,
		MetricName:        trigger.MetricName,
		VehicleDID:        payload.Data.AssetDID,
		HistoryReferenced: historyReferenced,
	}); err != nil {
		return err
	}
	// Collect the successful enqueue against this stream message so that IF
	// the fanout NAKs (a sibling hit backpressure), the redelivery skips it.
	// Collected at enqueue - not delivery - because enqueue is the point past
	// which the dispatcher owns the job and re-running the fanout would
	// duplicate it.
	if meta, ok := vtnats.MsgMetaFromContext(ctx); ok && scope != nil {
		scope.marks.add(enqueueKey{stream: meta.Stream, seq: meta.StreamSeq, sample: scope.sample, triggerID: trigger.ID})
	}
	return nil
}

// createWebhookPayload creates a standardized webhook payload. The CloudEvent
// ID is derived deterministically from (triggerID, sourceID) so receivers
// can dedup across JetStream redelivery: the same source signal/event
// re-evaluated by another replica produces the same webhook ID. Falls back
// to a random UUID when sourceID is empty (defensive; the call sites all
// pass a CloudEvent ID from the inbound payload).
func (m *MetricListener) createWebhookPayload(trigger *models.Trigger, assetDid string, sourceID string) *cloudevent.CloudEvent[webhook.WebhookPayload] {
	id := webhookID(trigger.ID, sourceID)
	payload := &cloudevent.CloudEvent[webhook.WebhookPayload]{
		CloudEventHeader: cloudevent.CloudEventHeader{
			ID: id,
			// Source is hardcoded today. The right value is the 0x address
			// of the DIMO storage node that emitted the signal/event we
			// fired on - that's the only identity that lets receivers
			// verify CloudEvent provenance. Blocked on storage-node
			// identity being available to the evaluator at runtime; tracked
			// in PROD_HARDENING_V2.md item P. Until that lands, "vehicle-
			// triggers-api" stamps the dispatcher service identity, which
			// is at least stable.
			Source:          "vt",
			Subject:         assetDid,
			Time:            time.Now().UTC(),
			DataContentType: "application/json",
			DataVersion:     trigger.Service + "/v1.0",
			Type:            "dimo.trigger",
			SpecVersion:     "1.0",
		},
		Data: webhook.WebhookPayload{
			Service:     trigger.Service,
			MetricName:  trigger.MetricName,
			WebhookID:   trigger.ID,
			WebhookName: trigger.DisplayName,
			AssetDID:    assetDid,
			Condition:   trigger.Condition,
		},
	}
	return payload
}

// webhookID returns a deterministic CloudEvent ID for a fire. The output is
// stable across JetStream redelivery so receivers can deduplicate.
func webhookID(triggerID, sourceID string) string {
	if sourceID == "" {
		return uuid.New().String()
	}
	sum := sha256.Sum256([]byte(triggerID + "|" + sourceID))
	return hex.EncodeToString(sum[:16]) // 128 bits is plenty for collision-safe dedup
}

// ShouldAttemptWebhook is the circuit-breaker check: skip enqueue when the
// trigger is disabled, deleted, at the (cached) failure threshold, or tripped
// in the live gate.
//
// The cached trigger.FailureCount lags: the dispatcher writes failures to
// Postgres and this struct only refreshes every ~5 min, so on its own a dead
// target keeps getting enqueued for minutes. The live gate (finding #3d),
// updated by the dispatcher on every delivery outcome, closes that window to
// the breaker cooldown.
func (m *MetricListener) ShouldAttemptWebhook(trigger *models.Trigger) bool {
	if trigger.Status != triggersrepo.StatusEnabled {
		return false
	}
	if trigger.FailureCount >= m.maxFailureCount {
		return false
	}
	if m.triggerGate != nil && m.triggerGate.Tripped(trigger.ID) {
		return false
	}
	return true
}
