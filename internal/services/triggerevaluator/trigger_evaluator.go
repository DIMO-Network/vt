package triggerevaluator

import (
	"context"
	"encoding/json"
	"net/http"
	"sync"
	"time"

	"github.com/DIMO-Network/model-garage/pkg/vss"
	"github.com/DIMO-Network/server-garage/pkg/richerrors"
	"github.com/DIMO-Network/vt/internal/access"
	"github.com/DIMO-Network/vt/internal/celcondition"
	"github.com/DIMO-Network/vt/internal/db/models"
	"github.com/DIMO-Network/vt/internal/services/triggerstate"
	"github.com/DIMO-Network/vt/internal/signals"
	"github.com/google/cel-go/cel"
	"github.com/rs/zerolog"
)

// SignalEvaluationData is a struct that contains the data needed to evaluate a signal trigger.
type SignalEvaluationData struct {
	Signal     vss.Signal
	VehicleDID string
	Def        signals.SignalDefinition
	RawData    json.RawMessage
	// PrevLoader memoizes the previous-signal (signal_history) KV read across
	// every webhook evaluated for this ONE inbound message. The listener
	// creates a fresh loader per message; nil (tests, callers without a
	// fanout) falls back to a per-call read. See PreviousSignalLoader.
	PrevLoader *PreviousSignalLoader
}

// PreviousSignalLoader is a per-message, single-flight memo for the
// signal_history KV read (scale review #5). Within one inbound message's
// fanout every transition trigger on the same (vehicle, metric) reads the
// SAME signal_history key — the fanout shares one SignalEvaluationData, and
// all webhooks in a dispatch bucket share the vehicle and metric by
// construction (the webhook cache buckets by service:metricName). Without the
// memo, N transition webhooks cost N identical KV round-trips to the bucket's
// raft leader per sample.
//
// Scope is strictly one message's fanout: the loader lives on the
// SignalEvaluationData and dies with it. It must NEVER become a cross-message
// cache — RecordFire on another replica can update the baseline between
// messages, and a longer-lived memo would evaluate transitions against a
// stale previous value.
type PreviousSignalLoader struct {
	once sync.Once
	sig  vss.Signal
}

// Load returns the memoized previous signal, invoking fetch exactly once
// across all concurrent callers (fanoutAndFire evaluates webhooks in an
// errgroup; sync.Once gives the single-flight guarantee).
func (l *PreviousSignalLoader) Load(fetch func() vss.Signal) vss.Signal {
	l.once.Do(func() { l.sig = fetch() })
	return l.sig
}

// EventEvaluationData is a struct that contains the data needed to evaluate an event trigger.
type EventEvaluationData struct {
	Event      vss.Event
	VehicleDID string
	RawData    json.RawMessage
}

// StateStore is the evaluator's read-only view of the NATS KV state buckets.
// LastFire drives the cooldown check and the per-trigger previousEvent input;
// LastMetric drives the cross-trigger previousValue input on the signal path.
// A nil store, a miss, or a transport error all degrade to "no prior data"
// so evaluation never blocks on NATS - the cost is one redundant fire when
// state is unavailable, which is acceptable given at-least-once delivery.
type StateStore interface {
	LastFire(ctx context.Context, triggerID string, vehicleDID string) (triggerstate.Record, bool, error)
	LastMetric(ctx context.Context, vehicleDID string, metricName string) (triggerstate.MetricRecord, bool, error)
}

// TriggerEvaluator handles trigger condition evaluation and related logic
type TriggerEvaluator struct {
	access AccessChecker
	state  StateStore
}

type TriggerEvaluationResult struct {
	ShouldFire     bool
	CoolDownNotMet bool
	// PermissionDenied: no grant gives the webhook's owner this data of the
	// vehicle. The listener unsubscribes the vehicle.
	PermissionDenied bool
	// NotCovered: the owner holds a grant, but it does not cover this data
	// point: its timestamp is outside the times the grant covers, or somebody
	// else holds the vehicle exclusively for now. Nothing is sent and the
	// subscription stays, since the grant may cover later data.
	NotCovered      bool
	ConditionNotMet bool
}

// AccessChecker says whether owner may be sent vehicle's data timestamped at,
// which takes every one of abilities. An error means there was no answer and
// is never a denial.
type AccessChecker interface {
	Check(ctx context.Context, owner, vehicleDID string, abilities []string, at time.Time) (access.Decision, error)
}

// NewTriggerEvaluator creates a new TriggerEvaluator. State is required for
// production wiring; tests can pass nil to exercise the zero-previous-value
// path. The DB-backed previousValue / cooldown fallback was removed - all
// state lives in NATS now (see internal/services/triggerstate).
func NewTriggerEvaluator(a AccessChecker) *TriggerEvaluator {
	return &TriggerEvaluator{access: a}
}

// WithStateStore returns a copy of the evaluator wired to a state store.
func (t *TriggerEvaluator) WithStateStore(s StateStore) *TriggerEvaluator {
	cp := *t
	cp.state = s
	return &cp
}

// EvaluateSignalTrigger evaluates a signal trigger and returns whether it should fire.
//
// Order matters under load. The CEL condition is pure CPU and short-circuits
// the overwhelmingly common case - a threshold that is almost never true -
// before we spend any NATS-KV round trip or the org host call. So we run
// CEL first and only pay for the permission check and the cooldown KV read once
// the condition actually matches. The fire decision is unchanged: it still
// requires condition AND permission AND cooldown; only the short-circuit order
// and the skip of an unreferenced previous-signal read differ.
//
// referencesPrevious is the compile-time flag from the webhook cache: when the
// program never reads a previous* variable, the signal_history KV read is not
// an input to the decision, so we skip it and evaluate against a zero previous
// signal (identical to a first-time-fire / KV-miss).
func (t *TriggerEvaluator) EvaluateSignalTrigger(ctx context.Context, trigger *models.Trigger, program cel.Program, referencesPrevious bool, signal *SignalEvaluationData) (*TriggerEvaluationResult, error) {
	// Previous signal for CEL transition conditions: the snapshot from the
	// most recent fire of any trigger on this (vehicle, metric), from the
	// signal_history KV bucket. Only read it when the compiled condition
	// actually references a previous* variable; otherwise a zero-valued
	// previousSignal produces the same result and costs no round trip.
	var previousSignal vss.Signal
	if referencesPrevious {
		if signal.PrevLoader != nil {
			// Memoized per-message: the first transition webhook in the
			// fanout pays the KV round-trip, siblings reuse the result. The
			// closure's (vehicle, metric) is safe to capture from THIS
			// trigger because every webhook sharing the eval data shares the
			// metric (webhook-cache buckets are keyed service:metricName).
			previousSignal = signal.PrevLoader.Load(func() vss.Signal {
				return t.lookupPreviousSignal(ctx, signal.VehicleDID, trigger.MetricName)
			})
		} else {
			previousSignal = t.lookupPreviousSignal(ctx, signal.VehicleDID, trigger.MetricName)
		}
	}

	conditionMet, err := celcondition.EvaluateSignalCondition(program, &signal.Signal, &previousSignal, signal.Def.ValueType)
	if err != nil {
		return nil, richerrors.Error{
			Code:        http.StatusInternalServerError,
			Err:         err,
			ExternalMsg: "failed to evaluate CEL condition for signal trigger",
		}
	}
	if !conditionMet {
		return &TriggerEvaluationResult{
			ShouldFire:      false,
			ConditionNotMet: true,
		}, nil
	}

	// Condition matched: now it's worth the permission check. The owner must
	// be allowed this reading, so the check is against the reading's own
	// timestamp, not the time it arrived.
	decision, err := t.access.Check(ctx, trigger.OwnerDid, signal.VehicleDID, signal.Def.Permissions, signal.Signal.Data.Timestamp)
	if err != nil {
		return nil, richerrors.Error{
			Code:        http.StatusInternalServerError,
			Err:         err,
			ExternalMsg: "failed to check permissions for signal trigger",
		}
	}
	if res := refusal(decision); res != nil {
		return res, nil
	}

	// ...and the cooldown KV read.
	lastFired := t.lookupLastFireTime(ctx, trigger.ID, signal.VehicleDID)
	cooldownPassed, err := t.checkCooldown(trigger, lastFired)
	if err != nil {
		return nil, richerrors.Error{
			Code:        http.StatusInternalServerError,
			Err:         err,
			ExternalMsg: "failed to check cooldown",
		}
	}
	if !cooldownPassed {
		return &TriggerEvaluationResult{
			ShouldFire:     false,
			CoolDownNotMet: true,
		}, nil
	}

	return &TriggerEvaluationResult{
		ShouldFire: true,
	}, nil
}

// EvaluateEventTrigger evaluates an event trigger and returns whether it should fire.
//
// Same CEL-first ordering as EvaluateSignalTrigger. The event side is subtler
// because one trigger_state KV read carries BOTH the cooldown timestamp and the
// prior event snapshot. So: for a transition condition (referencesPrevious) we
// must read it up front to feed CEL, and reuse its timestamp for cooldown; for
// a non-transition condition we evaluate CEL against a zero previous event with
// no KV read, and only read trigger_state for the cooldown timestamp after the
// condition matches. Either way the fire decision is condition AND permission
// AND cooldown, unchanged.
func (t *TriggerEvaluator) EvaluateEventTrigger(ctx context.Context, trigger *models.Trigger, program cel.Program, referencesPrevious bool, ev *EventEvaluationData) (*TriggerEvaluationResult, error) {
	var (
		previousEvent vss.Event
		lastFired     time.Time
		haveLastFire  bool
	)
	if referencesPrevious {
		lastFired, previousEvent = t.lookupPreviousEvent(ctx, trigger.ID, ev.VehicleDID)
		haveLastFire = true
	}

	conditionMet, err := celcondition.EvaluateEventCondition(program, &ev.Event, &previousEvent)
	if err != nil {
		return nil, richerrors.Error{
			Code:        http.StatusInternalServerError,
			Err:         err,
			ExternalMsg: "failed to evaluate CEL condition for event trigger",
		}
	}
	if !conditionMet {
		return &TriggerEvaluationResult{
			ShouldFire:      false,
			ConditionNotMet: true,
		}, nil
	}

	decision, err := t.access.Check(ctx, trigger.OwnerDid, ev.VehicleDID, signals.DefaultPermissions, ev.Event.Data.Timestamp)
	if err != nil {
		return nil, richerrors.Error{
			Code:        http.StatusInternalServerError,
			Err:         err,
			ExternalMsg: "failed to check permissions for event trigger",
		}
	}
	if res := refusal(decision); res != nil {
		return res, nil
	}

	if !haveLastFire {
		lastFired, _ = t.lookupPreviousEvent(ctx, trigger.ID, ev.VehicleDID)
	}
	cooldownPassed, err := t.checkCooldown(trigger, lastFired)
	if err != nil {
		return nil, richerrors.Error{
			Code:        http.StatusInternalServerError,
			Err:         err,
			ExternalMsg: "failed to check cooldown for event trigger",
		}
	}
	if !cooldownPassed {
		return &TriggerEvaluationResult{
			ShouldFire:     false,
			CoolDownNotMet: true,
		}, nil
	}

	return &TriggerEvaluationResult{
		ShouldFire: true,
	}, nil
}

// refusal turns an access decision into the result that stops an evaluation,
// or nil when the owner may be sent the data.
func refusal(d access.Decision) *TriggerEvaluationResult {
	switch d {
	case access.Allowed:
		return nil
	case access.Outside:
		return &TriggerEvaluationResult{NotCovered: true}
	default:
		return &TriggerEvaluationResult{PermissionDenied: true}
	}
}

// checkCooldown checks if the cooldown period has passed since the last trigger.
func (e *TriggerEvaluator) checkCooldown(t *models.Trigger, lastTriggeredAt time.Time) (bool, error) {
	if lastTriggeredAt.IsZero() {
		return true, nil
	}
	cooldown := time.Duration(t.CooldownPeriod) * time.Second
	return time.Since(lastTriggeredAt) >= cooldown, nil
}

// lookupLastFireTime returns the last fire timestamp from the trigger_state
// KV bucket. Errors and misses both return zero time so evaluation proceeds
// (matching first-time behavior).
func (t *TriggerEvaluator) lookupLastFireTime(ctx context.Context, triggerID string, vehicleDID string) time.Time {
	if t.state == nil {
		return time.Time{}
	}
	rec, ok, _ := t.state.LastFire(ctx, triggerID, vehicleDID)
	if !ok {
		return time.Time{}
	}
	return rec.LastFiredAt
}

// lookupPreviousSignal returns the most recent signal payload across any
// trigger for this (vehicle, metric). Used as the previousValue input for
// transition CEL conditions like `valueNumber != previousValue`. Errors and
// misses return a zero-valued Signal; decode errors bump a metric so silent
// corruption is observable.
func (t *TriggerEvaluator) lookupPreviousSignal(ctx context.Context, vehicleDID string, metricName string) vss.Signal {
	if t.state == nil {
		return vss.Signal{}
	}
	rec, ok, _ := t.state.LastMetric(ctx, vehicleDID, metricName)
	if !ok || len(rec.LastSnapshot) == 0 {
		return vss.Signal{}
	}
	var sig vss.Signal
	if err := json.Unmarshal(rec.LastSnapshot, &sig); err != nil {
		if preview := triggerstate.MetricsDecodeErrorWithSample("signal_history", rec.LastSnapshot, 100); preview != "" {
			zerolog.Ctx(ctx).Warn().Err(err).Str("bucket", "signal_history").Str("preview", preview).Msg("kv decode error sample")
		}
		return vss.Signal{}
	}
	return sig
}

// lookupPreviousEvent returns both the cooldown timestamp and the snapshot of
// the most recent fire of this trigger on this vehicle in one KV round-trip.
// Errors and misses return zero values; decode errors bump a metric.
func (t *TriggerEvaluator) lookupPreviousEvent(ctx context.Context, triggerID string, vehicleDID string) (time.Time, vss.Event) {
	if t.state == nil {
		return time.Time{}, vss.Event{}
	}
	rec, ok, _ := t.state.LastFire(ctx, triggerID, vehicleDID)
	if !ok {
		return time.Time{}, vss.Event{}
	}
	var ev vss.Event
	if len(rec.LastSnapshot) > 0 {
		if err := json.Unmarshal(rec.LastSnapshot, &ev); err != nil {
			if preview := triggerstate.MetricsDecodeErrorWithSample("trigger_state", rec.LastSnapshot, 100); preview != "" {
				zerolog.Ctx(ctx).Warn().Err(err).Str("bucket", "trigger_state").Str("preview", preview).Msg("kv decode error sample")
			}
		}
	}
	return rec.LastFiredAt, ev
}
