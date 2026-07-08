package metriclistener

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/DIMO-Network/cloudevent"
	"github.com/DIMO-Network/model-garage/pkg/vss"
	"github.com/DIMO-Network/vt/internal/controllers/webhook"
	"github.com/DIMO-Network/vt/internal/db/models"
	"github.com/DIMO-Network/vt/internal/services/triggerevaluator"
	"github.com/DIMO-Network/vt/internal/services/triggersrepo"
	"github.com/DIMO-Network/vt/internal/signals"
)

// HandleSignalPayload parses a SignalCloudEvent and evaluates triggers
// against each unpacked signal. The NATS pull-loop entry point.
func (m *MetricListener) HandleSignalPayload(ctx context.Context, payload []byte) error {
	var signalCE vss.SignalCloudEvent
	if err := json.Unmarshal(payload, &signalCE); err != nil {
		return fmt.Errorf("failed to parse signal CloudEvent: %w", err)
	}

	sigs := vss.UnpackSignals(signalCE)

	vehicleDID, err := cloudevent.DecodeERC721DID(signalCE.Subject)
	if err != nil {
		return fmt.Errorf("failed to decode ERC721DID from envelope: %w", err)
	}

	var errs error
	for _, sig := range sigs {
		if err := m.processSingleSignal(ctx, sig, vehicleDID); err != nil {
			errs = errors.Join(errs, err)
		}
	}
	return errs
}

// inferSignalValueType returns the value type for payload/CEL when the signal is not in the schema.
func inferSignalValueType(sig vss.Signal) string {
	if sig.Data.ValueLocation != (vss.Location{}) {
		return signals.LocationType
	}
	if sig.Data.ValueString != "" {
		return signals.StringType
	}
	return signals.NumberType
}

func (m *MetricListener) processSingleSignal(ctx context.Context, sig vss.Signal, vehicleDID cloudevent.ERC721DID) error {
	// Subscriber check first. Most signals in the firehose have no matching
	// webhook, so look that up before spending anything per-signal - the JSON
	// marshal of the raw snapshot in particular is pure waste on a signal
	// nobody subscribes to.
	webhooks := m.webhookCache.GetWebhooks(vehicleDID.String(), triggersrepo.ServiceSignal, signals.VSSPrefix+sig.Data.Name)
	if len(webhooks) == 0 {
		return nil
	}
	rawPayload, err := json.Marshal(sig)
	if err != nil {
		return fmt.Errorf("failed to marshal signal: %w", err)
	}
	signalDef := signals.GetSignalDefinitionOrDefault(sig.Data.Name, inferSignalValueType(sig))
	eval := &triggerevaluator.SignalEvaluationData{
		Signal:     sig,
		VehicleDID: vehicleDID,
		Def:        signalDef,
		RawData:    rawPayload,
	}
	return fanoutAndFire(ctx, m, webhooks, vehicleDID, rawPayload, eval,
		m.triggerEvaluator.EvaluateSignalTrigger, m.createSignalPayload)
}

func (m *MetricListener) createSignalPayload(trigger *models.Trigger, sigEval *triggerevaluator.SignalEvaluationData) (*cloudevent.CloudEvent[webhook.WebhookPayload], error) {
	var signalValue any
	switch sigEval.Def.ValueType {
	case signals.NumberType:
		signalValue = sigEval.Signal.Data.ValueNumber
	case signals.StringType:
		signalValue = sigEval.Signal.Data.ValueString
	case signals.LocationType:
		signalValue = sigEval.Signal.Data.ValueLocation
	default:
		return nil, fmt.Errorf("unsupported signal type: %s", sigEval.Def.ValueType)
	}
	payload := m.createWebhookPayload(trigger, sigEval.VehicleDID, sigEval.Signal.ID)
	payload.Data.Signal = &webhook.SignalData{
		Name:      sigEval.Signal.Data.Name,
		Source:    sigEval.Signal.Source,
		Units:     sigEval.Def.Unit,
		Timestamp: sigEval.Signal.Data.Timestamp,
		Producer:  sigEval.Signal.Producer,
		ValueType: sigEval.Def.ValueType,
		Value:     signalValue,
	}
	return payload, nil
}
