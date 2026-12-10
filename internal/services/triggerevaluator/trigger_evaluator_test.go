//go:generate go tool mockgen -source=trigger_evaluator.go -destination=trigger_evaluator_mock_test.go -package=triggerevaluator

package triggerevaluator

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"testing"
	"time"

	"github.com/DIMO-Network/model-garage/pkg/vss"
	"github.com/DIMO-Network/server-garage/pkg/richerrors"
	"github.com/DIMO-Network/vt/internal/access"
	"github.com/DIMO-Network/vt/internal/celcondition"
	"github.com/DIMO-Network/vt/internal/db/models"
	"github.com/DIMO-Network/vt/internal/services/triggerstate"
	"github.com/DIMO-Network/vt/internal/signals"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"
)

// noState satisfies StateStore with no records - used by tests that exercise
// permission paths where state should not be consulted.
type noState struct{}

func (noState) LastFire(context.Context, string, string) (triggerstate.Record, bool, error) {
	return triggerstate.Record{}, false, nil
}

func (noState) LastMetric(context.Context, string, string) (triggerstate.MetricRecord, bool, error) {
	return triggerstate.MetricRecord{}, false, nil
}

func TestNewTriggerEvaluator(t *testing.T) {
	t.Parallel()
	ctrl := gomock.NewController(t)
	mockTokenClient := NewMockAccessChecker(ctrl)
	evaluator := NewTriggerEvaluator(mockTokenClient).WithStateStore(noState{})
	require.NotNil(t, evaluator)
	assert.Equal(t, mockTokenClient, evaluator.access)
	assert.NotNil(t, evaluator.state)
}

func TestTriggerEvaluator_EvaluateSignalTrigger(t *testing.T) {
	t.Parallel()

	t.Run("successful evaluation - should fire", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		mockState := NewMockStateStore(ctrl)
		mockTokenClient := NewMockAccessChecker(ctrl)
		evaluator := NewTriggerEvaluator(mockTokenClient).WithStateStore(mockState)

		ctx := context.Background()
		trigger := createTestTrigger()
		signalData := createTestSignalData()
		program, err := celcondition.PrepareSignalCondition("value > previousValue", signalData.Def.ValueType)
		require.NoError(t, err)

		mockTokenClient.EXPECT().
			Check(ctx, trigger.OwnerDid, signalData.VehicleDID, signalData.Def.Permissions, gomock.Any()).
			Return(access.Allowed, nil)
		mockState.EXPECT().
			LastFire(ctx, trigger.ID, signalData.VehicleDID).
			Return(triggerstate.Record{LastFiredAt: time.Now().Add(-time.Hour)}, true, nil)
		// previousValue source - any trigger fired previously with value 59
		prev := snapShotFromSignal(t, vss.Signal{Data: vss.SignalData{ValueNumber: 59}})
		mockState.EXPECT().
			LastMetric(ctx, signalData.VehicleDID, trigger.MetricName).
			Return(triggerstate.MetricRecord{LastSnapshot: prev}, true, nil)

		result, err := evaluator.EvaluateSignalTrigger(ctx, trigger, program, true, signalData)
		require.NoError(t, err)
		require.NotNil(t, result)
		assert.True(t, result.ShouldFire)
		assert.False(t, result.PermissionDenied)
		assert.False(t, result.CoolDownNotMet)
		assert.False(t, result.ConditionNotMet)
	})

	t.Run("permission denied", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()
		mockTokenClient := NewMockAccessChecker(ctrl)
		evaluator := NewTriggerEvaluator(mockTokenClient).WithStateStore(noState{})

		ctx := context.Background()
		trigger := createTestTrigger()
		signalData := createTestSignalData()
		program, err := celcondition.PrepareSignalCondition("value > previousValue", signalData.Def.ValueType)
		require.NoError(t, err)

		mockTokenClient.EXPECT().
			Check(ctx, trigger.OwnerDid, signalData.VehicleDID, signalData.Def.Permissions, gomock.Any()).
			Return(access.Denied, nil)

		result, err := evaluator.EvaluateSignalTrigger(ctx, trigger, program, true, signalData)
		require.NoError(t, err)
		require.NotNil(t, result)
		assert.False(t, result.ShouldFire)
		assert.True(t, result.PermissionDenied)
	})

	t.Run("permission check error", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()
		mockTokenClient := NewMockAccessChecker(ctrl)
		evaluator := NewTriggerEvaluator(mockTokenClient).WithStateStore(noState{})

		ctx := context.Background()
		trigger := createTestTrigger()
		signalData := createTestSignalData()
		program, err := celcondition.PrepareSignalCondition("value > previousValue", signalData.Def.ValueType)
		require.NoError(t, err)

		mockTokenClient.EXPECT().
			Check(ctx, trigger.OwnerDid, signalData.VehicleDID, signalData.Def.Permissions, gomock.Any()).
			Return(access.Denied, errors.New("permission service error"))

		result, err := evaluator.EvaluateSignalTrigger(ctx, trigger, program, true, signalData)
		require.Error(t, err)
		assert.Nil(t, result)
		richErr, ok := richerrors.AsRichError(err)
		require.True(t, ok)
		assert.Equal(t, http.StatusInternalServerError, richErr.Code)
		assert.Contains(t, richErr.ExternalMsg, "failed to check permissions for signal trigger")
	})

	t.Run("cooldown not met", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()
		mockState := NewMockStateStore(ctrl)
		mockTokenClient := NewMockAccessChecker(ctrl)
		evaluator := NewTriggerEvaluator(mockTokenClient).WithStateStore(mockState)

		ctx := context.Background()
		trigger := createTestTrigger()
		trigger.CooldownPeriod = int(time.Hour.Seconds())
		signalData := createTestSignalData()
		program, err := celcondition.PrepareSignalCondition("value > previousValue", signalData.Def.ValueType)
		require.NoError(t, err)

		// CEL runs first now: the prev-signal read (miss -> previousValue 0,
		// so 60 > 0 matches) precedes the permission check and the cooldown
		// read that ultimately fails.
		mockState.EXPECT().
			LastMetric(ctx, signalData.VehicleDID, trigger.MetricName).
			Return(triggerstate.MetricRecord{}, false, nil)
		mockTokenClient.EXPECT().
			Check(ctx, trigger.OwnerDid, signalData.VehicleDID, signalData.Def.Permissions, gomock.Any()).
			Return(access.Allowed, nil)
		// 30 minutes ago - cooldown of 1 hour not met
		mockState.EXPECT().
			LastFire(ctx, trigger.ID, signalData.VehicleDID).
			Return(triggerstate.Record{LastFiredAt: time.Now().Add(-30 * time.Minute)}, true, nil)

		result, err := evaluator.EvaluateSignalTrigger(ctx, trigger, program, true, signalData)
		require.NoError(t, err)
		require.NotNil(t, result)
		assert.False(t, result.ShouldFire)
		assert.True(t, result.CoolDownNotMet)
	})

	t.Run("condition not met", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()
		mockState := NewMockStateStore(ctrl)
		mockTokenClient := NewMockAccessChecker(ctrl)
		evaluator := NewTriggerEvaluator(mockTokenClient).WithStateStore(mockState)

		ctx := context.Background()
		trigger := createTestTrigger()
		signalData := createTestSignalData()
		program, err := celcondition.PrepareSignalCondition("value > previousValue", signalData.Def.ValueType)
		require.NoError(t, err)

		// CEL runs first and fails (60 > previousValue 60 is false), so the
		// permission and cooldown reads are never reached. Only the
		// prev-signal read happens.
		prev := snapShotFromSignal(t, vss.Signal{Data: vss.SignalData{ValueNumber: 60}})
		mockState.EXPECT().
			LastMetric(ctx, signalData.VehicleDID, trigger.MetricName).
			Return(triggerstate.MetricRecord{LastSnapshot: prev}, true, nil)

		result, err := evaluator.EvaluateSignalTrigger(ctx, trigger, program, true, signalData)
		require.NoError(t, err)
		require.NotNil(t, result)
		assert.False(t, result.ShouldFire)
		assert.True(t, result.ConditionNotMet)
	})

	t.Run("no previous state - first trigger", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()
		mockState := NewMockStateStore(ctrl)
		mockTokenClient := NewMockAccessChecker(ctrl)
		evaluator := NewTriggerEvaluator(mockTokenClient).WithStateStore(mockState)

		ctx := context.Background()
		trigger := createTestTrigger()
		signalData := createTestSignalData()
		program, err := celcondition.PrepareSignalCondition("value > previousValue", signalData.Def.ValueType)
		require.NoError(t, err)

		mockTokenClient.EXPECT().
			Check(ctx, trigger.OwnerDid, signalData.VehicleDID, signalData.Def.Permissions, gomock.Any()).
			Return(access.Allowed, nil)
		mockState.EXPECT().
			LastFire(ctx, trigger.ID, signalData.VehicleDID).
			Return(triggerstate.Record{}, false, nil)
		mockState.EXPECT().
			LastMetric(ctx, signalData.VehicleDID, trigger.MetricName).
			Return(triggerstate.MetricRecord{}, false, nil)

		result, err := evaluator.EvaluateSignalTrigger(ctx, trigger, program, true, signalData)
		require.NoError(t, err)
		require.NotNil(t, result)
		// value=60 > previousValue=0 (zero-valued) -> fires
		assert.True(t, result.ShouldFire)
	})
}

// TestTransitionConditions verifies isIgnitionOn (1 and 0) and obdIsPluggedIn (0) transition
// conditions fire correctly with and without an existing previous value.
func TestTransitionConditions(t *testing.T) {
	t.Parallel()

	vehicleDID := createTestAssetDID()
	perm := []string{"telemetry:read"}
	numberDef := signals.SignalDefinition{Name: "ignition", ValueType: signals.NumberType, Permissions: perm}

	type ignitionCase struct {
		name        string
		condition   string
		signalValue float64
		// previous: nil = no previous, &v = previous fire with that value
		previous   *float64
		shouldFire bool
	}
	pf := func(v float64) *float64 { return &v }
	cases := []ignitionCase{
		{
			name: "isIgnitionOn==1 with previous 0", condition: "valueNumber == 1 && valueNumber != previousValueNumber",
			signalValue: 1, previous: pf(0), shouldFire: true,
		},
		{
			name: "isIgnitionOn==1 with no previous", condition: "valueNumber == 1 && valueNumber != previousValueNumber",
			signalValue: 1, previous: nil, shouldFire: true, // 1 != 0
		},
		{
			name: "isIgnitionOn==0 with previous 1", condition: "valueNumber == 0 && valueNumber != previousValueNumber",
			signalValue: 0, previous: pf(1), shouldFire: true,
		},
		{
			name: "isIgnitionOn==0 with no previous", condition: "valueNumber == 0 && valueNumber != previousValueNumber",
			signalValue: 0, previous: nil, shouldFire: false, // 0 == 0
		},
	}

	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			ctrl := gomock.NewController(t)
			mockState := NewMockStateStore(ctrl)
			mockTokenClient := NewMockAccessChecker(ctrl)
			evaluator := NewTriggerEvaluator(mockTokenClient).WithStateStore(mockState)

			trigger := &models.Trigger{
				ID: "trigger-x", Service: "signals", MetricName: "vss.isIgnitionOn",
				Condition: c.condition, CooldownPeriod: 600,
				OwnerDid: "did:dimo:owner1234567890abcdef",
			}
			signalData := &SignalEvaluationData{
				Signal:     vss.Signal{Data: vss.SignalData{Timestamp: time.Now().UTC(), ValueNumber: c.signalValue}},
				VehicleDID: vehicleDID,
				Def:        numberDef,
				RawData:    json.RawMessage(`{}`),
			}
			signalData.Def.Name = "isIgnitionOn"
			program, err := celcondition.PrepareSignalCondition(trigger.Condition, signals.NumberType)
			require.NoError(t, err)

			ctx := context.Background()
			// The prev-signal read is the CEL input for these transition
			// conditions, so it always happens first.
			if c.previous != nil {
				prev := snapShotFromSignal(t, vss.Signal{Data: vss.SignalData{ValueNumber: *c.previous}})
				mockState.EXPECT().LastMetric(ctx, vehicleDID, "vss.isIgnitionOn").
					Return(triggerstate.MetricRecord{LastSnapshot: prev}, true, nil)
			} else {
				mockState.EXPECT().LastMetric(ctx, vehicleDID, "vss.isIgnitionOn").
					Return(triggerstate.MetricRecord{}, false, nil)
			}
			// Permission and cooldown reads are only reached once the CEL
			// condition matches; here that's exactly the shouldFire cases.
			if c.shouldFire {
				mockTokenClient.EXPECT().Check(ctx, gomock.Any(), vehicleDID, perm, gomock.Any()).Return(access.Allowed, nil)
				// Past cooldown
				mockState.EXPECT().LastFire(ctx, trigger.ID, vehicleDID).
					Return(triggerstate.Record{LastFiredAt: time.Now().Add(-2 * time.Hour)}, true, nil)
			}

			result, err := evaluator.EvaluateSignalTrigger(ctx, trigger, program, true, signalData)
			require.NoError(t, err)
			require.NotNil(t, result)
			assert.Equal(t, c.shouldFire, result.ShouldFire, c.name)
		})
	}
}

func TestTriggerEvaluator_EvaluateEventTrigger(t *testing.T) {
	t.Parallel()

	t.Run("successful evaluation - should fire", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()
		mockState := NewMockStateStore(ctrl)
		mockTokenClient := NewMockAccessChecker(ctrl)
		evaluator := NewTriggerEvaluator(mockTokenClient).WithStateStore(mockState)

		ctx := context.Background()
		trigger := createTestTrigger()
		eventData := createTestEventData()
		program, err := celcondition.PrepareEventCondition("durationNs > previousDurationNs")
		require.NoError(t, err)

		expectedPermissions := []string{
			"telemetry:read",
			"location:precise",
		}
		mockTokenClient.EXPECT().
			Check(ctx, trigger.OwnerDid, eventData.VehicleDID, expectedPermissions, gomock.Any()).
			Return(access.Allowed, nil)

		prev := snapShotFromEvent(t, vss.Event{Data: vss.EventData{DurationNs: 5, Name: "ignition"}})
		mockState.EXPECT().
			LastFire(ctx, trigger.ID, eventData.VehicleDID).
			Return(triggerstate.Record{
				LastFiredAt:  time.Now().Add(-time.Hour),
				LastSnapshot: prev,
			}, true, nil)

		result, err := evaluator.EvaluateEventTrigger(ctx, trigger, program, true, eventData)
		require.NoError(t, err)
		require.NotNil(t, result)
		assert.True(t, result.ShouldFire)
	})

	t.Run("permission denied", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()
		mockTokenClient := NewMockAccessChecker(ctrl)
		evaluator := NewTriggerEvaluator(mockTokenClient).WithStateStore(noState{})

		ctx := context.Background()
		trigger := createTestTrigger()
		eventData := createTestEventData()
		program, err := celcondition.PrepareEventCondition("durationNs > previousDurationNs")
		require.NoError(t, err)

		expectedPermissions := []string{
			"telemetry:read",
			"location:precise",
		}
		mockTokenClient.EXPECT().
			Check(ctx, trigger.OwnerDid, eventData.VehicleDID, expectedPermissions, gomock.Any()).
			Return(access.Denied, nil)

		result, err := evaluator.EvaluateEventTrigger(ctx, trigger, program, true, eventData)
		require.NoError(t, err)
		require.NotNil(t, result)
		assert.True(t, result.PermissionDenied)
	})

	t.Run("cooldown not met", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()
		mockState := NewMockStateStore(ctrl)
		mockTokenClient := NewMockAccessChecker(ctrl)
		evaluator := NewTriggerEvaluator(mockTokenClient).WithStateStore(mockState)

		ctx := context.Background()
		trigger := createTestTrigger()
		trigger.CooldownPeriod = 3600
		eventData := createTestEventData()
		program, err := celcondition.PrepareEventCondition("durationNs > previousDurationNs")
		require.NoError(t, err)

		expectedPermissions := []string{
			"telemetry:read",
			"location:precise",
		}
		mockTokenClient.EXPECT().
			Check(ctx, trigger.OwnerDid, eventData.VehicleDID, expectedPermissions, gomock.Any()).
			Return(access.Allowed, nil)
		mockState.EXPECT().
			LastFire(ctx, trigger.ID, eventData.VehicleDID).
			Return(triggerstate.Record{LastFiredAt: time.Now().Add(-30 * time.Minute)}, true, nil)

		result, err := evaluator.EvaluateEventTrigger(ctx, trigger, program, true, eventData)
		require.NoError(t, err)
		require.NotNil(t, result)
		assert.True(t, result.CoolDownNotMet)
	})

	t.Run("no previous log - first trigger", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()
		mockState := NewMockStateStore(ctrl)
		mockTokenClient := NewMockAccessChecker(ctrl)
		evaluator := NewTriggerEvaluator(mockTokenClient).WithStateStore(mockState)

		ctx := context.Background()
		trigger := createTestTrigger()
		eventData := createTestEventData()
		program, err := celcondition.PrepareEventCondition("durationNs > previousDurationNs")
		require.NoError(t, err)

		expectedPermissions := []string{
			"telemetry:read",
			"location:precise",
		}
		mockTokenClient.EXPECT().
			Check(ctx, trigger.OwnerDid, eventData.VehicleDID, expectedPermissions, gomock.Any()).
			Return(access.Allowed, nil)
		mockState.EXPECT().
			LastFire(ctx, trigger.ID, eventData.VehicleDID).
			Return(triggerstate.Record{}, false, nil)

		result, err := evaluator.EvaluateEventTrigger(ctx, trigger, program, true, eventData)
		require.NoError(t, err)
		require.NotNil(t, result)
		// durationNs=10 > previousDurationNs=0 -> fires
		assert.True(t, result.ShouldFire)
	})
}

// Helper functions for creating test data

func createTestTrigger() *models.Trigger {
	return &models.Trigger{
		ID:             "test-trigger-id",
		Service:        "signals",
		MetricName:     "vss.speed",
		Condition:      "valueNumber > 55",
		TargetURI:      "https://example.com/webhook",
		Status:         "enabled",
		CooldownPeriod: 300,
		OwnerDid:       "did:dimo:owner1234567890abcdef",
	}
}

func createTestAssetDID() string {
	return "did:dimo:veh12345"
}

func snapShotFromSignal(t *testing.T, signal vss.Signal) []byte {
	b, err := json.Marshal(signal)
	require.NoError(t, err)
	return b
}

func snapShotFromEvent(t *testing.T, event vss.Event) []byte {
	b, err := json.Marshal(event)
	require.NoError(t, err)
	return b
}

func createTestSignalData() *SignalEvaluationData {
	return &SignalEvaluationData{
		Signal: vss.Signal{
			Data: vss.SignalData{
				Timestamp:   time.Now().UTC(),
				ValueNumber: 60.0,
			},
		},
		VehicleDID: createTestAssetDID(),
		Def: signals.SignalDefinition{
			Name:        "speed",
			ValueType:   signals.NumberType,
			Permissions: []string{"telemetry:read"},
		},
		RawData: json.RawMessage(`{"timestamp": "2024-01-01T12:00:00Z", "valueNumber": 60.0}`),
	}
}

func createTestEventData() *EventEvaluationData {
	return &EventEvaluationData{
		Event: vss.Event{
			Data: vss.EventData{
				Timestamp:  time.Now().UTC(),
				DurationNs: 10,
				Name:       "HarshBraking",
			},
		},
		VehicleDID: createTestAssetDID(),
		RawData:    json.RawMessage(`{"eventType": "HarshBraking", "timestamp": "2024-01-01T12:00:00Z", "durationNs": 10}`),
	}
}

// The owner must be allowed the reading that fired, so the check is asked
// about the reading's own timestamp. A grant that does not cover that time
// stops the delivery without the vehicle being unsubscribed, which
// PermissionDenied would do.
func TestTriggerEvaluator_ChecksAccessAtTheDataTimestamp(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	taken := time.Date(2026, 6, 1, 8, 30, 0, 0, time.UTC)

	t.Run("signal", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		checker := NewMockAccessChecker(ctrl)
		evaluator := NewTriggerEvaluator(checker).WithStateStore(noState{})
		trigger := createTestTrigger()
		signalData := createTestSignalData()
		signalData.Signal.Data.Timestamp = taken
		program, err := celcondition.PrepareSignalCondition("value > 10", signalData.Def.ValueType)
		require.NoError(t, err)

		checker.EXPECT().
			Check(ctx, trigger.OwnerDid, signalData.VehicleDID, signalData.Def.Permissions, taken).
			Return(access.Outside, nil)

		result, err := evaluator.EvaluateSignalTrigger(ctx, trigger, program, false, signalData)
		require.NoError(t, err)
		assert.False(t, result.ShouldFire)
		assert.True(t, result.NotCovered)
		assert.False(t, result.PermissionDenied, "the subscription stays: the grant may cover later data")
	})

	t.Run("event", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		checker := NewMockAccessChecker(ctrl)
		evaluator := NewTriggerEvaluator(checker).WithStateStore(noState{})
		trigger := createTestTrigger()
		eventData := createTestEventData()
		eventData.Event.Data.Timestamp = taken
		program, err := celcondition.PrepareEventCondition("durationNs > 5")
		require.NoError(t, err)

		checker.EXPECT().
			Check(ctx, trigger.OwnerDid, eventData.VehicleDID, signals.DefaultPermissions, taken).
			Return(access.Outside, nil)

		result, err := evaluator.EvaluateEventTrigger(ctx, trigger, program, false, eventData)
		require.NoError(t, err)
		assert.False(t, result.ShouldFire)
		assert.True(t, result.NotCovered)
		assert.False(t, result.PermissionDenied)
	})
}
