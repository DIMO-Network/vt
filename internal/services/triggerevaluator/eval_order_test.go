package triggerevaluator

import (
	"context"
	"testing"

	"github.com/DIMO-Network/vt/internal/access"
	"github.com/DIMO-Network/vt/internal/celcondition"
	"github.com/DIMO-Network/vt/internal/services/triggersrepo"
	"github.com/DIMO-Network/vt/internal/services/triggerstate"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"
)

// TestTriggerEvaluator_EvalOrderSkipsWork locks in the finding #3(a) behavior:
// CEL runs first, and a non-transition condition never reads signal_history.
// Unexpected StateStore / token-exchange calls fail the gomock controller, so
// "no expectation set" is the assertion that the read/gRPC was skipped.
func TestTriggerEvaluator_EvalOrderSkipsWork(t *testing.T) {
	t.Parallel()

	t.Run("signal non-transition match skips signal_history read", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()
		mockState := NewMockStateStore(ctrl)
		mockTokenClient := NewMockAccessChecker(ctrl)
		evaluator := NewTriggerEvaluator(mockTokenClient).WithStateStore(mockState)

		ctx := context.Background()
		trigger := createTestTrigger()
		trigger.Condition = "valueNumber > 55"
		signalData := createTestSignalData() // value 60 -> matches

		compiled, err := celcondition.Prepare(trigger.Service, trigger.Condition, signalData.Def.ValueType)
		require.NoError(t, err)
		require.False(t, compiled.ReferencesPrevious)

		// Condition matches, so permission + cooldown are reached, but the
		// signal_history (LastMetric) read must NOT happen - no expectation is
		// set for it, so any call fails the test.
		mockTokenClient.EXPECT().
			Check(ctx, trigger.OwnerDid, signalData.VehicleDID, signalData.Def.Permissions, gomock.Any()).
			Return(access.Allowed, nil)
		mockState.EXPECT().
			LastFire(ctx, trigger.ID, signalData.VehicleDID).
			Return(triggerstate.Record{}, false, nil)

		result, err := evaluator.EvaluateSignalTrigger(ctx, trigger, compiled.Program, compiled.ReferencesPrevious, signalData)
		require.NoError(t, err)
		require.NotNil(t, result)
		assert.True(t, result.ShouldFire)
	})

	t.Run("signal condition not met skips permission and cooldown", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()
		mockState := NewMockStateStore(ctrl)
		mockTokenClient := NewMockAccessChecker(ctrl)
		evaluator := NewTriggerEvaluator(mockTokenClient).WithStateStore(mockState)

		ctx := context.Background()
		trigger := createTestTrigger()
		trigger.Condition = "valueNumber > 1000"
		signalData := createTestSignalData() // value 60 -> does not match

		compiled, err := celcondition.Prepare(trigger.Service, trigger.Condition, signalData.Def.ValueType)
		require.NoError(t, err)
		require.False(t, compiled.ReferencesPrevious)

		// No expectations at all: CEL fails first, so neither the permission
		// gRPC nor any KV read fires.
		result, err := evaluator.EvaluateSignalTrigger(ctx, trigger, compiled.Program, compiled.ReferencesPrevious, signalData)
		require.NoError(t, err)
		require.NotNil(t, result)
		assert.False(t, result.ShouldFire)
		assert.True(t, result.ConditionNotMet)
	})

	t.Run("event non-transition not met does zero reads", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()
		mockState := NewMockStateStore(ctrl)
		mockTokenClient := NewMockAccessChecker(ctrl)
		evaluator := NewTriggerEvaluator(mockTokenClient).WithStateStore(mockState)

		ctx := context.Background()
		trigger := createTestTrigger()
		trigger.Service = triggersrepo.ServiceEvent
		trigger.Condition = `name == "SomethingElse"`
		eventData := createTestEventData() // name HarshBraking -> does not match

		compiled, err := celcondition.Prepare(trigger.Service, trigger.Condition, "")
		require.NoError(t, err)
		require.False(t, compiled.ReferencesPrevious)

		// CEL fails first: no trigger_state read, no permission check.
		result, err := evaluator.EvaluateEventTrigger(ctx, trigger, compiled.Program, compiled.ReferencesPrevious, eventData)
		require.NoError(t, err)
		require.NotNil(t, result)
		assert.True(t, result.ConditionNotMet)
	})

	t.Run("event non-transition match reads trigger_state once for cooldown", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()
		mockState := NewMockStateStore(ctrl)
		mockTokenClient := NewMockAccessChecker(ctrl)
		evaluator := NewTriggerEvaluator(mockTokenClient).WithStateStore(mockState)

		ctx := context.Background()
		trigger := createTestTrigger()
		trigger.Service = triggersrepo.ServiceEvent
		trigger.Condition = `name == "HarshBraking"`
		eventData := createTestEventData()

		compiled, err := celcondition.Prepare(trigger.Service, trigger.Condition, "")
		require.NoError(t, err)
		require.False(t, compiled.ReferencesPrevious)

		expectedPermissions := []string{
			"telemetry:read",
			"location:precise",
		}
		mockTokenClient.EXPECT().
			Check(ctx, trigger.OwnerDid, eventData.VehicleDID, expectedPermissions, gomock.Any()).
			Return(access.Allowed, nil)
		// Exactly one trigger_state read, for the cooldown, after the match.
		mockState.EXPECT().
			LastFire(ctx, trigger.ID, eventData.VehicleDID).
			Return(triggerstate.Record{}, false, nil).
			Times(1)

		result, err := evaluator.EvaluateEventTrigger(ctx, trigger, compiled.Program, compiled.ReferencesPrevious, eventData)
		require.NoError(t, err)
		require.NotNil(t, result)
		assert.True(t, result.ShouldFire)
	})
}
