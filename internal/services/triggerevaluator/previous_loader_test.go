package triggerevaluator

import (
	"context"
	"sync"
	"testing"

	"github.com/DIMO-Network/vt/internal/celcondition"
	"github.com/DIMO-Network/vt/internal/services/triggerstate"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"
)

// TestEvaluateSignalTrigger_MemoizesPreviousSignalPerMessage pins the
// scale-review #5 fix: within ONE inbound message's fanout, every transition
// trigger on the same (vehicle, metric) reads the SAME signal_history key, so
// the KV Get must happen at most once per message — not once per webhook. The
// mock's Times(1) is the assertion; a second Get fails the controller.
func TestEvaluateSignalTrigger_MemoizesPreviousSignalPerMessage(t *testing.T) {
	t.Parallel()
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()
	mockState := NewMockStateStore(ctrl)
	mockTokenClient := NewMockTokenExchangeClient(ctrl)
	evaluator := NewTriggerEvaluator(mockTokenClient).WithStateStore(mockState)

	trigger := createTestTrigger()
	trigger.Condition = "valueNumber == previousValueNumber" // transition: references previous
	signalData := createTestSignalData()                     // value 60; zero previous -> condition false
	signalData.PrevLoader = &PreviousSignalLoader{}          // one loader per inbound message

	compiled, err := celcondition.Prepare(trigger.Service, trigger.Condition, signalData.Def.ValueType)
	require.NoError(t, err)
	require.True(t, compiled.ReferencesPrevious)

	// Exactly ONE signal_history read across the whole fanout. The condition
	// evaluates false (60 != 0), so no permission/cooldown calls follow.
	mockState.EXPECT().
		LastMetric(gomock.Any(), signalData.VehicleDID, trigger.MetricName).
		Return(triggerstate.MetricRecord{}, false, nil).
		Times(1)

	// Simulate the fanout: N webhooks on the same (vehicle, metric) evaluate
	// the shared SignalEvaluationData concurrently, exactly as fanoutAndFire
	// does with its errgroup.
	const fanout = 8
	var wg sync.WaitGroup
	for range fanout {
		wg.Add(1)
		go func() {
			defer wg.Done()
			result, evalErr := evaluator.EvaluateSignalTrigger(context.Background(), trigger, compiled.Program, compiled.ReferencesPrevious, signalData)
			require.NoError(t, evalErr)
			require.False(t, result.ShouldFire)
		}()
	}
	wg.Wait()
}

// TestEvaluateSignalTrigger_LoaderNotConsultedWithoutReference: a non-transition
// condition must still do ZERO signal_history reads even when a loader is
// wired — the loader memoizes the read, it must not introduce one.
func TestEvaluateSignalTrigger_LoaderNotConsultedWithoutReference(t *testing.T) {
	t.Parallel()
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()
	mockState := NewMockStateStore(ctrl)
	mockTokenClient := NewMockTokenExchangeClient(ctrl)
	evaluator := NewTriggerEvaluator(mockTokenClient).WithStateStore(mockState)

	trigger := createTestTrigger()
	trigger.Condition = "valueNumber > 1000" // no previous*; value 60 -> no match
	signalData := createTestSignalData()
	signalData.PrevLoader = &PreviousSignalLoader{}

	compiled, err := celcondition.Prepare(trigger.Service, trigger.Condition, signalData.Def.ValueType)
	require.NoError(t, err)
	require.False(t, compiled.ReferencesPrevious)

	// No LastMetric expectation: any KV read fails the controller.
	result, err := evaluator.EvaluateSignalTrigger(context.Background(), trigger, compiled.Program, compiled.ReferencesPrevious, signalData)
	require.NoError(t, err)
	require.False(t, result.ShouldFire)
}
