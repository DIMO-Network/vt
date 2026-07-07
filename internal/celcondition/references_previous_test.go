package celcondition

import (
	"testing"

	"github.com/DIMO-Network/vt/internal/services/triggersrepo"
	"github.com/DIMO-Network/vt/internal/signals"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestPrepare_ReferencesPrevious verifies the static transition-condition
// detection that lets the evaluator skip the signal_history / last-fire KV
// read when the compiled program never reads a previous* variable.
func TestPrepare_ReferencesPrevious(t *testing.T) {
	t.Parallel()

	signalCases := []struct {
		name      string
		condition string
		valueType string
		want      bool
	}{
		{"plain number threshold", "valueNumber > 120", signals.NumberType, false},
		{"value alias threshold", "value > 120", signals.NumberType, false},
		{"string equality", `valueString == "on"`, signals.StringType, false},
		{"source only", `source == "0xabc"`, signals.NumberType, false},
		{"transition previousValue", "value != previousValue", signals.NumberType, true},
		{"transition previousValueNumber", "valueNumber > previousValueNumber", signals.NumberType, true},
		{"transition previousValueString", `valueString != previousValueString`, signals.StringType, true},
		{"transition previousSource", `source != previousSource`, signals.NumberType, true},
		{"location geoDistance no prev", "geoDistance(value.latitude, value.longitude, 0.0, 0.0) > 1.0", signals.LocationType, false},
		{"location transition", "geoDistance(value.latitude, value.longitude, previousValue.latitude, previousValue.longitude) > 1.0", signals.LocationType, true},
	}
	for _, tc := range signalCases {
		t.Run("signal/"+tc.name, func(t *testing.T) {
			c, err := Prepare(triggersrepo.ServiceSignal, tc.condition, tc.valueType)
			require.NoError(t, err)
			require.NotNil(t, c.Program)
			assert.Equal(t, tc.want, c.ReferencesPrevious, "condition %q", tc.condition)
		})
	}

	eventCases := []struct {
		name      string
		condition string
		want      bool
	}{
		{"name equality", `name == "ignition.on"`, false},
		{"duration threshold", "durationNs > 1000", false},
		{"transition previousName", `name != previousName`, true},
		{"transition previousDurationNs", "durationNs > previousDurationNs", true},
		{"transition previousSource", `source != previousSource`, true},
	}
	for _, tc := range eventCases {
		t.Run("event/"+tc.name, func(t *testing.T) {
			c, err := Prepare(triggersrepo.ServiceEvent, tc.condition, "")
			require.NoError(t, err)
			require.NotNil(t, c.Program)
			assert.Equal(t, tc.want, c.ReferencesPrevious, "condition %q", tc.condition)
		})
	}
}
