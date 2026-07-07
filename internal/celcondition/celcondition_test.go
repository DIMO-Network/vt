package celcondition

import (
	"testing"

	"github.com/DIMO-Network/cloudevent"
	"github.com/DIMO-Network/model-garage/pkg/vss"
	"github.com/DIMO-Network/vt/internal/services/triggersrepo"
	"github.com/DIMO-Network/vt/internal/signals"
	"github.com/stretchr/testify/require"
)

func TestPrepareConditionLocation(t *testing.T) {
	tests := []struct {
		name        string
		condition   string
		valueType   string
		expectError bool
	}{}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := PrepareSignalCondition(tt.condition, tt.valueType)

			if tt.expectError {
				require.Error(t, err)
			} else {
				require.NoError(t, err)
			}
		})
	}
}

func TestPrepareCondition(t *testing.T) {
	tests := []struct {
		name        string
		condition   string
		valueType   string
		expectError bool
	}{
		{
			name:        "empty condition",
			condition:   "",
			expectError: true,
			valueType:   signals.NumberType,
		},
		{
			name:        "simple numeric condition",
			condition:   "valueNumber > 10.0",
			expectError: false,
			valueType:   signals.NumberType,
		},
		{
			name:        "simple string condition",
			condition:   "valueString == 'active'",
			expectError: false,
			valueType:   signals.StringType,
		},

		{
			name:        "invalid CEL syntax",
			condition:   "valueNumber > >",
			expectError: true,
			valueType:   signals.NumberType,
		},
		{
			name:        "undefined variable",
			condition:   "unknownVar == 5",
			expectError: true,
			valueType:   signals.NumberType,
		},
		{
			name:        "type mismatch",
			condition:   "valueNumber >= 'string'",
			expectError: true,
			valueType:   signals.NumberType,
		},
		{
			name:        "type mismatch equality",
			condition:   "valueNumber == 'string'",
			expectError: false,
			valueType:   signals.NumberType,
		},
		{
			name:        "integer comparison",
			condition:   "valueNumber >= 1",
			expectError: false,
			valueType:   signals.NumberType,
		}, {
			name:        "integer comparison",
			condition:   "valueNumber == 1",
			expectError: false,
			valueType:   signals.NumberType,
		},
		{
			name:        "numeric operations non zero",
			condition:   "valueNumber + 10.0",
			expectError: true,
			valueType:   signals.NumberType,
		},
		{
			name:        "numeric operations zero",
			condition:   "valueNumber",
			expectError: true,
			valueType:   signals.NumberType,
		},
		{
			name:        "generic value as number",
			condition:   "value > 10.0",
			expectError: false,
			valueType:   signals.NumberType,
		},
		{
			name:        "generic value as string",
			condition:   "value == 'active'",
			expectError: false,
			valueType:   signals.StringType,
		},
		{
			name:        "generic value as number used as string",
			condition:   "value < 'active'",
			expectError: true,
			valueType:   signals.NumberType,
		},
		{
			name:        "generic value as string used as number",
			condition:   "value > 10.0",
			expectError: true,
			valueType:   signals.StringType,
		},
		{
			name:        "High cost condition ok",
			condition:   "[0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19, 20, 21, 22, 23, 24, 25, 26, 27, 28, 29, 30, 31, 32, 33, 34, 35, 36, 37, 38, 39, 40, 41, 42, 43, 44, 45, 46, 47, 48, 49, 50, 51, 52, 53, 54, 55, 56, 57, 58, 59, 60, 61, 62, 63, 64, 65, 66, 67, 68, 69, 70, 71, 72, 73, 74, 75, 76, 77, 78, 79, 80, 81, 82, 83, 84, 85, 86, 87, 88, 89, 90].all(x, x != -1)",
			expectError: false,
			valueType:   signals.NumberType,
		},
		{
			name:        "High cost condition fail",
			condition:   "[0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19, 20, 21, 22, 23, 24, 25, 26, 27, 28, 29, 30, 31, 32, 33, 34, 35, 36, 37, 38, 39, 40, 41, 42, 43, 44, 45, 46, 47, 48, 49, 50, 51, 52, 53, 54, 55, 56, 57, 58, 59, 60, 61, 62, 63, 64, 65, 66, 67, 68, 69, 70, 71, 72, 73, 74, 75, 76, 77, 78, 79, 80, 81, 82, 83, 84, 85, 86, 87, 88, 89, 90].all(x - 99, x != -1)",
			expectError: true,
			valueType:   signals.NumberType,
		},
		{
			name:        "Location type longitude",
			condition:   "value.longitude > 10.0 && value.longitude != previousValue.longitude",
			expectError: false,
			valueType:   signals.LocationType,
		},
		{
			name:        "Location type latitude",
			condition:   "value.latitude > 10.0 && value.latitude != previousValue.latitude",
			expectError: false,
			valueType:   signals.LocationType,
		},
		{
			name:        "Location type hdop",
			condition:   "value.hdop > 10.0 && value.hdop != previousValue.hdop",
			expectError: false,
			valueType:   signals.LocationType,
		},
		{
			name:        "Location type distance",
			condition:   "geoDistance(value.latitude, value.longitude, 10.0, 10.0) > 10.0",
			expectError: false,
			valueType:   signals.LocationType,
		},
		{
			name:        "geoDistance with previous location",
			condition:   "geoDistance(value.latitude, value.longitude, previousValue.latitude, previousValue.longitude) > 5.0",
			expectError: false,
			valueType:   signals.LocationType,
		},
		{
			name:        "geoDistance combined with HDOP",
			condition:   "geoDistance(value.latitude, value.longitude, 37.7749, -122.4194) <= 10.0 && value.hdop < 5.0",
			expectError: false,
			valueType:   signals.LocationType,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := PrepareSignalCondition(tt.condition, tt.valueType)

			if tt.expectError {
				require.Error(t, err)
			} else {
				require.NoError(t, err)
			}
		})
	}
}

func TestEvaluateCondition(t *testing.T) {
	tests := []struct {
		name           string
		condition      string
		signal         *vss.Signal
		previousSignal *vss.Signal
		valueType      string
		expected       bool
		expectError    bool
	}{
		{
			name:      "numeric condition true",
			condition: "valueNumber > 20.0",
			signal: &vss.Signal{
				Data: vss.SignalData{
					ValueNumber: 25.0,
				},
			},
			valueType:   signals.NumberType,
			expected:    true,
			expectError: false,
		},
		{
			name:      "numeric condition false",
			condition: "valueNumber > 20.0",
			signal: &vss.Signal{
				Data: vss.SignalData{
					ValueNumber: 15.0,
				},
			},
			valueType:   signals.NumberType,
			expected:    false,
			expectError: false,
		},
		{
			name:      "string condition true",
			condition: "valueString == 'active'",
			signal: &vss.Signal{
				Data: vss.SignalData{
					ValueString: "active",
				},
			},
			valueType:   signals.StringType,
			expected:    true,
			expectError: false,
		},
		{
			name:      "string condition false",
			condition: "valueString == 'active'",
			signal: &vss.Signal{
				Data: vss.SignalData{
					ValueString: "inactive",
				},
			},
			valueType:   signals.StringType,
			expected:    false,
			expectError: false,
		},
		{
			name:      "equality check with zero",
			condition: "valueNumber == 0.0",
			signal: &vss.Signal{
				Data: vss.SignalData{
					ValueNumber: 0.0,
				},
			},
			valueType:   signals.NumberType,
			expected:    true,
			expectError: false,
		},
		{
			name:      "string contains check",
			condition: "valueString.contains('test')",
			signal: &vss.Signal{
				Data: vss.SignalData{
					ValueString: "this is a test string",
				},
			},
			valueType:   signals.StringType,
			expected:    true,
			expectError: false,
		},
		{
			name:      "numeric range check",
			condition: "valueNumber >= 10.0 && valueNumber <= 50.0",
			signal: &vss.Signal{
				Data: vss.SignalData{
					ValueNumber: 25.0,
				},
			},
			valueType:   signals.NumberType,
			expected:    true,
			expectError: false,
		},
		{
			name:      "empty string check",
			condition: "valueString == ''",
			signal: &vss.Signal{
				Data: vss.SignalData{
					ValueString: "",
				},
			},
			valueType:   signals.StringType,
			expected:    true,
			expectError: false,
		},
		{
			name:      "simple bool true",
			condition: "true",
			signal: &vss.Signal{
				Data: vss.SignalData{},
			},
			valueType: signals.NumberType,
			expected:  true,
		},
		{
			name:      "simple bool false",
			condition: "false",
			signal: &vss.Signal{
				Data: vss.SignalData{},
			},
			valueType: signals.NumberType,
			expected:  false,
		},
		{
			name:      "referenced previous signal true",
			condition: "previousValueNumber != valueNumber",
			signal: &vss.Signal{
				Data: vss.SignalData{
					ValueNumber: 15.0,
				},
			},
			previousSignal: &vss.Signal{
				Data: vss.SignalData{
					ValueNumber: 10.0,
				},
			},
			valueType: signals.NumberType,
			expected:  true,
		},
		{
			name:      "referenced previous signal false",
			condition: "previousValueNumber != valueNumber",
			signal: &vss.Signal{
				Data: vss.SignalData{
					ValueNumber: 15.0,
				},
			},
			previousSignal: &vss.Signal{
				Data: vss.SignalData{
					ValueNumber: 15.0,
				},
			},
			valueType: signals.NumberType,
			expected:  false,
		},
		{
			name:      "referenced but missing previous signal",
			condition: "previousValueNumber != valueNumber",
			signal: &vss.Signal{
				Data: vss.SignalData{
					ValueNumber: 15.0,
				},
			},
			previousSignal: nil,
			valueType:      signals.NumberType,
			expected:       true,
		},
		{
			name:      "generic value as number",
			condition: "value > 10.0",
			signal: &vss.Signal{
				Data: vss.SignalData{
					ValueNumber: 15.0,
				},
			},
			valueType:   signals.NumberType,
			expected:    true,
			expectError: false,
		},
		{
			name:      "generic value as string",
			condition: "value == 'active'",
			signal: &vss.Signal{
				Data: vss.SignalData{
					ValueString: "active",
				},
			},
			valueType:   signals.StringType,
			expected:    true,
			expectError: false,
		},
		{
			name:      "Location type longitude",
			condition: "value.longitude > 10.0 ",
			signal: &vss.Signal{
				Data: vss.SignalData{
					ValueLocation: vss.Location{
						Longitude: 15.0,
						Latitude:  0,
						HDOP:      0,
					},
				},
			},
			valueType:   signals.LocationType,
			expected:    true,
			expectError: false,
		},
		{
			name:      "Location type latitude",
			condition: "value.latitude > 10.0 ",
			signal: &vss.Signal{
				Data: vss.SignalData{
					ValueLocation: vss.Location{
						Longitude: 0,
						Latitude:  15.0,
						HDOP:      0,
					},
				},
			},
			valueType:   signals.LocationType,
			expected:    true,
			expectError: false,
		},
		{
			name:      "Location type hdop",
			condition: "value.hdop > 10.0 ",
			signal: &vss.Signal{
				Data: vss.SignalData{
					ValueLocation: vss.Location{
						Longitude: 0,
						Latitude:  0,
						HDOP:      15.0,
					},
				},
			},
			valueType:   signals.LocationType,
			expected:    true,
			expectError: false,
		},
		{
			name:      "Location type distance",
			condition: "geoDistance(value.latitude, value.longitude, previousValue.latitude, previousValue.longitude) > 10.0 && value.hdop != 0",
			signal: &vss.Signal{
				Data: vss.SignalData{
					ValueLocation: vss.Location{
						Longitude: 30.0,
						Latitude:  -40.0,
						HDOP:      10.0,
					},
				},
			},
			valueType:   signals.LocationType,
			expected:    true,
			expectError: false,
		},
		{
			name:      "geoDistance with movement detection",
			condition: "geoDistance(value.latitude, value.longitude, previousValue.latitude, previousValue.longitude) > 5.0",
			signal: &vss.Signal{
				Data: vss.SignalData{
					ValueLocation: vss.Location{
						Latitude:  40.7589,
						Longitude: -73.9851,
						HDOP:      3.0,
					},
				},
			},
			previousSignal: &vss.Signal{
				Data: vss.SignalData{
					ValueLocation: vss.Location{
						Latitude:  40.6892,
						Longitude: -74.0445,
						HDOP:      4.0,
					},
				},
			},
			valueType:   signals.LocationType,
			expected:    true,
			expectError: false,
		},
		{
			name:      "geoDistance geofencing check",
			condition: "geoDistance(value.latitude, value.longitude, 37.7749, -122.4194) <= 10.0 && value.hdop < 5.0",
			signal: &vss.Signal{
				Data: vss.SignalData{
					ValueLocation: vss.Location{
						Latitude:  37.7849,
						Longitude: -122.4094,
						HDOP:      2.0,
					},
				},
			},
			valueType:   signals.LocationType,
			expected:    true,
			expectError: false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			// First prepare the condition
			prg, err := PrepareSignalCondition(tt.condition, tt.valueType)
			require.NoError(t, err)
			require.NotNil(t, prg)

			// Then evaluate it
			result, err := EvaluateSignalCondition(prg, tt.signal, tt.previousSignal, tt.valueType)
			if tt.expectError {
				require.Error(t, err)
				return
			}
			require.NoError(t, err)
			require.Equal(t, tt.expected, result)
		})
	}
}

func TestEvaluateCondition_WithNilSignal(t *testing.T) {
	prg, err := PrepareSignalCondition("valueNumber > 10.0", signals.NumberType)
	if err != nil {
		t.Fatalf("failed to prepare condition: %v", err)
	}
	if prg == nil {
		t.Fatalf("expected non-nil program")
	}

	// This should handle nil signal gracefully
	_, err = EvaluateSignalCondition(prg, nil, nil, signals.NumberType)
	if err == nil {
		t.Error("expected error when evaluating with nil signal, got nil")
	}
}

func TestPrepareCondition_WithDecimalNumbers(t *testing.T) {
	tests := []struct {
		name      string
		condition string
		signal    *vss.Signal
		expected  bool
	}{
		{
			name:      "decimal comparison",
			condition: "valueNumber > 10.5",
			signal: &vss.Signal{
				Data: vss.SignalData{
					ValueNumber: 15.0,
				},
			},
			expected: true,
		},
		{
			name:      "precise decimal comparison",
			condition: "valueNumber == 25.75",
			signal: &vss.Signal{
				Data: vss.SignalData{
					ValueNumber: 25.75,
				},
			},
			expected: true,
		},
		{
			name:      "complex decimal condition",
			condition: "valueNumber >= 0.5 && valueNumber <= 99.9",
			signal: &vss.Signal{
				Data: vss.SignalData{
					ValueNumber: 50.25,
				},
			},
			expected: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			// Test the full flow
			prg, err := PrepareSignalCondition(tt.condition, signals.NumberType)
			if err != nil {
				t.Fatalf("failed to prepare condition %q: %v", tt.condition, err)
			}
			if prg == nil {
				t.Fatalf("expected non-nil program for condition %q", tt.condition)
			}

			result, err := EvaluateSignalCondition(prg, tt.signal, tt.signal, signals.NumberType)
			if err != nil {
				t.Errorf("unexpected error evaluating condition %q: %v", tt.condition, err)
			}
			if result != tt.expected {
				t.Errorf("expected %t for condition %q with signal %+v, got %t", tt.expected, tt.condition, tt.signal, result)
			}
		})
	}
}

func TestPrepareCondition_ServiceName(t *testing.T) {
	tests := []struct {
		name        string
		serviceName string
		condition   string
		expectError bool
	}{
		{
			name:        "signals service",
			serviceName: triggersrepo.ServiceSignal,
			condition:   "valueNumber > 10.0",
			expectError: false,
		},
		{
			name:        "events service",
			serviceName: triggersrepo.ServiceEvent,
			condition:   "name == 'behavior.harshBraking'",
			expectError: false,
		},
		{
			name:        "unknown service",
			serviceName: "unknown.service",
			condition:   "valueNumber > 10.0",
			expectError: true,
		},
		{
			name:        "empty service name",
			serviceName: "",
			condition:   "valueNumber > 10.0",
			expectError: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := PrepareCondition(tt.serviceName, tt.condition, signals.NumberType)
			if tt.expectError {
				require.Error(t, err)
			} else {
				require.NoError(t, err)
			}
		})
	}
}

func TestPrepareEventCondition(t *testing.T) {
	tests := []struct {
		name        string
		condition   string
		expectError bool
	}{
		{
			name:        "empty condition",
			condition:   "",
			expectError: true,
		},
		{
			name:        "simple name condition",
			condition:   "name == 'HarshBraking'",
			expectError: false,
		},
		{
			name:        "simple source condition",
			condition:   "source == '0x1234567890abcdef1234567890abcdef12345678'",
			expectError: false,
		},
		{
			name:        "duration condition",
			condition:   "durationNs > 1000",
			expectError: false,
		},
		{
			name:        "duration equals",
			condition:   "durationNs == 1000",
			expectError: false,
		},
		{
			name:        "metadata condition",
			condition:   "metadata.contains('emergency')",
			expectError: false,
		},
		{
			name:        "complex condition with multiple variables",
			condition:   "name == 'HarshBraking' && source == '0x1234567890abcdef1234567890abcdef12345678' && durationNs > 500",
			expectError: false,
		},
		{
			name:        "previous event comparison",
			condition:   "name != previousName",
			expectError: false,
		},
		{
			name:        "duration comparison with previous",
			condition:   "durationNs > previousDurationNs",
			expectError: false,
		},
		{
			name:        "invalid CEL syntax",
			condition:   "name == ==",
			expectError: true,
		},
		{
			name:        "undefined variable",
			condition:   "unknownVar == 'test'",
			expectError: true,
		},
		{
			name:        "type mismatch",
			condition:   "durationNs >= 'string'",
			expectError: true,
		},
		{
			name:        "non-boolean return type",
			condition:   "name",
			expectError: true,
		},
		{
			name:        "simple boolean true",
			condition:   "true",
			expectError: false,
		},
		{
			name:        "simple boolean false",
			condition:   "false",
			expectError: false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := PrepareEventCondition(tt.condition)
			if tt.expectError {
				require.Error(t, err)
			} else {
				require.NoError(t, err)
			}
		})
	}
}

func TestEvaluateEventCondition(t *testing.T) {
	tests := []struct {
		name          string
		condition     string
		event         *vss.Event
		previousEvent *vss.Event
		expected      bool
		expectError   bool
	}{
		{
			name:      "name condition true",
			condition: "name == 'HarshBraking'",
			event: &vss.Event{
				CloudEventHeader: cloudevent.CloudEventHeader{
					Source: "0x1234567890abcdef1234567890abcdef12345678",
				},
				Data: vss.EventData{
					Name:       "HarshBraking",
					DurationNs: 1000,
					Metadata:   "{}",
				},
			},
			previousEvent: &vss.Event{
				CloudEventHeader: cloudevent.CloudEventHeader{
					Source: "0x1234567890abcdef1234567890abcdef12345678",
				},
				Data: vss.EventData{
					Name:       "HarshCornering",
					DurationNs: 500,
					Metadata:   "{}",
				},
			},
			expected:    true,
			expectError: false,
		},
		{
			name:      "name condition false",
			condition: "name == 'HarshBraking'",
			event: &vss.Event{
				CloudEventHeader: cloudevent.CloudEventHeader{
					Source: "0x1234567890abcdef1234567890abcdef12345678",
				},
				Data: vss.EventData{
					Name:       "HarshCornering",
					DurationNs: 1000,
					Metadata:   "{}",
				},
			},
			previousEvent: &vss.Event{
				CloudEventHeader: cloudevent.CloudEventHeader{
					Source: "0x1234567890abcdef1234567890abcdef12345678",
				},
				Data: vss.EventData{
					Name:       "HarshBraking",
					DurationNs: 500,
					Metadata:   "{}",
				},
			},
			expected:    false,
			expectError: false,
		},
		{
			name:      "source condition true",
			condition: "source == '0x1234567890abcdef1234567890abcdef12345678'",
			event: &vss.Event{
				CloudEventHeader: cloudevent.CloudEventHeader{
					Source: "0x1234567890abcdef1234567890abcdef12345678",
				},
				Data: vss.EventData{
					Name:       "HarshBraking",
					DurationNs: 1000,
					Metadata:   "{}",
				},
			},
			previousEvent: &vss.Event{
				CloudEventHeader: cloudevent.CloudEventHeader{
					Source: "0xabcdefabcdefabcdefabcdefabcdefabcdefabcd",
				},
				Data: vss.EventData{
					Name:       "HarshBraking",
					DurationNs: 500,
					Metadata:   "{}",
				},
			},
			expected:    true,
			expectError: false,
		},
		{
			name:      "duration condition true",
			condition: "durationNs > 500",
			event: &vss.Event{
				CloudEventHeader: cloudevent.CloudEventHeader{
					Source: "0x1234567890abcdef1234567890abcdef12345678",
				},
				Data: vss.EventData{
					Name:       "DoorOpened",
					DurationNs: 1000,
					Metadata:   "{}",
				},
			},
			previousEvent: &vss.Event{
				CloudEventHeader: cloudevent.CloudEventHeader{
					Source: "0x1234567890abcdef1234567890abcdef12345678",
				},
				Data: vss.EventData{
					Name:       "DoorOpened",
					DurationNs: 300,
					Metadata:   "{}",
				},
			},
			expected:    true,
			expectError: false,
		},
		{
			name:      "duration condition false",
			condition: "durationNs > 500",
			event: &vss.Event{
				CloudEventHeader: cloudevent.CloudEventHeader{
					Source: "0x1234567890abcdef1234567890abcdef12345678",
				},
				Data: vss.EventData{
					Name:       "DoorOpened",
					DurationNs: 300,
					Metadata:   "{}",
				},
			},
			previousEvent: &vss.Event{
				CloudEventHeader: cloudevent.CloudEventHeader{
					Source: "0x1234567890abcdef1234567890abcdef12345678",
				},
				Data: vss.EventData{
					Name:       "DoorOpened",
					DurationNs: 1000,
					Metadata:   "{}",
				},
			},
			expected:    false,
			expectError: false,
		},
		{
			name:      "metadata condition true",
			condition: "metadata.contains('emergency')",
			event: &vss.Event{
				CloudEventHeader: cloudevent.CloudEventHeader{
					Source: "0x1234567890abcdef1234567890abcdef12345678",
				},
				Data: vss.EventData{
					Name:       "AlarmTriggered",
					DurationNs: 1000,
					Metadata:   "{\"type\": \"emergency\", \"level\": \"high\"}",
				},
			},
			previousEvent: &vss.Event{
				CloudEventHeader: cloudevent.CloudEventHeader{
					Source: "0x1234567890abcdef1234567890abcdef12345678",
				},
				Data: vss.EventData{
					Name:       "DoorOpened",
					DurationNs: 500,
					Metadata:   "{}",
				},
			},
			expected:    true,
			expectError: false,
		},
		{
			name:      "metadata condition false",
			condition: "metadata.contains('emergency')",
			event: &vss.Event{
				CloudEventHeader: cloudevent.CloudEventHeader{
					Source: "0x1234567890abcdef1234567890abcdef12345678",
				},
				Data: vss.EventData{
					Name:       "DoorOpened",
					DurationNs: 1000,
					Metadata:   "{\"type\": \"normal\"}",
				},
			},
			previousEvent: &vss.Event{
				CloudEventHeader: cloudevent.CloudEventHeader{
					Source: "0x1234567890abcdef1234567890abcdef12345678",
				},
				Data: vss.EventData{
					Name:       "DoorClosed",
					DurationNs: 500,
					Metadata:   "{}",
				},
			},
			expected:    false,
			expectError: false,
		},
		{
			name:      "complex condition true",
			condition: "name == 'DoorOpened' && source == '0x1234567890abcdef1234567890abcdef12345678' && durationNs > 500",
			event: &vss.Event{
				CloudEventHeader: cloudevent.CloudEventHeader{
					Source: "0x1234567890abcdef1234567890abcdef12345678",
				},
				Data: vss.EventData{
					Name:       "DoorOpened",
					DurationNs: 1000,
					Metadata:   "{}",
				},
			},
			previousEvent: &vss.Event{
				CloudEventHeader: cloudevent.CloudEventHeader{
					Source: "0xabcdefabcdefabcdefabcdefabcdefabcdefabcd",
				},
				Data: vss.EventData{
					Name:       "DoorClosed",
					DurationNs: 300,
					Metadata:   "{}",
				},
			},
			expected:    true,
			expectError: false,
		},
		{
			name:      "complex condition false - name fails",
			condition: "name == 'DoorOpened' && source == '0x1234567890abcdef1234567890abcdef12345678' && durationNs > 500",
			event: &vss.Event{
				CloudEventHeader: cloudevent.CloudEventHeader{
					Source: "0x1234567890abcdef1234567890abcdef12345678",
				},
				Data: vss.EventData{
					Name:       "DoorClosed",
					DurationNs: 1000,
					Metadata:   "{}",
				},
			},
			previousEvent: &vss.Event{
				CloudEventHeader: cloudevent.CloudEventHeader{
					Source: "0x1234567890abcdef1234567890abcdef12345678",
				},
				Data: vss.EventData{
					Name:       "DoorOpened",
					DurationNs: 500,
					Metadata:   "{}",
				},
			},
			expected:    false,
			expectError: false,
		},
		{
			name:      "previous event comparison true",
			condition: "name != previousName",
			event: &vss.Event{
				CloudEventHeader: cloudevent.CloudEventHeader{
					Source: "0x1234567890abcdef1234567890abcdef12345678",
				},
				Data: vss.EventData{
					Name:       "DoorOpened",
					DurationNs: 1000,
					Metadata:   "{}",
				},
			},
			previousEvent: &vss.Event{
				CloudEventHeader: cloudevent.CloudEventHeader{
					Source: "0x1234567890abcdef1234567890abcdef12345678",
				},
				Data: vss.EventData{
					Name:       "DoorClosed",
					DurationNs: 500,
					Metadata:   "{}",
				},
			},
			expected:    true,
			expectError: false,
		},
		{
			name:      "previous event comparison false",
			condition: "name != previousName",
			event: &vss.Event{
				CloudEventHeader: cloudevent.CloudEventHeader{
					Source: "0x1234567890abcdef1234567890abcdef12345678",
				},
				Data: vss.EventData{
					Name:       "DoorOpened",
					DurationNs: 1000,
					Metadata:   "{}",
				},
			},
			previousEvent: &vss.Event{
				CloudEventHeader: cloudevent.CloudEventHeader{
					Source: "0x1234567890abcdef1234567890abcdef12345678",
				},
				Data: vss.EventData{
					Name:       "DoorOpened",
					DurationNs: 500,
					Metadata:   "{}",
				},
			},
			expected:    false,
			expectError: false,
		},
		{
			name:      "duration comparison with previous true",
			condition: "durationNs > previousDurationNs",
			event: &vss.Event{
				CloudEventHeader: cloudevent.CloudEventHeader{
					Source: "0x1234567890abcdef1234567890abcdef12345678",
				},
				Data: vss.EventData{
					Name:       "DoorOpened",
					DurationNs: 1000,
					Metadata:   "{}",
				},
			},
			previousEvent: &vss.Event{
				CloudEventHeader: cloudevent.CloudEventHeader{
					Source: "0x1234567890abcdef1234567890abcdef12345678",
				},
				Data: vss.EventData{
					Name:       "DoorOpened",
					DurationNs: 500,
					Metadata:   "{}",
				},
			},
			expected:    true,
			expectError: false,
		},
		{
			name:      "duration comparison with previous false",
			condition: "durationNs > previousDurationNs",
			event: &vss.Event{
				CloudEventHeader: cloudevent.CloudEventHeader{
					Source: "0x1234567890abcdef1234567890abcdef12345678",
				},
				Data: vss.EventData{
					Name:       "DoorOpened",
					DurationNs: 300,
					Metadata:   "{}",
				},
			},
			previousEvent: &vss.Event{
				CloudEventHeader: cloudevent.CloudEventHeader{
					Source: "0x1234567890abcdef1234567890abcdef12345678",
				},
				Data: vss.EventData{
					Name:       "DoorOpened",
					DurationNs: 1000,
					Metadata:   "{}",
				},
			},
			expected:    false,
			expectError: false,
		},
		{
			name:      "simple bool true",
			condition: "true",
			event: &vss.Event{
				CloudEventHeader: cloudevent.CloudEventHeader{
					Source: "0x1234567890abcdef1234567890abcdef12345678",
				},
				Data: vss.EventData{
					Name:       "DoorOpened",
					DurationNs: 1000,
					Metadata:   "{}",
				},
			},
			previousEvent: &vss.Event{
				CloudEventHeader: cloudevent.CloudEventHeader{
					Source: "0x1234567890abcdef1234567890abcdef12345678",
				},
				Data: vss.EventData{
					Name:       "DoorClosed",
					DurationNs: 500,
					Metadata:   "{}",
				},
			},
			expected:    true,
			expectError: false,
		},
		{
			name:      "simple bool false",
			condition: "false",
			event: &vss.Event{
				CloudEventHeader: cloudevent.CloudEventHeader{
					Source: "0x1234567890abcdef1234567890abcdef12345678",
				},
				Data: vss.EventData{
					Name:       "DoorOpened",
					DurationNs: 1000,
					Metadata:   "{}",
				},
			},
			previousEvent: &vss.Event{
				CloudEventHeader: cloudevent.CloudEventHeader{
					Source: "0x1234567890abcdef1234567890abcdef12345678",
				},
				Data: vss.EventData{
					Name:       "DoorClosed",
					DurationNs: 500,
					Metadata:   "{}",
				},
			},
			expected:    false,
			expectError: false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			// First prepare the condition
			prg, err := PrepareEventCondition(tt.condition)
			require.NoError(t, err)
			require.NotNil(t, prg)

			// Then evaluate it
			result, err := EvaluateEventCondition(prg, tt.event, tt.previousEvent)
			if tt.expectError {
				require.Error(t, err)
				return
			}
			require.NoError(t, err)
			require.Equal(t, tt.expected, result)
		})
	}
}

func TestEvaluateEventCondition_WithNilEvent(t *testing.T) {
	prg, err := PrepareEventCondition("name == 'DoorOpened'")
	require.NoError(t, err)
	require.NotNil(t, prg)

	// Test with nil current event
	previousEvent := &vss.Event{
		CloudEventHeader: cloudevent.CloudEventHeader{
			Source: "0x1234567890abcdef1234567890abcdef12345678",
		},
		Data: vss.EventData{
			Name:       "DoorClosed",
			DurationNs: 500,
			Metadata:   "{}",
		},
	}

	// This should not panic but may fail depending on implementation
	_, err = EvaluateEventCondition(prg, nil, previousEvent)
	// We expect this to either work with empty/zero values or return an error
	// The function should handle nil gracefully
	require.Error(t, err)

	// Test with nil previous event
	currentEvent := &vss.Event{
		CloudEventHeader: cloudevent.CloudEventHeader{
			Source: "0x1234567890abcdef1234567890abcdef12345678",
		},
		Data: vss.EventData{
			Name:       "DoorOpened",
			DurationNs: 1000,
			Metadata:   "{}",
		},
	}

	_, err = EvaluateEventCondition(prg, currentEvent, nil)
	require.NoError(t, err)
	// Test with both nil
	_, err = EvaluateEventCondition(prg, nil, nil)
	require.Error(t, err)
}
