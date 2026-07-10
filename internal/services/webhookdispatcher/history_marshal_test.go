package webhookdispatcher

import (
	"context"
	"encoding/json"
	"sync"
	"testing"
	"time"

	"github.com/DIMO-Network/vt/internal/db/models"
	"github.com/rs/zerolog"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// recordingState captures the metricName RecordFire is called with.
type recordingState struct {
	mu      sync.Mutex
	metrics []string
}

func (s *recordingState) RecordFire(_ context.Context, _, metricName string, _ string, _ time.Time, _ json.RawMessage) error {
	s.mu.Lock()
	s.metrics = append(s.metrics, metricName)
	s.mu.Unlock()
	return nil
}

// recordingAudit captures the marshaled audit record bytes.
type recordingAudit struct {
	mu      sync.Mutex
	records [][]byte
}

func (a *recordingAudit) PublishTriggerFired(_ context.Context, _ string, record []byte) error {
	a.mu.Lock()
	a.records = append(a.records, record)
	a.mu.Unlock()
	return nil
}

// TestDispatcher_HistorySkippedWhenUnreferenced pins the scale-review #17a
// dispatcher half: when the listener flags that NO subscriber on the metric
// references a previous value, the R=3 signal_history KV Put is skipped by
// passing RecordFire an empty metricName (its documented skip contract). The
// trigger_state write (cooldown) still happens either way.
func TestDispatcher_HistorySkippedWhenUnreferenced(t *testing.T) {
	t.Parallel()
	state := &recordingState{}
	sender := &fakeSender{}
	d := New(Config{Workers: 0, QueueSize: 1, MaxFailureCount: 5}, sender, state, nil, nil, zerolog.Nop())

	job := sampleJob()
	job.Trigger.MetricName = "vss.speed"
	job.HistoryReferenced = false
	require.NoError(t, d.Enqueue(t.Context(), job))

	job.HistoryReferenced = true
	require.NoError(t, d.Enqueue(t.Context(), job))

	state.mu.Lock()
	defer state.mu.Unlock()
	require.Equal(t, []string{"", "vss.speed"}, state.metrics,
		"unreferenced metric must skip the history Put (empty metricName); referenced must write it")
}

// TestDispatcher_MarshalOncePayloadSharedWithAudit pins scale-review #17b:
// the payload used to be JSON-marshaled twice per fire (HTTP body in the
// sender, audit record in the dispatcher). The dispatcher now marshals once
// and the SAME bytes back both - asserted by backing-array identity, which
// no re-marshal could reproduce.
func TestDispatcher_MarshalOncePayloadSharedWithAudit(t *testing.T) {
	t.Parallel()
	sender := &captureBodySender{}
	audit := &recordingAudit{}
	d := New(Config{Workers: 0, QueueSize: 1, MaxFailureCount: 5}, sender, nil, audit, nil, zerolog.Nop())

	job := sampleJob()
	require.NoError(t, d.Enqueue(t.Context(), job))

	sender.mu.Lock()
	audit.mu.Lock()
	defer sender.mu.Unlock()
	defer audit.mu.Unlock()
	require.Len(t, sender.bodies, 1)
	require.Len(t, audit.records, 1)
	require.NotEmpty(t, sender.bodies[0])
	assert.Equal(t, sender.bodies[0], audit.records[0], "audit must record exactly the delivered body")
	assert.Same(t, &sender.bodies[0][0], &audit.records[0][0],
		"HTTP body and audit record must share ONE marshal (same backing array)")

	// Sanity: the shared bytes are the marshaled payload.
	want, err := json.Marshal(job.Payload)
	require.NoError(t, err)
	assert.JSONEq(t, string(want), string(sender.bodies[0]))
}

// captureBodySender records the pre-marshaled body handed to it.
type captureBodySender struct {
	mu     sync.Mutex
	bodies [][]byte
}

func (s *captureBodySender) SendWebhookBody(_ context.Context, _ *models.Trigger, body []byte) error {
	s.mu.Lock()
	s.bodies = append(s.bodies, body)
	s.mu.Unlock()
	return nil
}

// snapshotRecordingState also captures the snapshot bytes RecordFire receives.
type snapshotRecordingState struct {
	mu        sync.Mutex
	snapshots []json.RawMessage
}

func (s *snapshotRecordingState) RecordFire(_ context.Context, _, _ string, _ cloudevent.ERC721DID, _ time.Time, snapshot json.RawMessage) error {
	s.mu.Lock()
	s.snapshots = append(s.snapshots, snapshot)
	s.mu.Unlock()
	return nil
}

// TestDispatcher_SignalTriggersSkipTriggerStateSnapshot pins scale-review R3
// #17b: the trigger_state snapshot is only ever READ by the events path
// (lookupPreviousEvent); the signal path's cooldown reads LastFiredAt and its
// previous VALUE comes from signal_history. Storing the full signal JSON in
// trigger_state for signal-service triggers was therefore a dead write —
// (trigger x vehicle) keys x 63d TTL x R=3 of payload nothing reads. Signal
// fires now record a timestamp-only trigger_state entry; event fires keep
// their snapshot (it IS the previous-event baseline).
func TestDispatcher_SignalTriggersSkipTriggerStateSnapshot(t *testing.T) {
	t.Parallel()
	state := &snapshotRecordingState{}
	sender := &fakeSender{}
	d := New(Config{Workers: 0, QueueSize: 1, MaxFailureCount: 5}, sender, state, nil, nil, zerolog.Nop())

	job := sampleJob()
	job.Trigger.Service = "signals"
	job.Snapshot = json.RawMessage(`{"name":"speed","value":88}`)
	require.NoError(t, d.Enqueue(t.Context(), job))

	job.Trigger.Service = "events"
	job.Snapshot = json.RawMessage(`{"name":"harshBraking"}`)
	require.NoError(t, d.Enqueue(t.Context(), job))

	state.mu.Lock()
	defer state.mu.Unlock()
	require.Len(t, state.snapshots, 2)
	assert.Empty(t, state.snapshots[0], "signal-service fires must not store the dead trigger_state snapshot")
	assert.JSONEq(t, `{"name":"harshBraking"}`, string(state.snapshots[1]),
		"event-service fires must keep the snapshot (the previous-event baseline)")
}
