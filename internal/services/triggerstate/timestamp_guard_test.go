package triggerstate

import (
	"context"
	"encoding/json"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/nats-io/nats.go/jetstream"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// fakeKVEntry satisfies jetstream.KeyValueEntry for the fake bucket below.
type fakeKVEntry struct {
	key   string
	value []byte
	rev   uint64
}

func (e *fakeKVEntry) Bucket() string                  { return "fake" }
func (e *fakeKVEntry) Key() string                     { return e.key }
func (e *fakeKVEntry) Value() []byte                   { return e.value }
func (e *fakeKVEntry) Revision() uint64                { return e.rev }
func (e *fakeKVEntry) Created() time.Time              { return time.Time{} }
func (e *fakeKVEntry) Delta() uint64                   { return 0 }
func (e *fakeKVEntry) Operation() jetstream.KeyValueOp { return jetstream.KeyValuePut }

// fakeKV is an in-memory jetstream.KeyValue implementing exactly the CAS
// semantics writeWithCAS depends on: Create fails with ErrKeyExists, Update
// fails with JSErrCodeStreamWrongLastSequence on a revision mismatch, Put is
// unconditional. failUpdates injects artificial CAS conflicts to exercise the
// retry path. Unimplemented interface methods panic via the embedded nil.
type fakeKV struct {
	jetstream.KeyValue
	mu          sync.Mutex
	data        map[string]*fakeKVEntry
	puts        int
	updates     int
	failUpdates int // reject this many Updates with a conflict first
}

func newFakeKV() *fakeKV {
	return &fakeKV{data: map[string]*fakeKVEntry{}}
}

func wrongSequence() error {
	return &jetstream.APIError{ErrorCode: jetstream.JSErrCodeStreamWrongLastSequence, Description: "wrong last sequence"}
}

func (kv *fakeKV) Get(_ context.Context, key string) (jetstream.KeyValueEntry, error) {
	kv.mu.Lock()
	defer kv.mu.Unlock()
	e, ok := kv.data[key]
	if !ok {
		return nil, jetstream.ErrKeyNotFound
	}
	// Copy so later writes don't mutate what the caller holds.
	return &fakeKVEntry{key: e.key, value: append([]byte(nil), e.value...), rev: e.rev}, nil
}

func (kv *fakeKV) Create(_ context.Context, key string, value []byte, _ ...jetstream.KVCreateOpt) (uint64, error) {
	kv.mu.Lock()
	defer kv.mu.Unlock()
	if _, ok := kv.data[key]; ok {
		return 0, jetstream.ErrKeyExists
	}
	kv.data[key] = &fakeKVEntry{key: key, value: append([]byte(nil), value...), rev: 1}
	return 1, nil
}

func (kv *fakeKV) Update(_ context.Context, key string, value []byte, revision uint64) (uint64, error) {
	kv.mu.Lock()
	defer kv.mu.Unlock()
	kv.updates++
	if kv.failUpdates > 0 {
		kv.failUpdates--
		return 0, wrongSequence()
	}
	e, ok := kv.data[key]
	if !ok || e.rev != revision {
		return 0, wrongSequence()
	}
	e.value = append([]byte(nil), value...)
	e.rev++
	return e.rev, nil
}

func (kv *fakeKV) Put(_ context.Context, key string, value []byte) (uint64, error) {
	kv.mu.Lock()
	defer kv.mu.Unlock()
	kv.puts++
	e, ok := kv.data[key]
	if !ok {
		kv.data[key] = &fakeKVEntry{key: key, value: append([]byte(nil), value...), rev: 1}
		return 1, nil
	}
	e.value = append([]byte(nil), value...)
	e.rev++
	return e.rev, nil
}

func guardTestDID() string {
	return "did:dimo:veh42"
}

// snapshotAt builds a snapshot the way the listener does (a marshaled
// vss.Signal/Event): the metric timestamp lives at data.timestamp.
func snapshotAt(ts time.Time) json.RawMessage {
	return json.RawMessage(fmt.Sprintf(`{"data":{"timestamp":%q,"valueNumber":60}}`, ts.Format(time.RFC3339Nano)))
}

func historyRecord(t *testing.T, kv *fakeKV, did string, metric string) MetricRecord {
	t.Helper()
	e, err := kv.Get(context.Background(), MetricKey(did, metric))
	require.NoError(t, err)
	var r MetricRecord
	require.NoError(t, json.Unmarshal(e.Value(), &r))
	return r
}

func stateRecord(t *testing.T, kv *fakeKV, triggerID string, did string) Record {
	t.Helper()
	e, err := kv.Get(context.Background(), TriggerKey(triggerID, did))
	require.NoError(t, err)
	var r Record
	require.NoError(t, json.Unmarshal(e.Value(), &r))
	return r
}

// TestRecordFire_SignalHistorySkipsOlderSnapshot pins the scale-review #8
// fix: signal_history is the previous-value baseline for transition
// triggers, and writes land in DELIVERY-completion order, not signal order.
// An older signal delivered slowly must not overwrite a newer baseline - a
// backwards-in-time previous causes spurious or missed transition fires.
func TestRecordFire_SignalHistorySkipsOlderSnapshot(t *testing.T) {
	t.Parallel()
	history := newFakeKV()
	s := New(nil, history)
	did := guardTestDID()
	t1 := time.Date(2026, 7, 9, 10, 0, 0, 0, time.UTC)
	t2 := t1.Add(time.Minute)
	t3 := t1.Add(2 * time.Minute)

	// Baseline lands at T2.
	require.NoError(t, s.RecordFire(context.Background(), "trig", "vss.speed", did, time.Now(), snapshotAt(t2), snapshotAt(t2)))
	require.Equal(t, snapshotAt(t2), historyRecord(t, history, did, "vss.speed").LastSnapshot)

	// A slow delivery of the OLDER T1 signal completes now: must not regress
	// the baseline.
	require.NoError(t, s.RecordFire(context.Background(), "trig", "vss.speed", did, time.Now(), snapshotAt(t1), snapshotAt(t1)))
	assert.Equal(t, snapshotAt(t2), historyRecord(t, history, did, "vss.speed").LastSnapshot,
		"an older snapshot must not overwrite a newer baseline")

	// A genuinely newer signal advances it.
	require.NoError(t, s.RecordFire(context.Background(), "trig", "vss.speed", did, time.Now(), snapshotAt(t3), snapshotAt(t3)))
	assert.Equal(t, snapshotAt(t3), historyRecord(t, history, did, "vss.speed").LastSnapshot)
}

// TestRecordFire_SignalHistoryFutureGarbageIsOverwritten pins the
// adversarial-review F2 fix: a stored snapshot with a FUTURE garbage
// timestamp (broken device RTC) must not wedge the (vehicle, metric)
// baseline. Without the future-sanity bound, every legitimate write is
// "older" than the garbage and skipped until the bucket TTL expires it.
func TestRecordFire_SignalHistoryFutureGarbageIsOverwritten(t *testing.T) {
	t.Parallel()
	history := newFakeKV()
	s := New(nil, history)
	did := guardTestDID()
	now := time.Now().UTC()
	garbage := now.Add(2 * time.Hour) // way past allowableTimeSkew: broken RTC

	// The garbage-timestamped snapshot lands first and becomes the baseline.
	require.NoError(t, s.RecordFire(context.Background(), "trig", "vss.speed", did, now, snapshotAt(garbage), snapshotAt(garbage)))
	require.Equal(t, snapshotAt(garbage), historyRecord(t, history, did, "vss.speed").LastSnapshot)

	// A legitimate current signal must overwrite it despite comparing older -
	// the stored value is beyond the future-sanity bound and treated garbage.
	require.NoError(t, s.RecordFire(context.Background(), "trig", "vss.speed", did, now, snapshotAt(now), snapshotAt(now)))
	assert.Equal(t, snapshotAt(now), historyRecord(t, history, did, "vss.speed").LastSnapshot,
		"a stored future-garbage timestamp must not wedge the baseline; the legit write must land")
}

// TestRecordFire_SignalHistoryLegitimateSkewStillGuards: a stored timestamp
// only slightly ahead of the wall clock (inside allowableTimeSkew - ordinary
// device/server clock skew) is NOT garbage; the newest-snapshot-wins guard
// must keep protecting it from older writes.
func TestRecordFire_SignalHistoryLegitimateSkewStillGuards(t *testing.T) {
	t.Parallel()
	history := newFakeKV()
	s := New(nil, history)
	did := guardTestDID()
	now := time.Now().UTC()
	skewed := now.Add(time.Minute) // within allowableTimeSkew: plausible clock skew

	require.NoError(t, s.RecordFire(context.Background(), "trig", "vss.speed", did, now, snapshotAt(skewed), snapshotAt(skewed)))

	// An older incoming snapshot must still be skipped.
	older := now.Add(-time.Minute)
	require.NoError(t, s.RecordFire(context.Background(), "trig", "vss.speed", did, now, snapshotAt(older), snapshotAt(older)))
	assert.Equal(t, snapshotAt(skewed), historyRecord(t, history, did, "vss.speed").LastSnapshot,
		"legitimate small clock skew must keep the newest-snapshot-wins guard intact")
}

// TestRecordFire_TriggerStateKeepsMaxLastFired: the trigger_state guard key
// is LastFiredAt - cooldown must never go backwards. A delayed write with an
// older fire time must not shorten the effective cooldown window.
func TestRecordFire_TriggerStateKeepsMaxLastFired(t *testing.T) {
	t.Parallel()
	state := newFakeKV()
	s := New(state, nil)
	did := guardTestDID()
	newer := time.Date(2026, 7, 9, 10, 30, 0, 0, time.UTC)
	older := newer.Add(-time.Hour)
	newest := newer.Add(time.Minute)

	require.NoError(t, s.RecordFire(context.Background(), "trig", "", did, newer, snapshotAt(newer), snapshotAt(newer)))
	require.NoError(t, s.RecordFire(context.Background(), "trig", "", did, older, snapshotAt(older), snapshotAt(older)))
	assert.Equal(t, newer, stateRecord(t, state, "trig", did).LastFiredAt,
		"an older fire time must not regress the cooldown baseline")

	require.NoError(t, s.RecordFire(context.Background(), "trig", "", did, newest, snapshotAt(newest), snapshotAt(newest)))
	assert.Equal(t, newest, stateRecord(t, state, "trig", did).LastFiredAt)
}

// TestRecordFire_CASConflictRetriesAndAppliesNewer: on a revision conflict
// the writer must re-read, re-compare against the fresh record, and apply
// when still newer - bounded retries, no lost newer state.
func TestRecordFire_CASConflictRetriesAndAppliesNewer(t *testing.T) {
	t.Parallel()
	history := newFakeKV()
	s := New(nil, history)
	did := guardTestDID()
	t1 := time.Date(2026, 7, 9, 11, 0, 0, 0, time.UTC)
	t2 := t1.Add(time.Minute)

	require.NoError(t, s.RecordFire(context.Background(), "trig", "vss.speed", did, time.Now(), snapshotAt(t1), snapshotAt(t1)))

	// Next Update loses the CAS race once; the retry must re-read and land.
	history.mu.Lock()
	history.failUpdates = 1
	history.mu.Unlock()
	require.NoError(t, s.RecordFire(context.Background(), "trig", "vss.speed", did, time.Now(), snapshotAt(t2), snapshotAt(t2)))
	assert.Equal(t, snapshotAt(t2), historyRecord(t, history, did, "vss.speed").LastSnapshot,
		"a CAS conflict must be retried and the newer snapshot applied")
	history.mu.Lock()
	puts := history.puts
	history.mu.Unlock()
	assert.Zero(t, puts, "the conflict must resolve via CAS retry, not the blind Put fallback")
}
