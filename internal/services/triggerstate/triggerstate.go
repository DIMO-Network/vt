// Package triggerstate stores evaluator state in NATS JetStream KV buckets so
// signal/event evaluation has zero Postgres reads on the hot path.
//
// Two buckets are used:
//
//   - trigger_state (per trigger + vehicle): last fire timestamp and the
//     payload snapshot from that fire. Drives the cooldown check and the
//     "previous value for THIS trigger" CEL input on the event path. TTL is
//     configurable (NATS_TRIGGER_STATE_TTL, default 7d) and bounds storage at
//     the longest reasonable cooldown window.
//
//   - signal_history (per vehicle + metric): payload snapshot from the most
//     recent fire of ANY trigger on this metric for this vehicle. Drives the
//     "previous value across triggers" CEL input on the signal path. TTL
//     bounded similarly.
//
// Writes happen synchronously after a successful webhook delivery so any
// replica reading next sees the new state. Reads are best-effort: a KV miss
// or error returns "no prior data" so evaluation uses zero-valued previous
// data, matching the first-time-fire case. That trades a single redundant
// fire on a hard NATS outage for never hanging the eval loop on the DB.
package triggerstate

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/nats-io/nats.go/jetstream"
)

// allowableTimeSkew is how far ahead of the local wall clock a stored
// snapshot timestamp may plausibly sit (ordinary device/server clock skew)
// before the guard treats it as garbage from a broken device RTC. Matches
// the ingest pipeline's allowable-time-skew convention (5 minutes).
const allowableTimeSkew = 5 * time.Minute

// Store reads and writes evaluator state. The interface is small so it can be
// swapped or mocked in tests.
type Store interface {
	LastFire(ctx context.Context, triggerID string, vehicleDID string) (Record, bool, error)
	LastMetric(ctx context.Context, vehicleDID string, metricName string) (MetricRecord, bool, error)
	RecordFire(ctx context.Context, triggerID, metricName string, vehicleDID string, at time.Time, stateSnapshot, historySnapshot json.RawMessage) error
}

// Record is the JSON payload stored per (trigger, vehicle) key in the
// trigger_state bucket.
type Record struct {
	LastFiredAt  time.Time       `json:"lastFiredAt"`
	TriggerID    string          `json:"triggerId"`
	AssetDID     string          `json:"assetDid"`
	LastSnapshot json.RawMessage `json:"lastSnapshot,omitempty"`
}

// MetricRecord is the JSON payload stored per (vehicle, metric) key in the
// signal_history bucket.
type MetricRecord struct {
	LastFiredAt  time.Time       `json:"lastFiredAt"`
	AssetDID     string          `json:"assetDid"`
	MetricName   string          `json:"metricName"`
	LastSnapshot json.RawMessage `json:"lastSnapshot,omitempty"`
}

// KVStore is a Store backed by two NATS JetStream KV buckets - one per-trigger
// and one per-metric. Both buckets are opened by the caller; passing nil for
// either disables that half (used by tests that exercise only one path).
type KVStore struct {
	state   jetstream.KeyValue
	history jetstream.KeyValue
}

// New wraps existing KV bucket handles. state holds per-(trigger, vehicle)
// records, history holds per-(vehicle, metric) records. Either may be nil.
func New(state, history jetstream.KeyValue) *KVStore {
	return &KVStore{state: state, history: history}
}

// TriggerKey builds the trigger_state bucket key for (triggerID, vehicleDID).
// NATS KV keys allow alphanumeric plus -_=./ — we replace anything else with
// '_' so triggerIDs (UUIDs) and DIDs (did:erc721:...) round-trip cleanly.
func TriggerKey(triggerID string, vehicleDID string) string {
	return sanitize(triggerID) + "." + sanitize(vehicleDID)
}

// MetricKey builds the signal_history bucket key for (vehicleDID, metricName).
func MetricKey(vehicleDID string, metricName string) string {
	return sanitize(vehicleDID) + "." + sanitize(metricName)
}

// Key is kept as an alias for the trigger key for backwards compatibility
// with the CLI and earlier call sites.
func Key(triggerID string, vehicleDID string) string {
	return TriggerKey(triggerID, vehicleDID)
}

func sanitize(s string) string {
	r := strings.NewReplacer(
		":", "_",
		" ", "_",
		"*", "_",
		">", "_",
	)
	return r.Replace(s)
}

// LastFire returns the most recent fire record for this (trigger, vehicle).
// The second return value is false when the key is absent.
func (s *KVStore) LastFire(ctx context.Context, triggerID string, vehicleDID string) (Record, bool, error) {
	if s == nil || s.state == nil {
		return Record{}, false, nil
	}
	entry, err := s.state.Get(ctx, TriggerKey(triggerID, vehicleDID))
	if err != nil {
		if errors.Is(err, jetstream.ErrKeyNotFound) {
			return Record{}, false, nil
		}
		return Record{}, false, fmt.Errorf("kv get trigger_state: %w", err)
	}
	var r Record
	if err := json.Unmarshal(entry.Value(), &r); err != nil {
		return Record{}, false, fmt.Errorf("kv decode trigger_state: %w", err)
	}
	return r, true, nil
}

// LastMetric returns the most recent fire record for this (vehicle, metric)
// across any trigger. False when absent.
func (s *KVStore) LastMetric(ctx context.Context, vehicleDID string, metricName string) (MetricRecord, bool, error) {
	if s == nil || s.history == nil {
		return MetricRecord{}, false, nil
	}
	entry, err := s.history.Get(ctx, MetricKey(vehicleDID, metricName))
	if err != nil {
		if errors.Is(err, jetstream.ErrKeyNotFound) {
			return MetricRecord{}, false, nil
		}
		return MetricRecord{}, false, fmt.Errorf("kv get signal_history: %w", err)
	}
	var r MetricRecord
	if err := json.Unmarshal(entry.Value(), &r); err != nil {
		return MetricRecord{}, false, fmt.Errorf("kv decode signal_history: %w", err)
	}
	return r, true, nil
}

// RecordFire writes both KV records in one logical call.
//
// Both writes are timestamp-guarded CAS (scale review #8): RecordFire runs
// after webhook delivery, so write order = delivery-completion order, which
// is decoupled from signal order (50 concurrent workers, variable receiver
// latency, redelivery). Last-writer-wins let an OLD signal delivered slowly
// overwrite a NEWER baseline - transition triggers then compared against a
// previous value that went backwards in time. The guards:
//
//   - trigger_state: keep MAX(LastFiredAt). A stored record with a newer
//     fire time wins, so the cooldown window never regresses.
//   - signal_history: keep the record whose SNAPSHOT timestamp
//     (data.timestamp of the marshaled signal) is newest. The baseline is
//     "most recent signal value," not "most recently delivered." A stored
//     timestamp more than allowableTimeSkew in the future is treated as
//     garbage (broken device RTC) and overwritten regardless - otherwise one
//     bad record wedges the baseline until the bucket TTL (adversarial
//     review F2).
//
// Race semantics per write:
//
//  1. Read current revision via Get; skip entirely when the stored record is
//     newer than ours (the guard).
//  2. Try Create/Update on the observed revision. On revision-mismatch,
//     re-read, RE-CHECK the guard against the fresh record, and retry
//     (bounded) - covers the common "another writer just landed" case.
//  3. On persistent conflict, fall back to Put (last-writer-wins among
//     guard-approved writers) and record the conflict on a counter. The
//     other writer already sent its webhook; we already sent ours. Receivers
//     must dedup via the deterministic webhook ID. See PROD_HARDENING.md.
//
// metricName may be empty when the caller does not have a per-metric concept
// (unit tests) or when no subscriber on the metric references a previous
// value; in that case the signal_history write is skipped.
//
// The two snapshots are separate arguments because they have different
// readers (R3 #17b): stateSnapshot feeds trigger_state (read only by the
// events path's lookupPreviousEvent — nil for signal fires, whose cooldown
// needs only LastFiredAt), while historySnapshot feeds signal_history (the
// previousValue() baseline — never dropped when the history write happens).
func (s *KVStore) RecordFire(ctx context.Context, triggerID, metricName string, vehicleDID string, at time.Time, stateSnapshot, historySnapshot json.RawMessage) error {
	now := at.UTC()
	if s != nil && s.state != nil {
		body, err := json.Marshal(Record{
			LastFiredAt:  now,
			TriggerID:    triggerID,
			AssetDID:     vehicleDID,
			LastSnapshot: stateSnapshot,
		})
		if err != nil {
			return fmt.Errorf("kv encode trigger_state: %w", err)
		}
		// Guard: only overwrite a stored record whose LastFiredAt is older.
		// An undecodable stored record is replaced (self-healing corruption).
		guard := func(current []byte) bool {
			var cur Record
			if err := json.Unmarshal(current, &cur); err != nil {
				return true
			}
			return !cur.LastFiredAt.After(now)
		}
		key := TriggerKey(triggerID, vehicleDID)
		if err := writeWithCAS(ctx, s.state, key, body, "trigger_state", guard); err != nil {
			return err
		}
	}
	if metricName == "" || s == nil || s.history == nil {
		return nil
	}
	body, err := json.Marshal(MetricRecord{
		LastFiredAt:  now,
		AssetDID:     vehicleDID,
		MetricName:   metricName,
		LastSnapshot: historySnapshot,
	})
	if err != nil {
		return fmt.Errorf("kv encode signal_history: %w", err)
	}
	// Guard: compare SNAPSHOT timestamps (the signal's own data.timestamp,
	// not delivery time). When either side has no parseable timestamp we
	// degrade to the old last-writer-wins rather than silently wedging the
	// baseline on one bad record.
	incomingTS := snapshotTimestamp(historySnapshot)
	guard := func(current []byte) bool {
		if incomingTS.IsZero() {
			return true
		}
		var cur MetricRecord
		if err := json.Unmarshal(current, &cur); err != nil {
			return true
		}
		storedTS := snapshotTimestamp(cur.LastSnapshot)
		if storedTS.IsZero() {
			return true
		}
		// Future-sanity bound (adversarial review F2): a stored timestamp
		// further than allowableTimeSkew ahead of the wall clock can only be
		// garbage (broken device RTC). Without this bound one bad record
		// wedges the (vehicle, metric) baseline - every legitimate write
		// compares "older" and is skipped until the bucket TTL (7d) expires
		// it. Treat the stored value as garbage and let the write land.
		if storedTS.After(time.Now().Add(allowableTimeSkew)) {
			return true
		}
		return !storedTS.After(incomingTS)
	}
	if err := writeWithCAS(ctx, s.history, MetricKey(vehicleDID, metricName), body, "signal_history", guard); err != nil {
		return err
	}
	return nil
}

// snapshotTimestamp extracts the metric timestamp from a stored snapshot.
// Snapshots are marshaled vss.Signal / vss.Event values (both are
// cloudevent.CloudEvent[Data] with the timestamp at data.timestamp), so a
// minimal probe struct covers both. Zero time when absent or unparseable -
// callers must treat that as "cannot compare."
func snapshotTimestamp(snapshot json.RawMessage) time.Time {
	if len(snapshot) == 0 {
		return time.Time{}
	}
	var probe struct {
		Data struct {
			Timestamp time.Time `json:"timestamp"`
		} `json:"data"`
	}
	if err := json.Unmarshal(snapshot, &probe); err != nil {
		return time.Time{}
	}
	return probe.Data.Timestamp
}

// writeWithCAS executes the guard-then-CAS-with-retry-with-fallback policy
// described on RecordFire against the supplied bucket + key. shouldWrite is
// consulted with the CURRENT stored value on every attempt (including after
// a conflict forces a re-read); returning false skips the write and returns
// nil - the stored state is newer than ours and must survive. Errors that
// aren't conflict-shaped propagate immediately. bucketLabel is used only for
// the metrics.
func writeWithCAS(ctx context.Context, kv jetstream.KeyValue, key string, body []byte, bucketLabel string, shouldWrite func(current []byte) bool) error {
	// 3 bounded retries: each conflict re-reads and re-checks the guard, so
	// a concurrent-writer burst converges on the newest record instead of
	// falling straight through to the blind Put.
	const maxRetries = 3

	for attempt := 0; attempt <= maxRetries; attempt++ {
		entry, getErr := kv.Get(ctx, key)
		if getErr != nil && !errors.Is(getErr, jetstream.ErrKeyNotFound) {
			return fmt.Errorf("kv get %s: %w", bucketLabel, getErr)
		}
		var rev uint64
		if getErr == nil {
			rev = entry.Revision()
			if shouldWrite != nil && !shouldWrite(entry.Value()) {
				// Stored record is newer than what we'd write: skip, and
				// surface the (expected, delivery-order-vs-signal-order)
				// race on a counter so its rate is observable.
				metricsStaleSkip(bucketLabel)
				return nil
			}
		}

		var writeErr error
		if rev == 0 {
			_, writeErr = kv.Create(ctx, key, body)
		} else {
			_, writeErr = kv.Update(ctx, key, body, rev)
		}
		if writeErr == nil {
			return nil
		}
		if !isConflict(writeErr) {
			return fmt.Errorf("kv write %s: %w", bucketLabel, writeErr)
		}

		if attempt < maxRetries {
			metricsCASConflict(bucketLabel, "retry")
			continue
		}
		// Persistent conflict: write unconditionally so state isn't lost,
		// and surface the race via the conflict counter so ops can see it.
		// The guard approved this attempt's read, so the residual window for
		// overwriting a newer concurrent record is one Get-to-Put gap after
		// maxRetries consecutive conflicts - vanishingly rare and bounded.
		metricsCASConflict(bucketLabel, "fallback")
		if _, err := kv.Put(ctx, key, body); err != nil {
			return fmt.Errorf("kv put fallback %s: %w", bucketLabel, err)
		}
		return nil
	}
	return nil
}

// isConflict matches the error shapes the KV API returns when an optimistic
// write loses the CAS race. Both Create (key already exists) and Update
// (wrong revision) surface as JSErrCodeStreamWrongLastSequence (10071) under
// the hood; ErrKeyExists is the sentinel for the Create form.
func isConflict(err error) bool {
	if errors.Is(err, jetstream.ErrKeyExists) {
		return true
	}
	var apiErr *jetstream.APIError
	if errors.As(err, &apiErr) {
		return apiErr.ErrorCode == jetstream.JSErrCodeStreamWrongLastSequence
	}
	return false
}
