package webhookdispatcher

import (
	"sync"
	"time"
)

// DefaultBreakerMaxKeys bounds a breaker's live entry count. Entries only
// exist for keys that are actively failing (a success deletes the entry), so
// this is a safety valve against a churn of dead targets, not a working-set
// sizing knob.
const DefaultBreakerMaxKeys = 8192

// DefaultBreakerCooldown is the fallback open duration when a non-positive cooldown is
// passed. A zero cooldown would make a tripped key close on the very next check (openUntil
// == now), silently disabling the breaker — so NewBreaker coerces it (finding #4c).
const DefaultBreakerCooldown = 30 * time.Second

// Breaker is a bounded, concurrency-safe keyed circuit breaker shared by the
// two finding-#3 fault-isolation mechanisms:
//
//   - #3(d) live failure gate, keyed by trigger ID: the dispatcher records
//     delivery failures/successes, and the listener's ShouldAttemptWebhook
//     consults Tripped() so a dead target stops being enqueued within
//     `cooldown`, instead of waiting for the ~5-min webhook-cache refresh to
//     reflect the failure count the dispatcher writes to Postgres.
//
//   - #3(e) per-host circuit breaker, keyed by target host: the dispatcher
//     calls Allow() before sending so one dead receiver fails fast instead of
//     parking a worker on JobTimeout for every job aimed at it.
//
// A key trips OPEN after `threshold` consecutive failures and fails fast for
// `cooldown`; after cooldown a single half-open trial is allowed (via Allow)
// so recovery is automatic. A success closes the key (and drops its entry,
// keeping the map bounded to currently-failing keys).
type Breaker struct {
	mu        sync.Mutex
	entries   map[string]*breakerEntry
	threshold int
	cooldown  time.Duration
	maxKeys   int
	now       func() time.Time // injectable for deterministic tests
}

type breakerEntry struct {
	failures  int
	openUntil time.Time // zero == closed
	lastSeen  time.Time
}

// NewBreaker builds a breaker that opens after `threshold` consecutive
// failures and stays open for `cooldown`. maxKeys <= 0 uses
// DefaultBreakerMaxKeys.
func NewBreaker(threshold int, cooldown time.Duration, maxKeys int) *Breaker {
	if threshold < 1 {
		threshold = 1
	}
	if maxKeys < 1 {
		maxKeys = DefaultBreakerMaxKeys
	}
	if cooldown <= 0 {
		cooldown = DefaultBreakerCooldown
	}
	return &Breaker{
		entries:   make(map[string]*breakerEntry),
		threshold: threshold,
		cooldown:  cooldown,
		maxKeys:   maxKeys,
		now:       time.Now,
	}
}

// Tripped reports whether key is currently open, WITHOUT consuming the
// half-open trial. Used by the enqueue-time gate, which only wants to observe
// breaker state, not advance it. A nil breaker is never tripped.
func (b *Breaker) Tripped(key string) bool {
	if b == nil {
		return false
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	e, ok := b.entries[key]
	if !ok || e.openUntil.IsZero() {
		return false
	}
	return b.now().Before(e.openUntil)
}

// Allow reports whether a request for key may proceed, consuming the single
// half-open trial once the cooldown has elapsed. Closed (or unknown) -> true.
// Open within cooldown -> false (fail fast). Open past cooldown -> true exactly
// once; the window is re-armed so concurrent callers keep failing fast until
// the trial resolves via RecordSuccess/RecordFailure. A nil breaker always
// allows.
func (b *Breaker) Allow(key string) bool {
	if b == nil {
		return true
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	e, ok := b.entries[key]
	if !ok || e.openUntil.IsZero() {
		return true
	}
	now := b.now()
	e.lastSeen = now
	if now.Before(e.openUntil) {
		return false
	}
	// Cooldown elapsed: hand out one half-open trial and re-arm the window so
	// a flood of queued jobs doesn't all pile onto a still-dead receiver.
	e.openUntil = now.Add(b.cooldown)
	return true
}

// RecordFailure counts a failure for key and opens it once the consecutive
// failure count reaches the threshold.
func (b *Breaker) RecordFailure(key string) {
	if b == nil {
		return
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	now := b.now()
	e, ok := b.entries[key]
	if !ok {
		b.evictLocked(now)
		e = &breakerEntry{}
		b.entries[key] = e
	}
	e.lastSeen = now
	e.failures++
	if e.failures >= b.threshold {
		e.openUntil = now.Add(b.cooldown)
	}
}

// RecordSuccess closes key. Deleting the entry (rather than zeroing it) keeps
// the map bounded to keys that are currently failing.
func (b *Breaker) RecordSuccess(key string) {
	if b == nil {
		return
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	delete(b.entries, key)
}

// evictLocked keeps the map under maxKeys before inserting a new entry. It
// first drops entries whose open window has fully elapsed (they'd close on
// next use anyway) and, if still at the cap, evicts the least-recently-seen
// key. Callers hold b.mu.
func (b *Breaker) evictLocked(now time.Time) {
	if len(b.entries) < b.maxKeys {
		return
	}
	var (
		oldestKey  string
		oldestSeen time.Time
	)
	for k, e := range b.entries {
		if e.openUntil.IsZero() || now.After(e.openUntil) {
			delete(b.entries, k)
			continue
		}
		if oldestSeen.IsZero() || e.lastSeen.Before(oldestSeen) {
			oldestSeen, oldestKey = e.lastSeen, k
		}
	}
	if len(b.entries) >= b.maxKeys && oldestKey != "" {
		delete(b.entries, oldestKey)
	}
}
