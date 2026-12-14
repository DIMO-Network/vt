// Package webhookdispatcher decouples outbound webhook delivery from the
// JetStream message handler. The handler hands off a Job and returns; a
// worker pool owns the actual HTTP dispatch, state writes, audit publish,
// and the failure-count bookkeeping that drives the circuit breaker.
//
// The decoupling matters at scale. Sync delivery makes a slow receiver
// directly throttle our consumer because the JetStream message stays
// un-acked until the HTTP round-trip completes. With a worker pool, the
// consumer keeps pulling, MaxAckPending isn't consumed by a single slow
// destination, and per-pod connection pools stay warm independent of
// which replica evaluated which fire.
//
// Backpressure: when the queue is full, Enqueue returns ErrQueueFull. The
// caller (the JetStream handler) returns that error, the message is naked,
// and JetStream redelivers per its BackOff ladder. Consume_total{outcome=nak}
// climbs visibly, and once MaxDeliver is exhausted the message lands in the
// DLQ. Operators can tune workers / queue size from those signals.
//
// Pool size 0 = inline / synchronous mode. Used by single-replica deploys
// and tests that don't want the worker-pool machinery.
package webhookdispatcher

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"sync"
	"time"

	"github.com/DIMO-Network/cloudevent"
	"github.com/DIMO-Network/server-garage/pkg/richerrors"
	"github.com/DIMO-Network/vt/internal/controllers/webhook"
	"github.com/DIMO-Network/vt/internal/db/models"
	vtnats "github.com/DIMO-Network/vt/internal/nats"
	"github.com/DIMO-Network/vt/internal/services/triggersrepo"
	"github.com/DIMO-Network/vt/internal/services/webhooksender"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/rs/zerolog"
)

// ErrQueueFull is returned by Enqueue when no worker slot is available. The
// caller (a JetStream handler) should propagate this so the message is naked
// and redelivered. We wrap nats.ErrBackpressure so the PullLoop treats it
// as load-shed (long nak delay, no DLQ chain) rather than poison.
var ErrQueueFull = fmt.Errorf("webhook dispatcher queue full: %w", vtnats.ErrBackpressure)

// errHostCircuitOpen is the failure recorded when the per-host circuit breaker
// short-circuits a send (finding #3e). It carries WebhookFailureCode so
// onFailure treats a fail-fast skip like a real delivery failure - advancing
// the trigger gate and the persistent failure count so a dead target is
// eventually disabled rather than fast-failing forever.
var errHostCircuitOpen = richerrors.Error{
	Code:        webhooksender.WebhookFailureCode,
	Err:         errors.New("host circuit breaker open"),
	ExternalMsg: "receiver host circuit breaker open",
}

// targetHost reduces a trigger target URI to its host[:port] so the per-host
// circuit breaker groups every trigger pointed at the same receiver. Falls
// back to the raw URI when it can't be parsed so keying stays stable.
func targetHost(rawURL string) string {
	u, err := url.Parse(rawURL)
	if err != nil || u.Host == "" {
		return rawURL
	}
	return u.Host
}

// Sender delivers a single webhook to its target URL. The body is the
// payload pre-marshaled by the dispatcher: one json.Marshal serves both the
// HTTP body and the audit record (scale review #17b - it used to be
// marshaled twice per fire).
type Sender interface {
	SendWebhookBody(ctx context.Context, t *models.Trigger, body []byte) error
}

// StateRecorder persists the fire to distributed state after successful
// delivery. RecordFire is called best-effort; errors are logged.
type StateRecorder interface {
	RecordFire(ctx context.Context, triggerID, metricName string, vehicleDID string, at time.Time, stateSnapshot, historySnapshot json.RawMessage) error
}

// AuditPublisher emits a record to the trigger-fired audit stream. The
// production implementation (auditqueue.Queue) is a bounded fire-and-forget
// queue; the raw nats client implementation is OK for synchronous mode and
// tests.
type AuditPublisher interface {
	PublishTriggerFired(ctx context.Context, owner string, record []byte) error
}

// FailureRepo lets the dispatcher drive the circuit breaker. Reset on
// success, increment on delivery failure; no other DB writes happen here.
type FailureRepo interface {
	ResetTriggerFailureCount(ctx context.Context, trigger *models.Trigger) error
	IncrementTriggerFailureCount(ctx context.Context, trigger *models.Trigger, failureReason error, maxFailureCount int) error
}

// Job is the unit of work flowing through the dispatcher.
type Job struct {
	Trigger    *models.Trigger
	Payload    *cloudevent.CloudEvent[webhook.WebhookPayload]
	Snapshot   json.RawMessage
	MetricName string
	VehicleDID string
	// HistoryReferenced is true when ANY webhook subscribed to this
	// (vehicle, metric) has a transition condition (references previous*) -
	// i.e. the signal_history baseline this fire would write has at least
	// one reader. When false, onSuccess skips the R=3 signal_history KV Put
	// that nothing would ever read (scale review #17a). Metric-scoped, not
	// trigger-scoped: the firing trigger itself may not reference previous
	// while a sibling on the same metric does - the listener computes the
	// flag across the whole fanout.
	HistoryReferenced bool
}

// FailureFlushInterval is how often the failure-count coalescer drains its
// in-memory accumulator into the DB. Default 1s: short enough that the
// circuit breaker reacts within the same second as the receiver outage,
// long enough that 32 workers hammering a broken receiver collapse into
// one UPDATE per trigger per second instead of one per delivery.
const DefaultFailureFlushInterval = time.Second

// Circuit-breaker defaults. The host breaker opens after a handful of
// consecutive failures to a receiver; the cooldown governs how long both the
// host breaker and the trigger-gate breaker stay open before a half-open
// trial.
const (
	defaultHostBreakerThreshold = 5
	defaultBreakerCooldown      = 30 * time.Second
)

// Config tunes pool size and queue depth.
type Config struct {
	// Workers is the number of goroutines pulling from the queue. 0 means
	// synchronous mode: Enqueue does the work on the caller's goroutine.
	Workers int
	// QueueSize is the channel buffer. Set comfortably above Workers - if
	// it's the same size, brief bursts immediately backpressure.
	QueueSize int
	// MaxFailureCount drives the circuit breaker; mirrors the listener's.
	MaxFailureCount int
	// JobTimeout is the per-attempt wall clock cap, protecting workers from
	// a wedged receiver. Default 30s matches the http client timeout.
	JobTimeout time.Duration
	// AuditTimeout caps the detached audit publish. Default 5s.
	AuditTimeout time.Duration
	// RetryAttempts is the number of in-worker retries on a webhook
	// delivery failure (in addition to the first attempt). Default 2 (so
	// up to 3 total attempts per job). Each retry uses exponential backoff
	// starting at RetryInitialDelay. The retry loop avoids the much heavier
	// JetStream redelivery path which re-runs CEL eval + perms + state KV.
	RetryAttempts int
	// RetryInitialDelay is the backoff before the first retry. Default
	// 100ms. Each subsequent retry multiplies by 5: 100ms, 500ms, 2.5s.
	RetryInitialDelay time.Duration
	// PerHostRPS is the per-pod per-receiver send rate ceiling. Multiple
	// triggers on the same destination share the budget naturally. 0
	// disables limiting (default). Set per receiver-tolerance, e.g. 50.
	PerHostRPS float64
	// PerHostBurst is the immediate token allowance per host. Defaults to
	// PerHostRPS so a short spike doesn't queue.
	PerHostBurst int

	// HostBreakerThreshold is the number of consecutive per-host delivery
	// failures that trips the per-host circuit breaker (finding #3e). Once
	// open, jobs for that host fail fast instead of parking a worker on
	// JobTimeout. 0 uses defaultHostBreakerThreshold; a negative value
	// disables the host breaker.
	HostBreakerThreshold int
	// BreakerCooldown is how long a tripped host (and trigger) breaker stays
	// open before a half-open trial. 0 uses defaultBreakerCooldown.
	BreakerCooldown time.Duration

	// FailureFlushInterval is the failure-count coalescer drain cadence.
	// 0 = DefaultFailureFlushInterval. Set to a negative value to disable
	// coalescing entirely (writes go straight to the repo, legacy
	// behaviour - only useful in tests that want immediate visibility).
	FailureFlushInterval time.Duration
}

// rateLimiter is the dispatch-side interface satisfied by hostLimiter
// (per-pod) and clusterLimiter (KV-shared). Both honour ctx cancellation
// and return nil when no limit applies.
type rateLimiter interface {
	Wait(ctx context.Context, target string) error
}

// Dispatcher owns the worker pool and the job channel.
type Dispatcher struct {
	cfg       Config
	sender    Sender
	state     StateRecorder
	audit     AuditPublisher
	repo      FailureRepo
	limiter   rateLimiter
	coalescer *failureCoalescer
	log       zerolog.Logger

	// hostBreaker fails a send fast when a receiver host is unhealthy
	// (finding #3e). Owned by the dispatcher. triggerBreaker is the live
	// per-trigger failure gate (finding #3d) shared with the listener's
	// ShouldAttemptWebhook; nil disables it.
	hostBreaker    *Breaker
	triggerBreaker *Breaker

	queue chan Job
	wg    sync.WaitGroup
	stop  chan struct{}
	once  sync.Once
}

// WithClusterLimiter swaps the per-pod token bucket for a cluster-shared one
// backed by the supplied JetStream KV. Returns the dispatcher for chaining.
// Falls back to the per-pod limiter (or no limit) for the same call when
// the KV is nil or PerHostRPS <= 0.
//
// Apply BEFORE Run; the limiter is consulted inline in the worker's send
// path and isn't safe to swap once jobs are flowing.
func (d *Dispatcher) WithClusterLimiter(kv jetstream.KeyValue) *Dispatcher {
	cl := newClusterLimiter(kv, d.cfg.PerHostRPS, d.cfg.PerHostBurst, asHostLimiter(d.limiter))
	if cl != nil {
		d.limiter = cl
	}
	return d
}

// asHostLimiter is a tiny helper used by WithClusterLimiter to grab the
// existing per-pod limiter (if any) as the fallback. Returns nil when the
// current limiter is something else.
func asHostLimiter(l rateLimiter) *hostLimiter {
	if hl, ok := l.(*hostLimiter); ok {
		return hl
	}
	return nil
}

// WithTriggerBreaker wires the shared live per-trigger failure gate (finding
// #3d). The dispatcher records delivery outcomes into it and the listener's
// ShouldAttemptWebhook reads it, so a dead target stops being enqueued within
// the breaker cooldown rather than after the ~5-min cache refresh. Apply
// BEFORE Run; returns the dispatcher for chaining.
func (d *Dispatcher) WithTriggerBreaker(b *Breaker) *Dispatcher {
	d.triggerBreaker = b
	return d
}

// New builds a dispatcher. Call Run before Enqueue or jobs will block on a
// nil-ready queue.
func New(cfg Config, sender Sender, state StateRecorder, audit AuditPublisher, repo FailureRepo, log zerolog.Logger) *Dispatcher {
	if cfg.QueueSize < 1 {
		cfg.QueueSize = 1
	}
	if cfg.JobTimeout <= 0 {
		// A sane per-job wall-clock cap. The sender's own http client tops out
		// at ~30s (20s response-header), so 15s fails a wedged receiver
		// noticeably sooner while staying generous for any real webhook - and
		// the per-host breaker means a persistently dead target stops
		// consuming even that budget after it trips.
		cfg.JobTimeout = 15 * time.Second
	}
	if cfg.AuditTimeout <= 0 {
		cfg.AuditTimeout = 5 * time.Second
	}
	if cfg.MaxFailureCount < 1 {
		cfg.MaxFailureCount = 1
	}
	if cfg.RetryAttempts < 0 {
		cfg.RetryAttempts = 0
	}
	if cfg.RetryInitialDelay <= 0 {
		cfg.RetryInitialDelay = 100 * time.Millisecond
	}
	if cfg.PerHostBurst < 1 {
		cfg.PerHostBurst = int(cfg.PerHostRPS)
	}
	hl := newHostLimiter(cfg.PerHostRPS, cfg.PerHostBurst)
	var lim rateLimiter
	if hl != nil {
		lim = hl
	}
	cooldown := cfg.BreakerCooldown
	if cooldown <= 0 {
		cooldown = defaultBreakerCooldown
	}
	// A negative threshold disables the host breaker; 0 takes the default.
	var hostBreaker *Breaker
	switch {
	case cfg.HostBreakerThreshold < 0:
		hostBreaker = nil
	case cfg.HostBreakerThreshold == 0:
		hostBreaker = NewBreaker(defaultHostBreakerThreshold, cooldown, DefaultBreakerMaxKeys)
	default:
		hostBreaker = NewBreaker(cfg.HostBreakerThreshold, cooldown, DefaultBreakerMaxKeys)
	}
	d := &Dispatcher{
		cfg:         cfg,
		sender:      sender,
		state:       state,
		audit:       audit,
		repo:        repo,
		limiter:     lim,
		hostBreaker: hostBreaker,
		log:         log,
		queue:       make(chan Job, cfg.QueueSize),
		stop:        make(chan struct{}),
	}
	flush := cfg.FailureFlushInterval
	if flush == 0 {
		flush = DefaultFailureFlushInterval
	}
	if flush > 0 && repo != nil {
		d.coalescer = newFailureCoalescer(repo, cfg.MaxFailureCount, flush, log)
	}
	return d
}

// Run starts the worker pool and blocks until ctx cancels. On cancel the
// workers drain every job still buffered in the queue before exiting, so a
// graceful shutdown (SIGTERM during a deploy) never loses an acked-but-unsent
// webhook. The caller MUST stop feeding Enqueue before cancelling ctx - the
// main shutdown sequence cancels the JetStream pull loops first and waits for
// them to exit - otherwise a late Enqueue can race a drained worker.
//
// Shutdown ordering inside Run:
//  1. workers drain the queue and exit
//  2. THEN the failure coalescer flushes, so failure counts recorded while
//     draining are folded into the final UPDATE instead of being dropped.
//
// Residual gap: a hard crash (SIGKILL / OOM / panic) still loses jobs sitting
// in the queue - at-least-once at the ingest boundary plus async dispatch
// can't survive that without persisting the queue. Graceful shutdown is
// lossless; an ungraceful exit is bounded by JetStream redelivery only for
// messages not yet acked.
func (d *Dispatcher) Run(ctx context.Context) error {
	if d.cfg.Workers <= 0 {
		return nil // synchronous mode: nothing to run
	}
	if d.coalescer != nil {
		// Detached context: the coalescer must outlive ctx cancel so failures
		// recorded during the worker drain still get flushed. We stop it
		// explicitly via Close() after the workers have finished.
		go d.coalescer.Run(context.Background())
	}
	for i := 0; i < d.cfg.Workers; i++ {
		d.wg.Add(1)
		go d.worker(ctx, i)
	}
	<-ctx.Done()
	d.once.Do(func() { close(d.stop) })
	d.wg.Wait()
	if d.coalescer != nil {
		d.coalescer.Close()
	}
	return nil
}

// Enqueue submits a job. In synchronous mode the job runs inline. In async
// mode the job is queued; ErrQueueFull is returned when no slot is
// available so the caller can nak the JetStream message.
func (d *Dispatcher) Enqueue(ctx context.Context, j Job) error {
	if d.cfg.Workers <= 0 {
		d.process(ctx, j)
		return nil
	}
	select {
	case d.queue <- j:
		queueDepth.Set(float64(len(d.queue)))
		return nil
	default:
		queueFull.Inc()
		return ErrQueueFull
	}
}

func (d *Dispatcher) worker(ctx context.Context, id int) {
	defer d.wg.Done()
	log := d.log.With().Int("worker", id).Logger()
	log.Info().Msg("dispatcher worker started")
	for {
		select {
		case <-d.stop:
			// Graceful shutdown: drain every job already buffered before
			// exiting so acked-but-unsent webhooks are still delivered. Pull
			// loops have stopped by the time stop fires, so no new jobs
			// arrive. process() detaches the parent context, so deliveries
			// complete on their own JobTimeout even though ctx is cancelled.
			for {
				select {
				case j, ok := <-d.queue:
					if !ok {
						return
					}
					queueDepth.Set(float64(len(d.queue)))
					d.process(ctx, j)
				default:
					log.Info().Msg("dispatcher worker stopping")
					return
				}
			}
		case j, ok := <-d.queue:
			if !ok {
				return
			}
			queueDepth.Set(float64(len(d.queue)))
			d.process(ctx, j)
		}
	}
}

// process runs the full delivery + bookkeeping for a single job. Used by
// both the worker pool and the inline mode.
//
// Includes in-worker retry with exponential backoff so a transient receiver
// hiccup doesn't bounce us back to JetStream redelivery (which would re-run
// CEL eval, permission checks, KV lookups - all wasted work for what's
// already a known-good fire). After RetryAttempts retries we surface the
// last error to the caller which propagates back to PullLoop.
func (d *Dispatcher) process(parent context.Context, j Job) {
	start := time.Now()
	ctx, cancel := context.WithTimeout(detach(parent), d.cfg.JobTimeout)
	defer cancel()

	// Marshal ONCE per job: the same bytes serve every retry attempt's HTTP
	// body and the audit record (scale review #17b - the payload used to be
	// marshaled in the sender per attempt and again for audit). A marshal
	// failure can't recover on retry, so treat it as an immediate delivery
	// failure with the usual bookkeeping.
	body, err := json.Marshal(j.Payload)
	if err != nil {
		d.onFailure(ctx, j, fmt.Errorf("failed to marshal webhook payload: %w", err))
		deliveryTotal.WithLabelValues("error").Inc()
		deliveryLatency.WithLabelValues("error").Observe(time.Since(start).Seconds())
		return
	}

	host := targetHost(j.Trigger.TargetURI)
	delay := d.cfg.RetryInitialDelay
	var lastErr error
retryLoop:
	for attempt := 0; attempt <= d.cfg.RetryAttempts; attempt++ {
		if attempt > 0 {
			retryTotal.Inc()
			select {
			case <-time.After(delay):
			case <-ctx.Done():
				lastErr = ctx.Err()
				break retryLoop
			}
			delay *= 5
		}
		// Per-host circuit breaker: if this receiver's host is unhealthy,
		// fail fast instead of parking this worker on a doomed send (finding
		// #3e). Recorded as a webhook failure so the trigger gate + failure
		// count still advance and stop enqueueing the dead target. Don't
		// retry into an open circuit.
		if d.hostBreaker != nil && !d.hostBreaker.Allow(host) {
			lastErr = errHostCircuitOpen
			circuitOpen.Inc()
			break retryLoop
		}
		// Per-host rate limit: blocks until the receiver's token bucket
		// allows another send. Critically, this happens INSIDE the worker
		// goroutine so other workers serving other receivers don't wait.
		if d.limiter != nil {
			if err := d.limiter.Wait(ctx, j.Trigger.TargetURI); err != nil {
				lastErr = err
				break
			}
		}
		err := d.sender.SendWebhookBody(ctx, j.Trigger, body)
		if err == nil {
			if d.hostBreaker != nil {
				d.hostBreaker.RecordSuccess(host)
			}
			d.onSuccess(ctx, j, body)
			deliveryTotal.WithLabelValues("ok").Inc()
			deliveryLatency.WithLabelValues("ok").Observe(time.Since(start).Seconds())
			return
		}
		lastErr = err
		// Only a TRANSPORT failure (host unreachable) counts against the host
		// circuit breaker. Any HTTP-status failure (4xx/5xx) means the host
		// responded, so it must NOT trip the shared per-host breaker and
		// fast-fail a healthy sibling trigger pointing at the same host
		// (finding #4a). That includes 429 (adversarial review F1): a
		// rate-limiting receiver is alive and asking to slow down - an open
		// breaker would fail EVERY job to that host with a WebhookFailureCode
		// error, so innocent sibling triggers on a shared receiver would
		// accumulate failure counts toward permanent disablement.
		if d.hostBreaker != nil && errors.Is(err, webhooksender.ErrUnreachable) {
			d.hostBreaker.RecordFailure(host)
		}
		// Permanent errors (4xx other than 408/425/429) won't recover on
		// retry. Skip remaining attempts so we don't burn per-host rate-
		// limit tokens on a broken receiver and don't tarpit other jobs
		// waiting for this worker.
		if errors.Is(err, webhooksender.ErrPermanent) {
			break retryLoop
		}
		// Rate-limited (429): retrying in-worker at 100ms/500ms is exactly
		// what the receiver asked us not to do, and it parks this worker
		// ~600ms+RTT per job. Stop now - the outcome is handled below as a
		// receiver-requested shed, not a delivery failure. (Scheduling a
		// retry at the receiver's Retry-After is out of scope; the hint is
		// logged in onRateLimited.)
		if errors.Is(err, webhooksender.ErrRateLimited) {
			break retryLoop
		}
	}
	// Third outcome (adversarial review F1): the receiver rate limited us.
	// Neither a success nor a failure - no FailureCount bookkeeping in
	// either direction, no breaker feed. The fire is dropped for good
	// (receiver-requested shed): the inbound message was acked once the job
	// was enqueued, so nothing redelivers it. The drop is counted under
	// vt_dispatcher_delivery_total{outcome="rate_limited"}.
	if errors.Is(lastErr, webhooksender.ErrRateLimited) {
		d.onRateLimited(j, lastErr)
		deliveryTotal.WithLabelValues("rate_limited").Inc()
		deliveryLatency.WithLabelValues("rate_limited").Observe(time.Since(start).Seconds())
		return
	}
	d.onFailure(ctx, j, lastErr)
	deliveryTotal.WithLabelValues("error").Inc()
	deliveryLatency.WithLabelValues("error").Observe(time.Since(start).Seconds())
}

// onRateLimited handles the 429 outcome (adversarial review F1). It must NOT
// increment the trigger's persistent FailureCount or advance the live trigger
// gate - at MAX_WEBHOOK_FAILURE_COUNT the trigger flips StatusFailed and is
// dropped from the cache permanently (re-enable requires a delivery success
// that can then never happen), which is the wrong fate for a trigger whose
// receiver is merely asking the fleet to slow down. It must not reset the
// failure count either: a shed says nothing about whether the target works.
func (d *Dispatcher) onRateLimited(j Job, err error) {
	rateLimitedTotal.Inc()
	evt := d.log.Warn().Err(err).
		Str("triggerId", j.Trigger.ID).
		Str("targetUri", j.Trigger.TargetURI)
	var rl *webhooksender.RateLimitedError
	if errors.As(err, &rl) && rl.RetryAfter > 0 {
		evt = evt.Dur("retryAfter", rl.RetryAfter)
	}
	evt.Msg("webhook receiver rate limited (429); fire dropped, not counted as failure")
}

func (d *Dispatcher) onSuccess(ctx context.Context, j Job, body []byte) {
	// Close the live trigger gate: a good delivery clears the fast-path
	// failure state so the trigger is eligible to be enqueued again at once.
	d.triggerBreaker.RecordSuccess(j.Trigger.ID)
	if j.Trigger.FailureCount > 0 && d.repo != nil {
		if err := d.repo.ResetTriggerFailureCount(ctx, j.Trigger); err != nil {
			d.log.Error().Err(err).Str("triggerId", j.Trigger.ID).Msg("failed to reset failure count")
		}
	}
	if d.state != nil {
		// The signal_history baseline is only worth its R=3 KV Put when some
		// subscriber on the metric actually reads previous values; an empty
		// metricName is RecordFire's documented "skip the history write"
		// contract (scale review #17a). The trigger_state (cooldown) write
		// always happens.
		metric := j.Trigger.MetricName
		if !j.HistoryReferenced {
			metric = ""
		}
		// The trigger_state snapshot is only ever READ by the events path
		// (lookupPreviousEvent); signal cooldowns read LastFiredAt and the
		// previous VALUE lives in signal_history. Storing the signal JSON in
		// trigger_state was a dead write — (trigger×vehicle) keys × 63d TTL ×
		// R=3 of payload with no reader (R3 #17b). Signal fires record a
		// timestamp-only trigger_state entry; event fires keep their snapshot
		// (it IS the previous-event baseline). The HISTORY snapshot is never
		// dropped here — signal_history is the live previousValue() baseline,
		// which is why the two snapshots are separate arguments.
		stateSnapshot := j.Snapshot
		if j.Trigger.Service == triggersrepo.ServiceSignal {
			stateSnapshot = nil
		}
		if err := d.state.RecordFire(ctx, j.Trigger.ID, metric, j.VehicleDID, time.Now().UTC(), stateSnapshot, j.Snapshot); err != nil {
			d.log.Warn().Err(err).Str("triggerId", j.Trigger.ID).Msg("state recorder write failed")
		}
	}
	d.publishAudit(j, body)
}

func (d *Dispatcher) onFailure(ctx context.Context, j Job, err error) {
	d.log.Warn().Err(err).Str("triggerId", j.Trigger.ID).Msg("webhook delivery failed")
	richError, isWebhookFailure := richerrors.AsRichError(err)
	isWebhookFailure = isWebhookFailure && richError.Code == webhooksender.WebhookFailureCode
	if isWebhookFailure {
		// Advance the live trigger gate (finding #3d) so ShouldAttemptWebhook
		// stops enqueueing a dead target within the breaker cooldown, not the
		// ~5-min cache refresh. Done before the repo nil-check so the gate
		// works even in sync-mode / tests without a FailureRepo.
		d.triggerBreaker.RecordFailure(j.Trigger.ID)
	}
	if d.repo == nil {
		return
	}
	if isWebhookFailure {
		// Route through the coalescer when wired so a receiver outage
		// doesn't fan one UPDATE per worker per delivery at Postgres.
		// Without it (tests, sync mode), call the repo directly.
		if d.coalescer != nil {
			d.coalescer.Record(j.Trigger, err)
			return
		}
		if failErr := d.repo.IncrementTriggerFailureCount(ctx, j.Trigger, err, d.cfg.MaxFailureCount); failErr != nil {
			d.log.Error().Err(failErr).Str("triggerId", j.Trigger.ID).Msg("failed to handle webhook failure")
		}
	}
}

// publishAudit hands the audit record to the configured AuditPublisher. The
// record is the SAME marshaled bytes the HTTP delivery used (marshal once,
// scale review #17b) - what we audited is byte-for-byte what we sent. The
// production publisher is an auditqueue.Queue with a bounded buffer and a
// small drainer pool, so this returns immediately with no goroutine spawn.
// Tests and sync-mode setups can pass the raw NATS client; in that case the
// caller's goroutine takes the PublishAsync hit directly.
func (d *Dispatcher) publishAudit(j Job, record []byte) {
	if d.audit == nil {
		return
	}
	owner := j.Trigger.OwnerDid
	// Bounded by the AuditTimeout so even sync-mode setups don't deadlock if
	// the publisher wedges; queue-backed publishers reject on overflow
	// internally, observable via vt_audit_dropped_total.
	bgCtx, cancel := context.WithTimeout(context.Background(), d.cfg.AuditTimeout)
	defer cancel()
	if err := d.audit.PublishTriggerFired(bgCtx, owner, record); err != nil {
		d.log.Warn().Err(err).Str("triggerId", j.Trigger.ID).Msg("audit publish failed")
	}
}

// detach returns a context that inherits ctx's values but not its cancel.
// Used so a JetStream handler's cancellation doesn't abort the dispatcher's
// in-progress delivery + state writes.
func detach(parent context.Context) context.Context {
	return context.WithoutCancel(parent)
}

// QueueDepth returns the current queue depth. Useful for tests.
func (d *Dispatcher) QueueDepth() int {
	return len(d.queue)
}

func (d *Dispatcher) String() string {
	return fmt.Sprintf("Dispatcher(workers=%d queueDepth=%d/%d)", d.cfg.Workers, len(d.queue), cap(d.queue))
}
