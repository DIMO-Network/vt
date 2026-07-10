// Package auditqueue is a bounded-buffer fire-and-forget queue in front of
// the trigger-fired audit stream. The dispatcher spawns one goroutine per
// fire to call PublishAsync; at 30k fires/sec with a 5s detached context
// that's tens of thousands of goroutines wedged on a slow audit broker.
// This package collapses those goroutines into a single fixed-size queue
// with a tiny drainer pool, trading "audit always sent" for "service never
// stalls when audit is slow." Audit loss is observable via dropped_total
// (buffer overflow) and publish_failed_total (server did not ack).
package auditqueue

import (
	"context"
	"sync"
	"time"

	"github.com/nats-io/nats.go/jetstream"
	"github.com/rs/zerolog"
)

// Publisher is the minimal contract the queue needs from the NATS client.
// The async publish returns the JetStream ack future so the drainer can
// await server-side persistence: counting enqueues instead of acks made
// persist failures (no quorum, stream at MaxBytes DiscardOld) invisible and
// published_total an overcount - silent billing loss (scale review #7).
type Publisher interface {
	PublishTriggerFiredAsync(ctx context.Context, owner string, record []byte) (jetstream.PubAckFuture, error)
}

// Entry is one queued audit publish. The dispatcher hands us already-
// marshaled bodies because re-marshaling under a queue lock would amplify
// the back-pressure risk.
type Entry struct {
	Owner  string
	Record []byte
}

// Config tunes the queue.
type Config struct {
	// Workers is the number of drainer goroutines reading from the buffer.
	// Each worker publishes a batch of up to publishBatchSize records
	// pipelined, then awaits their server acks (~1 broker RTT per batch), so
	// throughput is roughly Workers * publishBatchSize / RTT - far above any
	// realistic fire rate at the defaults.
	Workers int
	// Buffer is the channel size. Set comfortably above expected steady-
	// state fire rate * publish RTT.
	Buffer int
	// PublishTimeout caps one batch publish + ack await. Records whose ack
	// hasn't arrived by then count as failed (persistence unconfirmed).
	PublishTimeout time.Duration
}

// publishBatchSize is how many buffered records one drainer pipelines into
// PublishAsync before awaiting their acks. Batching keeps ack-awaiting from
// serializing throughput to one broker RTT per record while still bounding
// how much the worker has in flight.
const publishBatchSize = 64

// Queue is a bounded buffer of audit publishes drained by a small pool.
type Queue struct {
	cfg       Config
	publisher Publisher
	log       zerolog.Logger
	ch        chan Entry
	wg        sync.WaitGroup
	stop      chan struct{}
	once      sync.Once
}

// New builds a queue. Caller must invoke Run to start the drainer pool.
func New(cfg Config, p Publisher, log zerolog.Logger) *Queue {
	if cfg.Workers < 1 {
		cfg.Workers = 2
	}
	if cfg.Buffer < 1 {
		cfg.Buffer = 1024
	}
	if cfg.PublishTimeout <= 0 {
		// Covers publish enqueue + server ack for a whole batch. 10s is
		// generous for a healthy cluster; a stalled broker fails the batch
		// into failed_total instead of wedging the drainer forever.
		cfg.PublishTimeout = 10 * time.Second
	}
	return &Queue{
		cfg:       cfg,
		publisher: p,
		log:       log,
		ch:        make(chan Entry, cfg.Buffer),
		stop:      make(chan struct{}),
	}
}

// Submit queues an entry. Non-blocking: if the buffer is full the entry is
// dropped and dropped_total ticks. Returns true on accept, false on drop.
func (q *Queue) Submit(e Entry) bool {
	select {
	case q.ch <- e:
		queueDepth.Set(float64(len(q.ch)))
		return true
	default:
		droppedTotal.Inc()
		return false
	}
}

// PublishTriggerFired adapts the queue to the webhookdispatcher.AuditPublisher
// interface. Returns nil even on drop: a full audit queue is a known,
// metric-tracked failure mode, not an error the dispatcher should propagate
// back to the JetStream handler.
func (q *Queue) PublishTriggerFired(_ context.Context, owner string, record []byte) error {
	q.Submit(Entry{Owner: owner, Record: record})
	return nil
}

// Run starts the drainer pool. Returns when ctx cancels and the buffer
// drains (best-effort within a 5s grace window).
func (q *Queue) Run(ctx context.Context) error {
	for i := 0; i < q.cfg.Workers; i++ {
		q.wg.Add(1)
		go q.drain(i)
	}
	<-ctx.Done()
	q.once.Do(func() { close(q.stop) })
	q.wg.Wait()
	return nil
}

func (q *Queue) drain(id int) {
	defer q.wg.Done()
	log := q.log.With().Int("worker", id).Logger()
	for {
		select {
		case <-q.stop:
			// Graceful shutdown: flush buffered entries before exiting so
			// audit records already enqueued aren't dropped. The dispatcher
			// drains before us (see the main shutdown sequence), so its final
			// audit Submits land in this buffer in time to be flushed here.
			for {
				select {
				case e, ok := <-q.ch:
					if !ok {
						return
					}
					q.publishBatch(&log, q.collectBatch(e))
				default:
					return
				}
			}
		case e, ok := <-q.ch:
			if !ok {
				return
			}
			q.publishBatch(&log, q.collectBatch(e))
		}
	}
}

// collectBatch greedily drains up to publishBatchSize-1 more buffered entries
// behind the first one, without blocking. Under load a worker publishes a
// full pipelined batch per ack round-trip; when idle it degrades to
// batch-of-one with no added latency.
func (q *Queue) collectBatch(first Entry) []Entry {
	batch := append(make([]Entry, 0, publishBatchSize), first)
	for len(batch) < publishBatchSize {
		select {
		case e, ok := <-q.ch:
			if !ok {
				return batch
			}
			batch = append(batch, e)
		default:
			return batch
		}
	}
	return batch
}

// publishBatch pipelines the batch into PublishAsync, then awaits every ack.
// published_total counts ONLY server-acked records; a NACK or an ack that
// doesn't arrive within PublishTimeout counts into failed_total - both are
// unconfirmed billing records and must be visible (scale review #7).
func (q *Queue) publishBatch(log *zerolog.Logger, batch []Entry) {
	queueDepth.Set(float64(len(q.ch)))
	pubCtx, cancel := context.WithTimeout(context.Background(), q.cfg.PublishTimeout)
	defer cancel()

	// Phase 1: enqueue all publishes. The client's async-pending ceiling
	// (NATS_PUBLISH_ASYNC_MAX_PENDING) is the in-flight guard; a stall there
	// surfaces as blocked time on this call, observable via
	// publish_blocked_seconds.
	futures := make([]jetstream.PubAckFuture, 0, len(batch))
	for i := range batch {
		started := time.Now()
		future, err := q.publisher.PublishTriggerFiredAsync(pubCtx, batch[i].Owner, batch[i].Record)
		publishBlocked.Observe(time.Since(started).Seconds())
		if err != nil {
			errorTotal.Inc()
			log.Warn().Err(err).Str("owner", batch[i].Owner).Msg("audit publish failed")
			continue
		}
		futures = append(futures, future)
	}

	// Phase 2: await the server verdict for each record. Acks for a batch
	// arrive concurrently, so this costs ~1 broker RTT total, not per record.
	for _, future := range futures {
		select {
		case <-future.Ok():
			publishedTotal.Inc()
		case err := <-future.Err():
			failedTotal.Inc()
			log.Warn().Err(err).Msg("audit publish not acked (record not persisted)")
		case <-pubCtx.Done():
			failedTotal.Inc()
			log.Warn().Err(pubCtx.Err()).Msg("audit publish ack timeout (persistence unconfirmed)")
		}
	}
}
