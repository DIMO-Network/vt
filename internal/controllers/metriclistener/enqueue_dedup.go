package metriclistener

import "sync"

// defaultEnqueueDedupSize bounds the redelivery-dedup mark set. Only fanouts
// that end in a backpressure NAK write marks (adversarial review F3 - an
// ACK'd message never redelivers, so its marks would never be read), so the
// working set is NAK'd traffic only: 64k slots ÷ the 30s BackpressureNakDelay
// sustains ~2.1k BACKPRESSURED enqueues/s before FIFO eviction outpaces the
// redelivery window - and sustained backpressure at that rate means the
// dispatch queue itself is the bottleneck to fix. Memory ceiling: at 64k
// entries × ~64 bytes the set tops out around 4 MiB. Overflow evicts the
// oldest marks, whose messages have almost certainly already been
// redelivered or DLQ'd; a miss is a harmless duplicate enqueue.
const defaultEnqueueDedupSize = 64 * 1024

// enqueueKey identifies one webhook enqueue for one sample of one specific
// stream message: the JetStream stream sequence is stable across redeliveries
// of the same message and never reused within a stream, and sample is the
// signal's or event's index in the message (UnpackSignals/UnpackEvents keep
// payload order), so (stream, seq, sample, trigger) marks exactly "this
// webhook was already handed to the dispatcher for this sample of this
// message." Without sample, a message carrying two samples of one metric
// could let one sample's mark skip a sibling sample that never enqueued.
type enqueueKey struct {
	stream    string
	seq       uint64
	sample    int
	triggerID string
}

// enqueueDedup is a bounded, FIFO-evicting mark set recording which webhooks
// were successfully ENQUEUED for a stream message whose fanout ended in a
// backpressure NAK, so the redelivery skips the siblings that already made
// it through instead of re-feeding the full dispatch queue (scale review
// #6). Fully-ACK'd fanouts never touch the set (adversarial review F3).
//
// In-process only, by design: a redelivery may land on another pod whose set
// has no marks — the miss is a harmless duplicate enqueue, deduped by the
// receiver via the deterministic webhook ID (sha256(triggerID|sourceID)).
// Sharing the set across replicas (KV) would put a raft write on every
// enqueue, which is the exact per-fire KV cost this review is trimming.
type enqueueDedup struct {
	mu   sync.Mutex
	set  map[enqueueKey]struct{}
	ring []enqueueKey // insertion-ordered slots; wraps at max
	next int          // oldest slot once the ring is full
	max  int
}

// newEnqueueDedup builds a mark set holding at most max entries. max < 1
// falls back to defaultEnqueueDedupSize.
func newEnqueueDedup(max int) *enqueueDedup {
	if max < 1 {
		max = defaultEnqueueDedupSize
	}
	return &enqueueDedup{
		set: make(map[enqueueKey]struct{}, max),
		max: max,
	}
}

// Add marks k, evicting the oldest mark when the set is at capacity.
// Re-adding an existing key is a no-op (it does NOT refresh recency — marks
// are one-shot within a redelivery window, so FIFO is enough).
func (d *enqueueDedup) Add(k enqueueKey) {
	if d == nil {
		return
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	if _, ok := d.set[k]; ok {
		return
	}
	if len(d.ring) < d.max {
		d.ring = append(d.ring, k)
	} else {
		delete(d.set, d.ring[d.next])
		d.ring[d.next] = k
		d.next = (d.next + 1) % d.max
	}
	d.set[k] = struct{}{}
}

// Contains reports whether k is currently marked. Nil-safe: a listener built
// without a dedup set (tests) behaves as if nothing was ever marked.
func (d *enqueueDedup) Contains(k enqueueKey) bool {
	if d == nil {
		return false
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	_, ok := d.set[k]
	return ok
}
