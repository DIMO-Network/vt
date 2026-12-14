package auditqueue

import (
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

// Audit queue observability. dropped_total is the key SLO indicator -
// dropped audit records are billing miscounts. A non-zero rate means the
// queue is undersized relative to fire volume or the audit publisher is
// stalled.
var (
	queueDepth = promauto.NewGauge(prometheus.GaugeOpts{
		Namespace: "vt",
		Subsystem: "audit",
		Name:      "queue_depth",
		Help:      "Current number of audit records waiting in the queue.",
	})

	droppedTotal = promauto.NewCounter(prometheus.CounterOpts{
		Namespace: "vt",
		Subsystem: "audit",
		Name:      "dropped_total",
		Help:      "Number of audit records dropped because the queue was full. Each drop is a billing miscount; alarm on this.",
	})

	publishedTotal = promauto.NewCounter(prometheus.CounterOpts{
		Namespace: "vt",
		Subsystem: "audit",
		Name:      "published_total",
		Help:      "Number of audit records ACKED by the JetStream server. Counts server-side persistence, not client-side enqueues.",
	})

	failedTotal = promauto.NewCounter(prometheus.CounterOpts{
		Namespace: "vt",
		Subsystem: "audit",
		Name:      "publish_failed_total",
		Help:      "Number of audit records the JetStream server did not ack (publish NACK or ack timeout). Each is a billing record whose persistence is unconfirmed; alarm on this alongside dropped_total.",
	})

	errorTotal = promauto.NewCounter(prometheus.CounterOpts{
		Namespace: "vt",
		Subsystem: "audit",
		Name:      "publish_errors_total",
		Help:      "Number of audit publish attempts that returned an error from PublishTriggerFired.",
	})

	publishBlocked = promauto.NewHistogram(prometheus.HistogramOpts{
		Namespace: "vt",
		Subsystem: "audit",
		Name:      "publish_blocked_seconds",
		Help:      "Time the audit publisher's call to PublishTriggerFired spent blocked. High values mean JetStream-side back-pressure is now upstream of our queue (max_pending exhausted).",
		Buckets:   []float64{0.001, 0.005, 0.01, 0.025, 0.1, 0.5, 1, 5},
	})
)
