package webhookdispatcher

import (
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

// Dispatcher instrumentation. queueDepth is a gauge so dashboards can show
// in-flight pressure; queueFull tracks the rate at which Enqueue rejects
// (the backpressure signal that the caller surfaces by naking the message).
// deliveryTotal + deliveryLatency cover the actual HTTP dispatch outcome.
var (
	queueDepth = promauto.NewGauge(prometheus.GaugeOpts{
		Namespace: "vt",
		Subsystem: "dispatcher",
		Name:      "queue_depth",
		Help:      "Current number of jobs waiting in the dispatcher queue.",
	})

	queueFull = promauto.NewCounter(prometheus.CounterOpts{
		Namespace: "vt",
		Subsystem: "dispatcher",
		Name:      "queue_full_total",
		Help:      "Number of Enqueue rejections due to a full queue. Each rejection naks the inbound JetStream message.",
	})

	deliveryTotal = promauto.NewCounterVec(prometheus.CounterOpts{
		Namespace: "vt",
		Subsystem: "dispatcher",
		Name:      "delivery_total",
		Help:      "Webhook delivery outcomes from the dispatcher path (ok|error).",
	}, []string{"outcome"})

	deliveryLatency = promauto.NewHistogramVec(prometheus.HistogramOpts{
		Namespace: "vt",
		Subsystem: "dispatcher",
		Name:      "delivery_latency_seconds",
		Help:      "Wall clock from dispatcher job start to receiver response.",
		Buckets:   []float64{0.005, 0.025, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30},
	}, []string{"outcome"})

	retryTotal = promauto.NewCounter(prometheus.CounterOpts{
		Namespace: "vt",
		Subsystem: "dispatcher",
		Name:      "retry_total",
		Help:      "Number of in-worker retry attempts (does not count the first attempt). High rates indicate flaky receivers.",
	})

	circuitOpen = promauto.NewCounter(prometheus.CounterOpts{
		Namespace: "vt",
		Subsystem: "dispatcher",
		Name:      "circuit_open_total",
		Help:      "Number of sends skipped fast because the per-host circuit breaker was open. A dead receiver stops parking workers once it trips.",
	})

	// rateLimitedTotal is the third delivery outcome (adversarial review F1):
	// the receiver answered 429, so the fire was shed at its request - neither
	// a success nor a failure, and deliberately NOT counted toward the
	// trigger's FailureCount or the per-host breaker.
	rateLimitedTotal = promauto.NewCounter(prometheus.CounterOpts{
		Namespace: "vt",
		Subsystem: "webhook",
		Name:      "rate_limited_total",
		Help:      "Number of webhook fires dropped because the receiver responded 429. A receiver-requested shed: not a delivery failure, not counted toward trigger auto-disable.",
	})
)
