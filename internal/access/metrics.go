package access

import (
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

// The hit rate of this cache is the biggest lever on evaluation latency: a
// miss is a round trip to the org host, a hit is a map lookup.
var cacheTotal = promauto.NewCounterVec(prometheus.CounterOpts{
	Namespace: "vt",
	Subsystem: "access",
	Name:      "cache_total",
	Help:      "Authorization cache outcomes. hit = answered from the cache, miss = the org host answered (a grant or a refusal) and the answer was cached, error = no answer and nothing cached, negative_set = no answer and the failure was cached, negative_hit = a cached failure replayed without asking.",
}, []string{"outcome"})

func countCache(outcome string) {
	cacheTotal.WithLabelValues(outcome).Inc()
}
