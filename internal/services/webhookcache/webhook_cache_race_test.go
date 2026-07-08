package webhookcache

import (
	"sync"
	"testing"

	"github.com/DIMO-Network/vt/internal/config"
	"github.com/DIMO-Network/vt/internal/db/models"
	"github.com/DIMO-Network/vt/internal/services/triggersrepo"
)

// TestWebhookCache_InvalidateVehicleTrigger_RaceWithGetWebhooks proves the
// copy-on-write invalidation is safe against the lock-free fan-out read path.
//
// GetWebhooks returns the internal bucket slice under RLock; fanoutAndFire then
// ranges it AFTER the lock is released. Meanwhile a permission-denied fire can
// call InvalidateVehicleTrigger on the same asset. The old implementation
// compacted the bucket in place (hooks[:0] + append), rewriting the very
// backing array those readers were iterating -> a data race the -race detector
// flags. This test drives both goroutines hard on the same asset; run with
// `go test -race`.
func TestWebhookCache_InvalidateVehicleTrigger_RaceWithGetWebhooks(t *testing.T) {
	t.Parallel()

	const (
		hookCount  = 8
		iterations = 2000
		readers    = 8
	)

	asset := randAssetDID(t).String()
	key := webhookKey(triggersrepo.ServiceSignal, "vss.speed")

	build := func() map[string]map[string][]*Webhook {
		hooks := make([]*Webhook, 0, hookCount)
		for i := 0; i < hookCount; i++ {
			hooks = append(hooks, &Webhook{
				Trigger: &models.Trigger{
					ID:         triggerID(i),
					Service:    triggersrepo.ServiceSignal,
					MetricName: "vss.speed",
					Status:     triggersrepo.StatusEnabled,
				},
			})
		}
		return map[string]map[string][]*Webhook{asset: {key: hooks}}
	}

	cache := NewWebhookCache(nil, &config.Settings{})
	cache.Update(build())

	var wg sync.WaitGroup

	// Readers: mirror fanoutAndFire — grab the bucket, then range it
	// lock-free, dereferencing each *Webhook the way evalAndFire does.
	for r := 0; r < readers; r++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < iterations; i++ {
				hooks := cache.GetWebhooks(asset, triggersrepo.ServiceSignal, "vss.speed")
				for _, h := range hooks {
					if h.Trigger != nil {
						_ = h.Trigger.ID
					}
				}
			}
		}()
	}

	// Writer 1: invalidate a trigger that is NOT present. In the buggy
	// in-place version this still rewrote every element of the bucket back
	// onto the same backing array, racing every concurrent reader.
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; i < iterations; i++ {
			cache.InvalidateVehicleTrigger(asset, "does-not-exist")
		}
	}()

	// Writer 2: exercise the real copy-on-write removal path concurrently.
	// Re-seed the bucket each round so there's always a present trigger to
	// remove, keeping the allocation path hot under the readers.
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; i < iterations; i++ {
			cache.Update(build())
			cache.InvalidateVehicleTrigger(asset, triggerID(i%hookCount))
		}
	}()

	wg.Wait()
}

func triggerID(i int) string {
	return "trigger-" + string(rune('a'+i))
}
