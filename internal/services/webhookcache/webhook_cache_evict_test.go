package webhookcache

import (
	"context"
	"testing"

	"github.com/DIMO-Network/vt/internal/config"
	"github.com/DIMO-Network/vt/internal/db/models"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"
)

// TestBuildCompiledIndex_EvictsOnStableRefresh pins the scale-review #18 fix:
// the compiled-program eviction sweep must run on EVERY refresh, not only when
// something new needs compiling. A trigger that loses its last subscriber
// without a CRUD broadcast (e.g. the permission-denied DeleteVehicleSubscription
// path) otherwise keeps its *Trigger + decrypted signing secret + cel.Program
// resident until some future refresh happens to need a compile.
func TestBuildCompiledIndex_EvictsOnStableRefresh(t *testing.T) {
	t.Parallel()
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()
	mockRepo := NewMockRepository(ctrl)
	cache := NewWebhookCache(mockRepo, &config.Settings{})

	// Two compiled entries: "live" still has subscribers, "stale" lost its
	// last one. The refresh's subscription set contains only "live", so
	// nothing is missing -> no compile happens -> the sweep must still run.
	cache.compiled["live"] = &Webhook{Trigger: &models.Trigger{ID: "live"}}
	cache.compiled["stale"] = &Webhook{Trigger: &models.Trigger{ID: "stale"}}

	out, reused := cache.buildCompiledIndex(context.Background(), map[string]struct{}{"live": {}})
	require.Len(t, out, 1)
	assert.Equal(t, 1, reused)

	cache.mu.RLock()
	defer cache.mu.RUnlock()
	assert.NotContains(t, cache.compiled, "stale",
		"a stable-config refresh (nothing to compile) must still evict triggers with no remaining subscribers")
	assert.Contains(t, cache.compiled, "live")
}
