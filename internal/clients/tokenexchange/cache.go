package tokenexchange

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/DIMO-Network/cloudevent"
	pb "github.com/DIMO-Network/token-exchange-api/pkg/grpc"
	"github.com/ethereum/go-ethereum/common"
	"github.com/patrickmn/go-cache"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// permissionChecker is the backing token-exchange call the cache fronts.
// *Client satisfies it; tests inject a fake to exercise the caching logic
// without a live gRPC server.
type permissionChecker interface {
	HasVehiclePermissions(ctx context.Context, assetDid cloudevent.ERC721DID, devLicense common.Address, permissions []string) (bool, error)
}

// Cache provides token exchange cache functionality.
type Cache struct {
	cache               *cache.Cache
	tokenExchangeClient permissionChecker
	// negativeTTL is how long a transport/unavailable error is remembered so
	// an outage doesn't become a per-eval gRPC stampede. Zero disables it.
	negativeTTL time.Duration
}

// negativeEntry is a cached transport failure. It is distinct from a cached
// bool so a look-up can tell a definitive allow/deny (bool) from a "the
// backend was unreachable, don't hammer it again yet" result. The error is
// replayed so the caller still sees a failure (and does NOT treat it as a
// deny / unsubscribe the vehicle) - we only skip the redundant gRPC.
type negativeEntry struct {
	err error
}

// New creates a new token cache instance.
func NewCache(defaultExpiration, cleanupInterval, negativeTTL time.Duration, tokenExchangeClient *Client) *Cache {
	return &Cache{
		cache:               cache.New(defaultExpiration, cleanupInterval),
		tokenExchangeClient: tokenExchangeClient,
		negativeTTL:         negativeTTL,
	}
}

// HasVehiclePermissions checks if the given developer license has privileges 1,3,4 for the vehicle.
func (c *Cache) HasVehiclePermissions(ctx context.Context, assetDid cloudevent.ERC721DID, devLicense common.Address, permissions []string) (bool, error) {
	req := pb.AccessCheckRequest{
		Asset:      assetDid.String(),
		Grantee:    devLicense.String(),
		Privileges: permissions,
	}
	cacheKey := accessRequestCacheKey(&req)

	if v, found := c.cache.Get(cacheKey); found {
		if neg, ok := v.(negativeEntry); ok {
			// Backend was down within the negative-cache window: replay the
			// failure without a new gRPC. Still an error, so the evaluator
			// treats it as transient (no fire, no unsubscribe), not a deny.
			metricsCache("negative_hit")
			return false, neg.err
		}
		metricsCache("hit")
		return v.(bool), nil
	}

	hasAccess, err := c.tokenExchangeClient.HasVehiclePermissions(ctx, assetDid, devLicense, permissions)
	if err != nil {
		wrapped := fmt.Errorf("failed to check access: %w", err)
		// Negative-cache transport/unavailable failures for a short TTL so a
		// token-exchange outage stops stampeding it (JetStream redelivery ×5).
		// Never cache a context cancellation - that's about this request's
		// lifetime, not the backend's health. A definitive deny is not an
		// error here (the client returns hasAccess=false, nil) so it is
		// cached on the success path below at the full expiration.
		if c.negativeTTL > 0 && !isContextError(ctx, err) {
			c.cache.Set(cacheKey, negativeEntry{err: wrapped}, c.negativeTTL)
			metricsCache("negative_set")
		} else {
			metricsCache("error")
		}
		return false, wrapped
	}
	c.cache.Set(cacheKey, hasAccess, 0)
	metricsCache("miss")
	return hasAccess, nil
}

// isContextError reports whether err (or the request context) is a
// cancellation / deadline, including the gRPC status equivalents. Such errors
// are never negative-cached.
func isContextError(ctx context.Context, err error) bool {
	if ctx.Err() != nil {
		return true
	}
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return true
	}
	switch status.Code(err) {
	case codes.Canceled, codes.DeadlineExceeded:
		return true
	default:
		return false
	}
}

// accessRequestCacheKey creates a key for the access request.
// Warning: this only works for request without events.
func accessRequestCacheKey(request *pb.AccessCheckRequest) string {
	slices.Sort(request.Privileges)
	return request.GetAsset() + ":" + request.GetGrantee() + ":" + strings.Join(request.GetPrivileges(), ",")
}
