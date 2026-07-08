package tokenexchange

import (
	"context"
	"errors"
	"math/big"
	"testing"
	"time"

	"github.com/DIMO-Network/cloudevent"
	"github.com/ethereum/go-ethereum/common"
	"github.com/patrickmn/go-cache"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type fakeChecker struct {
	calls   int
	result  bool
	err     error
	errOnce bool // when true, only the first call errors, later calls succeed
}

func (f *fakeChecker) HasVehiclePermissions(context.Context, cloudevent.ERC721DID, common.Address, []string) (bool, error) {
	f.calls++
	if f.err != nil && (!f.errOnce || f.calls == 1) {
		return false, f.err
	}
	return f.result, nil
}

func newTestCache(checker permissionChecker, negativeTTL time.Duration) *Cache {
	return &Cache{
		cache:               cache.New(time.Minute, time.Minute),
		tokenExchangeClient: checker,
		negativeTTL:         negativeTTL,
	}
}

func testDID() cloudevent.ERC721DID {
	return cloudevent.ERC721DID{
		ChainID:         137,
		ContractAddress: common.HexToAddress("0xbA5738a18d83D41847dfFbDC6101d37C69c9B0cF"),
		TokenID:         big.NewInt(42),
	}
}

func TestCache_NegativeCachesTransportError(t *testing.T) {
	t.Parallel()

	fake := &fakeChecker{err: status.Error(codes.Unavailable, "backend down")}
	c := newTestCache(fake, 3*time.Second)

	ctx := context.Background()
	did := testDID()
	dev := common.HexToAddress("0x1234")
	perms := []string{"privilege:GetNonLocationHistory"}

	// First call hits the backend and fails.
	ok, err := c.HasVehiclePermissions(ctx, did, dev, perms)
	require.Error(t, err)
	assert.False(t, ok)
	assert.Equal(t, 1, fake.calls)

	// Subsequent calls within the TTL are served from the negative cache: the
	// backend is NOT called again, and the caller still sees an error (so it
	// treats the result as transient, not a deny).
	for i := 0; i < 5; i++ {
		ok, err = c.HasVehiclePermissions(ctx, did, dev, perms)
		require.Error(t, err)
		assert.False(t, ok)
	}
	assert.Equal(t, 1, fake.calls, "negative cache must prevent the gRPC stampede")
}

func TestCache_NegativeCacheExpiresAndRecovers(t *testing.T) {
	t.Parallel()

	fake := &fakeChecker{err: status.Error(codes.Unavailable, "blip"), errOnce: true, result: true}
	c := newTestCache(fake, 20*time.Millisecond)

	ctx := context.Background()
	did := testDID()
	dev := common.HexToAddress("0x1234")
	perms := []string{"privilege:GetNonLocationHistory"}

	_, err := c.HasVehiclePermissions(ctx, did, dev, perms)
	require.Error(t, err)
	assert.Equal(t, 1, fake.calls)

	// After the negative TTL lapses the backend is retried and, now healthy,
	// the allow is cached at the full expiration.
	require.Eventually(t, func() bool {
		ok, err := c.HasVehiclePermissions(ctx, did, dev, perms)
		return err == nil && ok
	}, time.Second, 5*time.Millisecond)
	assert.Equal(t, 2, fake.calls)
}

func TestCache_DoesNotNegativeCacheContextCancellation(t *testing.T) {
	t.Parallel()

	fake := &fakeChecker{err: status.Error(codes.Canceled, "canceled")}
	c := newTestCache(fake, 3*time.Second)

	canceled, cancel := context.WithCancel(context.Background())
	cancel()
	did := testDID()
	dev := common.HexToAddress("0x1234")
	perms := []string{"privilege:GetNonLocationHistory"}

	_, err := c.HasVehiclePermissions(canceled, did, dev, perms)
	require.Error(t, err)
	assert.Equal(t, 1, fake.calls)

	// A cancellation must not poison the cache: a fresh (non-cancelled) call
	// hits the backend again rather than replaying the cancellation.
	_, err = c.HasVehiclePermissions(context.Background(), did, dev, perms)
	require.Error(t, err)
	assert.Equal(t, 2, fake.calls, "context cancellation must not be negative-cached")
}

func TestCache_DefinitiveDenyIsCachedNotStampeded(t *testing.T) {
	t.Parallel()

	// A definitive deny surfaces as (false, nil) from the client, so it is
	// cached on the success path at the full expiration - one backend call.
	fake := &fakeChecker{result: false, err: nil}
	c := newTestCache(fake, 3*time.Second)

	ctx := context.Background()
	did := testDID()
	dev := common.HexToAddress("0x1234")
	perms := []string{"privilege:GetNonLocationHistory"}

	for i := 0; i < 4; i++ {
		ok, err := c.HasVehiclePermissions(ctx, did, dev, perms)
		require.NoError(t, err)
		assert.False(t, ok)
	}
	assert.Equal(t, 1, fake.calls)
}

func TestCache_NegativeCacheDisabledWhenTTLZero(t *testing.T) {
	t.Parallel()

	fake := &fakeChecker{err: errors.New("boom")}
	c := newTestCache(fake, 0)

	ctx := context.Background()
	did := testDID()
	dev := common.HexToAddress("0x1234")
	perms := []string{"privilege:GetNonLocationHistory"}

	for i := 0; i < 3; i++ {
		_, err := c.HasVehiclePermissions(ctx, did, dev, perms)
		require.Error(t, err)
	}
	assert.Equal(t, 3, fake.calls, "TTL=0 disables negative caching")
}
