package access

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"testing"
	"time"

	"github.com/DIMO-Network/did-directory/pkg/delegation"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const (
	owner   = "did:dimo:owner"
	vehicle = "did:dimo:vehicle"
)

// fakeAuthorizer answers with a fixed coverage or error and counts the asks.
type fakeAuthorizer struct {
	cov   *delegation.Coverage
	err   error
	calls int
	seen  []string
}

func (f *fakeAuthorizer) Authorize(_ context.Context, caller, veh string, abilities []string) (*delegation.Coverage, error) {
	f.calls++
	f.seen = append([]string{caller, veh}, abilities...)
	return f.cov, f.err
}

func at(s string) time.Time {
	t, err := time.Parse(time.RFC3339, s)
	if err != nil {
		panic(err)
	}
	return t
}

func span(from, to string) delegation.Set {
	var f, t *time.Time
	if from != "" {
		v := at(from)
		f = &v
	}
	if to != "" {
		v := at(to)
		t = &v
	}
	return delegation.Span(f, t)
}

func TestCheckReadsTheWindowAtTheDataTimestamp(t *testing.T) {
	t.Parallel()
	abilities := []string{"telemetry:read", "location:precise"}
	// Telemetry for all of June and after; location for June only.
	auth := &fakeAuthorizer{cov: &delegation.Coverage{
		Vehicle: vehicle,
		Historical: map[string]delegation.Set{
			"telemetry:read":   span("2026-06-01T00:00:00Z", ""),
			"location:precise": span("2026-06-01T00:00:00Z", "2026-07-01T00:00:00Z"),
		},
	}}
	c := NewChecker(auth, Config{})

	for _, tc := range []struct {
		name      string
		abilities []string
		when      string
		want      Decision
	}{
		{"inside both windows", abilities, "2026-06-15T12:00:00Z", Allowed},
		{"before the grant began", abilities, "2026-05-31T23:59:59Z", Outside},
		{"after the location window closed", abilities, "2026-07-01T00:00:00Z", Outside},
		{"telemetry alone is still open then", []string{"telemetry:read"}, "2026-07-01T00:00:00Z", Allowed},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := c.Check(context.Background(), owner, vehicle, tc.abilities, at(tc.when))
			require.NoError(t, err)
			assert.Equal(t, tc.want, got)
		})
	}
}

func TestCheckAbilityTheCoverageDoesNotCarry(t *testing.T) {
	t.Parallel()
	auth := &fakeAuthorizer{cov: &delegation.Coverage{
		Historical: map[string]delegation.Set{"telemetry:read": delegation.All()},
	}}
	c := NewChecker(auth, Config{})
	got, err := c.Check(context.Background(), owner, vehicle, []string{"telemetry:read", "location:precise"}, time.Now())
	require.NoError(t, err)
	assert.Equal(t, Outside, got, "a coverage with no set for an ability covers no time of it")
}

func TestCheckRefusals(t *testing.T) {
	t.Parallel()
	for code, want := range map[string]Decision{
		"not_covered":    Denied,
		"revoked":        Denied,
		"deleted":        Denied,
		"exclusive_hold": Outside,
	} {
		t.Run(code, func(t *testing.T) {
			auth := &fakeAuthorizer{err: &Refusal{Code: code, Message: "no"}}
			c := NewChecker(auth, Config{})
			got, err := c.Check(context.Background(), owner, vehicle, []string{"telemetry:read"}, time.Now())
			require.NoError(t, err, "a refusal is an answer, not a failure")
			assert.Equal(t, want, got)
		})
	}
}

func TestCheckReusesAnAnswer(t *testing.T) {
	t.Parallel()
	auth := &fakeAuthorizer{cov: &delegation.Coverage{
		Historical: map[string]delegation.Set{"telemetry:read": delegation.All(), "location:precise": delegation.All()},
	}}
	c := NewChecker(auth, Config{})
	ctx := context.Background()

	for range 3 {
		got, err := c.Check(ctx, owner, vehicle, []string{"telemetry:read", "location:precise"}, time.Now())
		require.NoError(t, err)
		assert.Equal(t, Allowed, got)
	}
	assert.Equal(t, 1, auth.calls)

	// The same abilities in another order are the same question.
	_, err := c.Check(ctx, owner, vehicle, []string{"location:precise", "telemetry:read"}, time.Now())
	require.NoError(t, err)
	assert.Equal(t, 1, auth.calls)

	// Another vehicle is not.
	_, err = c.Check(ctx, owner, "did:dimo:other", []string{"telemetry:read", "location:precise"}, time.Now())
	require.NoError(t, err)
	assert.Equal(t, 2, auth.calls)
}

func TestCheckLeavesTheAbilitiesInOrder(t *testing.T) {
	t.Parallel()
	// The evaluator passes one shared slice per signal definition to many
	// goroutines, so the cache key must not be made by sorting it in place.
	abilities := []string{"telemetry:read", "location:precise"}
	auth := &fakeAuthorizer{cov: &delegation.Coverage{}}
	c := NewChecker(auth, Config{})
	_, err := c.Check(context.Background(), owner, vehicle, abilities, time.Now())
	require.NoError(t, err)
	assert.Equal(t, []string{"telemetry:read", "location:precise"}, abilities)
	assert.Equal(t, []string{owner, vehicle, "telemetry:read", "location:precise"}, auth.seen)
}

func TestCheckAnswersExpire(t *testing.T) {
	t.Parallel()
	auth := &fakeAuthorizer{err: &Refusal{Code: "not_covered"}}
	c := NewChecker(auth, Config{GrantTTL: time.Hour, RefusalTTL: 20 * time.Millisecond})
	ctx := context.Background()
	abilities := []string{"telemetry:read"}

	got, err := c.Check(ctx, owner, vehicle, abilities, time.Now())
	require.NoError(t, err)
	assert.Equal(t, Denied, got)

	// The grant is made; the refusal is still remembered.
	auth.err = nil
	auth.cov = &delegation.Coverage{Historical: map[string]delegation.Set{"telemetry:read": delegation.All()}}
	got, err = c.Check(ctx, owner, vehicle, abilities, time.Now())
	require.NoError(t, err)
	assert.Equal(t, Denied, got)

	require.Eventually(t, func() bool {
		got, err := c.Check(ctx, owner, vehicle, abilities, time.Now())
		return err == nil && got == Allowed
	}, time.Second, 5*time.Millisecond, "the new grant is seen once the refusal expires")
}

func TestCheckFailureIsNeverADenial(t *testing.T) {
	t.Parallel()
	down := fmt.Errorf("%w: org host: connection refused", ErrUnavailable)
	auth := &fakeAuthorizer{err: down}
	c := NewChecker(auth, Config{ErrorTTL: time.Hour})
	ctx := context.Background()

	_, err := c.Check(ctx, owner, vehicle, []string{"telemetry:read"}, time.Now())
	require.ErrorIs(t, err, ErrUnavailable)

	// Replayed without asking again, and still as a failure.
	_, err = c.Check(ctx, owner, vehicle, []string{"telemetry:read"}, time.Now())
	require.ErrorIs(t, err, ErrUnavailable)
	assert.Equal(t, 1, auth.calls)
}

func TestCheckFailureCacheOff(t *testing.T) {
	t.Parallel()
	auth := &fakeAuthorizer{err: fmt.Errorf("%w: down", ErrUnavailable)}
	c := NewChecker(auth, Config{ErrorTTL: -1})
	for range 2 {
		_, err := c.Check(context.Background(), owner, vehicle, []string{"telemetry:read"}, time.Now())
		require.Error(t, err)
	}
	assert.Equal(t, 2, auth.calls)
}

func TestCheckCancelledRequestIsNotRemembered(t *testing.T) {
	t.Parallel()
	auth := &fakeAuthorizer{err: fmt.Errorf("%w: org host: %w", ErrUnavailable, context.Canceled)}
	c := NewChecker(auth, Config{ErrorTTL: time.Hour})

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_, err := c.Check(ctx, owner, vehicle, []string{"telemetry:read"}, time.Now())
	require.Error(t, err)

	// The next request asks again and gets the real answer.
	auth.err = nil
	auth.cov = &delegation.Coverage{Historical: map[string]delegation.Set{"telemetry:read": delegation.All()}}
	got, err := c.Check(context.Background(), owner, vehicle, []string{"telemetry:read"}, time.Now())
	require.NoError(t, err)
	assert.Equal(t, Allowed, got)
	assert.Equal(t, 2, auth.calls)
}

func TestDecideLiveAbility(t *testing.T) {
	t.Parallel()
	cov := &delegation.Coverage{Live: []string{"stream:live"}}
	assert.Equal(t, Allowed, decide(cov, []string{"stream:live"}, time.Now()))
	assert.Equal(t, Outside, decide(cov, []string{"command:unlock"}, time.Now()))
}

func TestCacheKey(t *testing.T) {
	t.Parallel()
	a := cacheKey("o", "v", []string{"b", "a"})
	b := cacheKey("o", "v", []string{"a", "b"})
	assert.Equal(t, a, b)
	assert.NotEqual(t, a, cacheKey("o", "v2", []string{"a", "b"}))
	assert.NotEqual(t, a, cacheKey("o2", "v", []string{"a", "b"}))
	assert.False(t, slices.Contains([]string{cacheKey("ov", "", nil)}, cacheKey("o", "v", nil)), "owner and vehicle do not run together")
}

func TestRefusalIsAnError(t *testing.T) {
	t.Parallel()
	var r *Refusal
	err := error(&Refusal{Code: "not_covered", Message: "no grant covers it"})
	require.True(t, errors.As(err, &r))
	assert.Contains(t, err.Error(), "not_covered")
	assert.False(t, errors.Is(err, ErrUnavailable))
}
