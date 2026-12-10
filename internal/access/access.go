// Package access answers whether a webhook's owner may be sent a vehicle's
// data: the question vt asks before it subscribes a vehicle and before every
// delivery.
//
// The org host decides. vt asks its POST /authorize, as its own DID, whether
// any grant gives the owner the abilities over the vehicle, and gets back the
// coverage: for each ability, the times of data the owner may read. A reading
// is the owner's to receive when its own timestamp falls inside those times,
// which is the rule dq applies to a query.
package access

import (
	"context"
	"errors"
	"slices"
	"strings"
	"time"

	"github.com/DIMO-Network/did-directory/pkg/delegation"
	"github.com/patrickmn/go-cache"
)

// Decision is the answer to one check.
type Decision int

const (
	// Denied: no grant gives the owner these abilities over the vehicle.
	Denied Decision = iota
	// Outside: the owner holds a grant, but not for this moment. The data is
	// timestamped outside the times the grant covers, or somebody else holds
	// the vehicle exclusively for now. The grant may cover later data.
	Outside
	// Allowed: the owner may be sent data timestamped at the time asked about.
	Allowed
)

func (d Decision) String() string {
	switch d {
	case Allowed:
		return "allowed"
	case Outside:
		return "outside"
	default:
		return "denied"
	}
}

// ErrUnavailable is wrapped by every error that means the org host gave no
// answer: it could not be reached, vt could not sign in, or the host refused
// vt itself. It says nothing about the owner, so a caller must not treat it
// as a denial.
var ErrUnavailable = errors.New("authorization unavailable")

// Refusal is the org host declining: no grant covers what was asked.
type Refusal struct {
	// Code is the host's reason, such as not_covered or exclusive_hold.
	Code    string
	Message string
}

func (r *Refusal) Error() string {
	return "not authorized: " + r.Message + " (" + r.Code + ")"
}

// codeExclusiveHold is the refusal for a vehicle somebody else holds
// exclusively for now, as a renter does for the length of a rental.
const codeExclusiveHold = "exclusive_hold"

// Authorizer finds what caller may do with vehicle. It returns the coverage
// of the grant that gives caller every one of abilities, a *Refusal when no
// grant does, or an error wrapping ErrUnavailable.
type Authorizer interface {
	Authorize(ctx context.Context, caller, vehicle string, abilities []string) (*delegation.Coverage, error)
}

// Defaults for Config. A grant answer is reused for a minute and a refusal
// for ten seconds, as din reuses them for a source's writes.
const (
	DefaultGrantTTL   = time.Minute
	DefaultRefusalTTL = 10 * time.Second
	DefaultErrorTTL   = 3 * time.Second
)

// Config says how long the Checker reuses each kind of answer.
type Config struct {
	// GrantTTL is how long a coverage is reused for one (owner, vehicle,
	// abilities). It is the bound on how late a revocation takes effect.
	GrantTTL time.Duration
	// RefusalTTL is the same for a refusal: how long a new grant can take to
	// be noticed.
	RefusalTTL time.Duration
	// ErrorTTL is how long a failure to get an answer is replayed without
	// asking again, so an org host outage is not met with a request per
	// evaluation. Negative disables it.
	ErrorTTL time.Duration
}

// Checker asks an Authorizer and remembers its answers.
type Checker struct {
	authorizer Authorizer
	cfg        Config
	cache      *cache.Cache
}

// NewChecker builds a Checker over a. Zero TTLs take the defaults.
func NewChecker(a Authorizer, cfg Config) *Checker {
	if cfg.GrantTTL <= 0 {
		cfg.GrantTTL = DefaultGrantTTL
	}
	if cfg.RefusalTTL <= 0 {
		cfg.RefusalTTL = DefaultRefusalTTL
	}
	if cfg.ErrorTTL == 0 {
		cfg.ErrorTTL = DefaultErrorTTL
	}
	return &Checker{
		authorizer: a,
		cfg:        cfg,
		cache:      cache.New(cfg.GrantTTL, max(cfg.GrantTTL, time.Minute)),
	}
}

// failure is a remembered failure to get an answer. It is replayed as an
// error, never as a denial.
type failure struct{ err error }

// Check reports whether owner may be sent vehicle's data timestamped at,
// which takes every one of abilities. An error means there was no answer;
// it is never a denial.
func (c *Checker) Check(ctx context.Context, owner, vehicle string, abilities []string, at time.Time) (Decision, error) {
	key := cacheKey(owner, vehicle, abilities)
	if v, ok := c.cache.Get(key); ok {
		switch v := v.(type) {
		case failure:
			countCache("negative_hit")
			return Denied, v.err
		case *Refusal:
			countCache("hit")
			return refused(v), nil
		case *delegation.Coverage:
			countCache("hit")
			return decide(v, abilities, at), nil
		}
	}

	cov, err := c.authorizer.Authorize(ctx, owner, vehicle, abilities)
	var refusal *Refusal
	switch {
	case err == nil:
		c.cache.Set(key, cov, c.cfg.GrantTTL)
		countCache("miss")
		return decide(cov, abilities, at), nil
	case errors.As(err, &refusal):
		c.cache.Set(key, refusal, c.cfg.RefusalTTL)
		countCache("miss")
		return refused(refusal), nil
	}
	// A cancelled request says nothing about the org host, so it is not
	// remembered.
	if c.cfg.ErrorTTL > 0 && ctx.Err() == nil && !errors.Is(err, context.Canceled) && !errors.Is(err, context.DeadlineExceeded) {
		c.cache.Set(key, failure{err: err}, c.cfg.ErrorTTL)
		countCache("negative_set")
	} else {
		countCache("error")
	}
	return Denied, err
}

func refused(r *Refusal) Decision {
	if r.Code == codeExclusiveHold {
		return Outside
	}
	return Denied
}

// decide reads a coverage for data timestamped at. A historical ability,
// which every read is, covers the times in its set. Any other ability is
// usable when the coverage lists it as live.
func decide(cov *delegation.Coverage, abilities []string, at time.Time) Decision {
	for _, ability := range abilities {
		if delegation.ClassOf(ability) == delegation.Historical {
			if !cov.Historical[ability].Contains(at) {
				return Outside
			}
			continue
		}
		if !slices.Contains(cov.Live, ability) {
			return Outside
		}
	}
	return Allowed
}

// cacheKey orders the abilities without touching the caller's slice, which
// is shared between evaluations.
func cacheKey(owner, vehicle string, abilities []string) string {
	sorted := slices.Clone(abilities)
	slices.Sort(sorted)
	return owner + "\x00" + vehicle + "\x00" + strings.Join(sorted, ",")
}
