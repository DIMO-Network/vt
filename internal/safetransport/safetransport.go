// Package safetransport provides SSRF-hardened HTTP plumbing for outbound
// calls to developer-supplied webhook URLs.
//
// Any developer with a license can register a webhook target URL, so both the
// registration verification probe and the webhook sender must refuse to reach
// internal addresses: loopback, RFC 1918, carrier-grade NAT, link-local
// (including the cloud metadata endpoint 169.254.169.254), unique-local IPv6,
// and the other special-purpose ranges in blockedPrefixes.
//
// The real guard is a net.Dialer Control hook. It runs after DNS resolution,
// on every connection attempt, with the IP actually being dialed. That covers
// DNS rebinding (a hostname that resolves to a public IP at registration and a
// private one at delivery) and redirects (every hop is dialed through the same
// transport). Policy.CheckHost is a registration-time check that gives a clear
// error early; it is not sufficient on its own.
package safetransport

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/netip"
	"syscall"
	"time"
)

const (
	dialTimeout = 10 * time.Second
	// maxRedirects caps how many redirects one webhook request may follow.
	maxRedirects = 3
)

var (
	// ErrBlockedAddress is returned when a destination is in a blocked range
	// and not in the configured allowlist.
	ErrBlockedAddress = errors.New("destination address is not allowed")
	// ErrUnresolvable is returned when a hostname has no addresses.
	ErrUnresolvable = errors.New("hostname could not be resolved")
)

// blockedPrefixes are destination ranges outbound webhook traffic may never
// reach (unless allowlisted). IPv4-mapped IPv6 addresses (::ffff:a.b.c.d) are
// unmapped before the check, so the IPv4 entries also cover their mapped forms.
var blockedPrefixes = mustPrefixes(
	// IPv4
	"0.0.0.0/8",          // "this network", incl. 0.0.0.0
	"10.0.0.0/8",         // RFC 1918
	"100.64.0.0/10",      // RFC 6598 carrier-grade NAT
	"127.0.0.0/8",        // loopback
	"169.254.0.0/16",     // link-local, incl. cloud metadata 169.254.169.254
	"172.16.0.0/12",      // RFC 1918
	"192.0.0.0/24",       // IETF protocol assignments
	"192.0.2.0/24",       // TEST-NET-1
	"192.88.99.0/24",     // 6to4 relay anycast (deprecated)
	"192.168.0.0/16",     // RFC 1918
	"198.18.0.0/15",      // benchmarking
	"198.51.100.0/24",    // TEST-NET-2
	"203.0.113.0/24",     // TEST-NET-3
	"224.0.0.0/4",        // multicast
	"240.0.0.0/4",        // reserved
	"255.255.255.255/32", // limited broadcast
	// IPv6
	"::/96",          // unspecified, loopback and deprecated IPv4-compatible
	"64:ff9b::/96",   // NAT64 (embeds an IPv4 address)
	"64:ff9b:1::/48", // local-use NAT64
	"100::/64",       // discard-only
	"2001::/32",      // Teredo (embeds an IPv4 address)
	"2001:db8::/32",  // documentation
	"2002::/16",      // 6to4 (embeds an IPv4 address)
	"fc00::/7",       // unique local
	"fe80::/10",      // link-local
	"fec0::/10",      // site-local (deprecated)
	"ff00::/8",       // multicast
)

func mustPrefixes(cidrs ...string) []netip.Prefix {
	out := make([]netip.Prefix, len(cidrs))
	for i, c := range cidrs {
		out[i] = netip.MustParsePrefix(c)
	}
	return out
}

// IsBlocked reports whether addr is in a range that webhook traffic must not
// reach. An invalid address is reported as blocked.
func IsBlocked(addr netip.Addr) bool {
	if !addr.IsValid() {
		return true
	}
	addr = addr.WithZone("").Unmap()
	for _, p := range blockedPrefixes {
		if p.Contains(addr) {
			return true
		}
	}
	return false
}

// Resolver looks up the IP addresses of a host. *net.Resolver implements it.
type Resolver interface {
	LookupNetIP(ctx context.Context, network, host string) ([]netip.Addr, error)
}

// Policy decides which destinations outbound webhook traffic may reach.
// The zero value is not usable; create one with NewPolicy.
type Policy struct {
	allowed  []netip.Prefix
	resolver Resolver
}

// Option configures a Policy.
type Option func(*Policy)

// WithResolver sets the resolver CheckHost uses. Defaults to net.DefaultResolver.
func WithResolver(r Resolver) Option {
	return func(p *Policy) { p.resolver = r }
}

// NewPolicy returns a Policy that blocks the ranges in blockedPrefixes except
// for the given allowlisted CIDRs (e.g. "10.1.2.0/24"). An empty allowlist,
// the production default, blocks every internal range.
func NewPolicy(allowedCIDRs []string, opts ...Option) (*Policy, error) {
	p := &Policy{resolver: net.DefaultResolver}
	for _, c := range allowedCIDRs {
		if c == "" {
			continue
		}
		prefix, err := netip.ParsePrefix(c)
		if err != nil {
			return nil, fmt.Errorf("invalid allowed CIDR %q: %w", c, err)
		}
		p.allowed = append(p.allowed, prefix.Masked())
	}
	for _, o := range opts {
		o(p)
	}
	return p, nil
}

// Strict returns a Policy with an empty allowlist: every blocked range is
// refused.
func Strict() *Policy {
	return &Policy{resolver: net.DefaultResolver}
}

// Permits reports whether webhook traffic may reach addr.
func (p *Policy) Permits(addr netip.Addr) bool {
	if !addr.IsValid() {
		return false
	}
	addr = addr.WithZone("").Unmap()
	for _, a := range p.allowed {
		if a.Contains(addr) {
			return true
		}
	}
	return !IsBlocked(addr)
}

// CheckHost resolves host (a hostname or IP literal) and returns
// ErrBlockedAddress if any of its addresses is not permitted, or
// ErrUnresolvable if it has none. Use it to reject bad URLs at registration;
// enforcement happens at dial time regardless.
func (p *Policy) CheckHost(ctx context.Context, host string) error {
	if addr, err := netip.ParseAddr(host); err == nil {
		if !p.Permits(addr) {
			return fmt.Errorf("%w: %s", ErrBlockedAddress, addr)
		}
		return nil
	}
	addrs, err := p.resolver.LookupNetIP(ctx, "ip", host)
	if err != nil {
		return fmt.Errorf("%w: %s: %w", ErrUnresolvable, host, err)
	}
	if len(addrs) == 0 {
		return fmt.Errorf("%w: %s", ErrUnresolvable, host)
	}
	for _, addr := range addrs {
		if !p.Permits(addr) {
			return fmt.Errorf("%w: %s resolves to %s", ErrBlockedAddress, host, addr)
		}
	}
	return nil
}

// control is the net.Dialer Control hook. address is the resolved "ip:port"
// being dialed, so the check sees the real destination.
func (p *Policy) control(_, address string, _ syscall.RawConn) error {
	addrPort, err := netip.ParseAddrPort(address)
	if err != nil {
		return fmt.Errorf("safetransport: cannot parse dial address %q: %w", address, err)
	}
	if !p.Permits(addrPort.Addr()) {
		return fmt.Errorf("safetransport: refusing to dial %s: %w", addrPort.Addr(), ErrBlockedAddress)
	}
	return nil
}

// Transport returns an *http.Transport whose dialer refuses addresses the
// policy does not permit. It is a clone of http.DefaultTransport (pooling,
// HTTP/2, TLS defaults) with proxying disabled, so HTTP(S)_PROXY settings can
// not route around the dial check.
func (p *Policy) Transport() *http.Transport {
	t := http.DefaultTransport.(*http.Transport).Clone()
	t.Proxy = nil
	t.DialContext = (&net.Dialer{
		Timeout:   dialTimeout,
		KeepAlive: 30 * time.Second,
		Control:   p.control,
	}).DialContext
	return t
}

// Client returns an *http.Client using Transport. It follows at most
// maxRedirects redirects, never from https to http; each hop is dialed through
// the same guarded transport.
func (p *Policy) Client(timeout time.Duration) *http.Client {
	return &http.Client{
		Timeout:       timeout,
		Transport:     p.Transport(),
		CheckRedirect: checkRedirect,
	}
}

func checkRedirect(req *http.Request, via []*http.Request) error {
	if len(via) >= maxRedirects {
		return fmt.Errorf("stopped after %d redirects", maxRedirects)
	}
	if via[0].URL.Scheme == "https" && req.URL.Scheme != "https" {
		return fmt.Errorf("refusing redirect from https to %s", req.URL.Scheme)
	}
	return nil
}
