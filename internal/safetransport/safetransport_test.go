package safetransport

import (
	"context"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestIsBlocked(t *testing.T) {
	t.Parallel()

	tests := []struct {
		addr    string
		blocked bool
	}{
		// IPv4 blocked
		{"0.0.0.0", true},
		{"0.1.2.3", true},
		{"10.0.0.1", true},
		{"10.255.255.255", true},
		{"100.64.0.1", true},
		{"100.127.255.254", true},
		{"127.0.0.1", true},
		{"127.255.255.254", true},
		{"169.254.169.254", true},
		{"169.254.0.1", true},
		{"172.16.0.1", true},
		{"172.20.0.10", true},
		{"172.31.255.255", true},
		{"192.0.0.1", true},
		{"192.0.2.1", true},
		{"192.168.1.1", true},
		{"198.18.0.1", true},
		{"224.0.0.1", true},
		{"239.255.255.250", true},
		{"240.0.0.1", true},
		{"255.255.255.255", true},
		// IPv4 allowed
		{"1.1.1.1", false},
		{"8.8.8.8", false},
		{"100.63.255.255", false},
		{"100.128.0.0", false},
		{"104.26.0.37", false},
		{"172.15.255.255", false},
		{"172.32.0.0", false},
		{"192.169.0.1", false},
		{"169.255.0.1", false},
		// IPv6 blocked
		{"::", true},
		{"::1", true},
		{"::127.0.0.1", true}, // IPv4-compatible (deprecated)
		{"fe80::1", true},
		{"fe80::1%eth0", true},
		{"febf::1", true},
		{"fc00::1", true},
		{"fd12:3456:789a::1", true},
		{"ff02::1", true},
		{"64:ff9b::a00:1", true}, // NAT64 of 10.0.0.1
		{"2001::1", true},        // Teredo
		{"2001:db8::1", true},
		{"2002:a00:1::", true}, // 6to4 of 10.0.0.1
		// IPv4-mapped IPv6 forms are checked as IPv4
		{"::ffff:127.0.0.1", true},
		{"::ffff:10.0.0.1", true},
		{"::ffff:169.254.169.254", true},
		{"::ffff:100.64.0.1", true},
		{"::ffff:0.0.0.0", true},
		{"::ffff:8.8.8.8", false},
		// IPv6 allowed
		{"2606:4700::6810:84e5", false},
		{"2001:4860:4860::8888", false},
	}
	for _, tt := range tests {
		t.Run(tt.addr, func(t *testing.T) {
			t.Parallel()
			addr := netip.MustParseAddr(tt.addr)
			assert.Equal(t, tt.blocked, IsBlocked(addr))
		})
	}

	t.Run("invalid address is blocked", func(t *testing.T) {
		t.Parallel()
		assert.True(t, IsBlocked(netip.Addr{}))
	})
}

func TestPolicyPermits(t *testing.T) {
	t.Parallel()

	p, err := NewPolicy([]string{"10.1.2.0/24", "fd00::/8", ""})
	require.NoError(t, err)

	assert.True(t, p.Permits(netip.MustParseAddr("10.1.2.3")), "allowlisted")
	assert.True(t, p.Permits(netip.MustParseAddr("::ffff:10.1.2.3")), "allowlisted, mapped form")
	assert.True(t, p.Permits(netip.MustParseAddr("fd00::1")), "allowlisted IPv6")
	assert.False(t, p.Permits(netip.MustParseAddr("10.1.3.1")), "outside allowlist")
	assert.False(t, p.Permits(netip.MustParseAddr("169.254.169.254")))
	assert.True(t, p.Permits(netip.MustParseAddr("8.8.8.8")))
	assert.False(t, p.Permits(netip.Addr{}))

	_, err = NewPolicy([]string{"not-a-cidr"})
	require.Error(t, err)
}

type fakeResolver map[string][]netip.Addr

func (f fakeResolver) LookupNetIP(_ context.Context, _, host string) ([]netip.Addr, error) {
	addrs, ok := f[host]
	if !ok {
		return nil, fmt.Errorf("no such host %s", host)
	}
	return addrs, nil
}

func TestPolicyCheckHost(t *testing.T) {
	t.Parallel()

	resolver := fakeResolver{
		"public.example":   {netip.MustParseAddr("93.184.215.14")},
		"internal.example": {netip.MustParseAddr("10.0.64.189")},
		"mixed.example":    {netip.MustParseAddr("93.184.215.14"), netip.MustParseAddr("127.0.0.1")},
		"metadata.example": {netip.MustParseAddr("169.254.169.254")},
		"mapped.example":   {netip.MustParseAddr("::ffff:192.168.0.1")},
		"empty.example":    {},
	}
	p, err := NewPolicy(nil, WithResolver(resolver))
	require.NoError(t, err)

	tests := []struct {
		host    string
		wantErr error
	}{
		{"public.example", nil},
		{"93.184.215.14", nil},
		{"2606:4700::6810:84e5", nil},
		{"internal.example", ErrBlockedAddress},
		{"mixed.example", ErrBlockedAddress},
		{"metadata.example", ErrBlockedAddress},
		{"mapped.example", ErrBlockedAddress},
		{"127.0.0.1", ErrBlockedAddress},
		{"10.0.30.233", ErrBlockedAddress},
		{"::1", ErrBlockedAddress},
		{"::ffff:169.254.169.254", ErrBlockedAddress},
		{"missing.example", ErrUnresolvable},
		{"empty.example", ErrUnresolvable},
	}
	for _, tt := range tests {
		t.Run(tt.host, func(t *testing.T) {
			t.Parallel()
			err := p.CheckHost(context.Background(), tt.host)
			if tt.wantErr == nil {
				require.NoError(t, err)
				return
			}
			require.ErrorIs(t, err, tt.wantErr)
		})
	}
}

func TestClientRefusesLoopback(t *testing.T) {
	t.Parallel()

	var hits atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		hits.Add(1)
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	p, err := NewPolicy(nil)
	require.NoError(t, err)

	resp, err := p.Client(5*time.Second).Post(srv.URL, "application/json", nil)
	if resp != nil {
		_ = resp.Body.Close()
	}
	require.Error(t, err)
	assert.ErrorIs(t, err, ErrBlockedAddress)
	assert.Zero(t, hits.Load(), "request must not reach the loopback server")
}

func TestClientRefusesLoopbackByHostname(t *testing.T) {
	t.Parallel()

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()
	_, port, err := net.SplitHostPort(srv.Listener.Addr().String())
	require.NoError(t, err)

	p, err := NewPolicy(nil)
	require.NoError(t, err)

	// "localhost" is resolved by the dialer; the check sees the resolved IP.
	resp, err := p.Client(5 * time.Second).Get("http://localhost:" + port)
	if resp != nil {
		_ = resp.Body.Close()
	}
	require.Error(t, err)
	assert.ErrorIs(t, err, ErrBlockedAddress)
}

func TestClientIgnoresProxyEnv(t *testing.T) {
	// Not parallel: t.Setenv.
	proxy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	defer proxy.Close()
	t.Setenv("HTTP_PROXY", proxy.URL)
	t.Setenv("HTTPS_PROXY", proxy.URL)

	p, err := NewPolicy(nil)
	require.NoError(t, err)
	assert.Nil(t, p.Transport().Proxy)
}

func TestClientAllowlist(t *testing.T) {
	t.Parallel()

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	p, err := NewPolicy([]string{"127.0.0.0/8"})
	require.NoError(t, err)

	resp, err := p.Client(5 * time.Second).Get(srv.URL)
	require.NoError(t, err)
	_ = resp.Body.Close()
	assert.Equal(t, http.StatusOK, resp.StatusCode)
}

func TestClientRedirectToBlockedAddress(t *testing.T) {
	t.Parallel()

	// The redirect target listens on ::1, which the policy does not allow.
	l, err := net.Listen("tcp", "[::1]:0")
	if err != nil {
		t.Skipf("IPv6 loopback unavailable: %v", err)
	}
	var internalHits atomic.Int32
	internal := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		internalHits.Add(1)
		w.WriteHeader(http.StatusOK)
	}))
	internal.Listener = l
	internal.Start()
	defer internal.Close()

	// The redirector listens on 127.0.0.1, which the policy allows.
	redirector := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, internal.URL, http.StatusFound)
	}))
	defer redirector.Close()

	p, err := NewPolicy([]string{"127.0.0.0/8"})
	require.NoError(t, err)

	resp, err := p.Client(5 * time.Second).Get(redirector.URL)
	if resp != nil {
		_ = resp.Body.Close()
	}
	require.Error(t, err)
	assert.ErrorIs(t, err, ErrBlockedAddress)
	assert.Zero(t, internalHits.Load(), "redirect hop must not reach the blocked server")
}

func TestCheckRedirect(t *testing.T) {
	t.Parallel()

	mk := func(url string) *http.Request {
		req, err := http.NewRequest(http.MethodGet, url, nil)
		require.NoError(t, err)
		return req
	}

	require.NoError(t, checkRedirect(mk("https://b.example"), []*http.Request{mk("https://a.example")}))
	require.Error(t, checkRedirect(mk("http://b.example"), []*http.Request{mk("https://a.example")}), "https to http downgrade")
	require.Error(t, checkRedirect(mk("https://d.example"), []*http.Request{
		mk("https://a.example"), mk("https://b.example"), mk("https://c.example"),
	}), "too many redirects")
}
