package e2e_test

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/DIMO-Network/did-directory/pkg/delegation"
	"github.com/DIMO-Network/did-directory/pkg/dpop"
	"github.com/DIMO-Network/did-directory/pkg/identity"
	"github.com/golang-jwt/jwt/v5"
)

// mockOrgHost stands in for the org host's POST /authorize. It answers only
// its issuer, vt, signed in at dauth for this host, as the real one does, and
// covers every vehicle for the callers a test has allowed.
type mockOrgHost struct {
	server   *httptest.Server
	dauth    *mockDauth
	issuer   string
	verifier *dpop.Verifier

	mu      sync.Mutex
	allowed map[string]bool
}

// setupOrgHost starts a host that takes /authorize from issuer alone.
func setupOrgHost(_ *testing.T, dauth *mockDauth, issuer string) *mockOrgHost {
	m := &mockOrgHost{dauth: dauth, issuer: issuer, verifier: dpop.NewVerifier(), allowed: map[string]bool{}}
	mux := http.NewServeMux()
	mux.HandleFunc("POST /authorize", m.authorize)
	m.server = httptest.NewServer(mux)
	return m
}

func (m *mockOrgHost) URL() string { return m.server.URL }

func (m *mockOrgHost) Close() { m.server.Close() }

// SetAccess grants caller every ability over every vehicle, or takes that
// away. A caller never set has no grant.
func (m *mockOrgHost) SetAccess(caller string, allowed bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.allowed[caller] = allowed
}

func (m *mockOrgHost) authorize(w http.ResponseWriter, r *http.Request) {
	raw, ok := strings.CutPrefix(r.Header.Get("Authorization"), dpop.TokenType+" ")
	if !ok {
		refuse(w, http.StatusUnauthorized, "an identity token is required", "")
		return
	}
	var claims struct {
		jwt.RegisteredClaims
		Cnf *identity.Confirmation `json:"cnf"`
	}
	_, err := jwt.ParseWithClaims(raw, &claims, func(*jwt.Token) (any, error) { return m.dauth.key.Public(), nil },
		jwt.WithValidMethods([]string{"RS256"}), jwt.WithIssuer(m.dauth.Issuer()), jwt.WithExpirationRequired())
	if err != nil || claims.Cnf == nil || !slices.Contains(claims.Audience, m.server.URL) {
		refuse(w, http.StatusUnauthorized, "not an identity token for this host", "")
		return
	}
	jkt, err := m.verifier.Verify(r.Header.Get(dpop.HeaderName), r.Method, m.server.URL+"/authorize", raw)
	if err != nil || jkt != claims.Cnf.JKT {
		refuse(w, http.StatusUnauthorized, "bad DPoP proof", "")
		return
	}
	if claims.Subject != m.issuer {
		// No code: the host refusing the service, not answering about a grant.
		refuse(w, http.StatusForbidden, "only a configured issuer may call /authorize", "")
		return
	}

	var req struct {
		AnyGrant  bool     `json:"anyGrant"`
		Caller    string   `json:"caller"`
		Vehicle   string   `json:"vehicle"`
		Abilities []string `json:"abilities"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil || !req.AnyGrant || req.Caller == "" || req.Vehicle == "" {
		refuse(w, http.StatusBadRequest, "bad authorize request", "")
		return
	}
	m.mu.Lock()
	allowed := m.allowed[req.Caller]
	m.mu.Unlock()
	if !allowed {
		refuse(w, http.StatusForbidden, "no grant covers the vehicle", "not_covered")
		return
	}
	cov := delegation.Coverage{Vehicle: req.Vehicle, Historical: map[string]delegation.Set{}, Chain: []string{}}
	for _, ability := range req.Abilities {
		cov.Historical[ability] = delegation.All()
	}
	_ = json.NewEncoder(w).Encode(cov)
}

func refuse(w http.ResponseWriter, status int, msg, code string) {
	body := map[string]string{"error": msg}
	if code != "" {
		body["code"] = code
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(body)
}
