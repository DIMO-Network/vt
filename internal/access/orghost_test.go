package access

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"encoding/json"
	"encoding/pem"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/DIMO-Network/did-directory/pkg/delegation"
	"github.com/DIMO-Network/did-directory/pkg/dpop"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// newOrgHost points a client at handler, with a fixed identity token.
func newOrgHost(t *testing.T, handler http.HandlerFunc) *OrgHost {
	t.Helper()
	srv := httptest.NewServer(handler)
	t.Cleanup(srv.Close)
	key, err := dpop.GenerateKey()
	require.NoError(t, err)
	return &OrgHost{
		BaseURL:  srv.URL,
		Identity: func(context.Context) (string, error) { return "identity-token", nil },
		Key:      key,
	}
}

func TestOrgHostAuthorizeAsksAsVTAndReadsTheCoverage(t *testing.T) {
	t.Parallel()
	from := time.Date(2026, 6, 1, 0, 0, 0, 0, time.UTC)
	granted := delegation.Coverage{
		Vehicle:    vehicle,
		Historical: map[string]delegation.Set{"telemetry:read": delegation.Span(&from, nil)},
		Chain:      []string{"at://did:dimo:org/dimo.delegation/1"},
	}

	var got authorizeRequest
	var verifier = dpop.NewVerifier()
	var hostURL string
	h := newOrgHost(t, func(w http.ResponseWriter, r *http.Request) {
		assert.Equal(t, http.MethodPost, r.Method)
		assert.Equal(t, "/authorize", r.URL.Path)
		assert.Equal(t, "DPoP identity-token", r.Header.Get("Authorization"))
		// The proof is for this request and this token, from vt's key.
		_, err := verifier.Verify(r.Header.Get("DPoP"), r.Method, hostURL+"/authorize", "identity-token")
		assert.NoError(t, err)
		assert.NoError(t, json.NewDecoder(r.Body).Decode(&got))
		// The host answers with the coverage plus when it evaluated and the
		// vehicle's control era, which vt does not read.
		body, _ := json.Marshal(struct {
			*delegation.Coverage
			At  time.Time `json:"at"`
			Era uint64    `json:"era"`
		}{&granted, time.Now(), 3})
		_, _ = w.Write(body)
	})
	hostURL = h.BaseURL

	cov, err := h.Authorize(context.Background(), owner, vehicle, []string{"telemetry:read"})
	require.NoError(t, err)
	assert.Equal(t, authorizeRequest{AnyGrant: true, Caller: owner, Vehicle: vehicle, Abilities: []string{"telemetry:read"}}, got)
	assert.True(t, cov.Historical["telemetry:read"].Contains(from.Add(time.Hour)))
	assert.False(t, cov.Historical["telemetry:read"].Contains(from.Add(-time.Hour)))
}

func TestOrgHostAuthorizeRefusal(t *testing.T) {
	t.Parallel()
	h := newOrgHost(t, func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusForbidden)
		_, _ = w.Write([]byte(`{"error":"no grant covers the vehicle","code":"not_covered"}`))
	})
	_, err := h.Authorize(context.Background(), owner, vehicle, []string{"telemetry:read"})
	var refusal *Refusal
	require.ErrorAs(t, err, &refusal)
	assert.Equal(t, "not_covered", refusal.Code)
	assert.NotErrorIs(t, err, ErrUnavailable)
}

func TestOrgHostAuthorizeNoAnswer(t *testing.T) {
	t.Parallel()
	for name, handler := range map[string]http.HandlerFunc{
		// The host refusing vt itself, which is not one of its issuers: no
		// code, and not something to hold against the webhook's owner.
		"vt is not an issuer": func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusForbidden)
			_, _ = w.Write([]byte(`{"error":"only a configured issuer may call /authorize"}`))
		},
		"server error": func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusInternalServerError)
		},
		"unauthenticated": func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusUnauthorized)
		},
		"not a coverage": func(w http.ResponseWriter, _ *http.Request) {
			_, _ = w.Write([]byte(`not json`))
		},
	} {
		t.Run(name, func(t *testing.T) {
			h := newOrgHost(t, handler)
			_, err := h.Authorize(context.Background(), owner, vehicle, []string{"telemetry:read"})
			require.ErrorIs(t, err, ErrUnavailable)
			var refusal *Refusal
			assert.False(t, errors.As(err, &refusal))
		})
	}
}

func TestOrgHostAuthorizeNoIdentityToken(t *testing.T) {
	t.Parallel()
	h := newOrgHost(t, func(http.ResponseWriter, *http.Request) {
		t.Error("the org host must not be asked without a token")
	})
	h.Identity = func(context.Context) (string, error) { return "", errors.New("dauth is down") }
	_, err := h.Authorize(context.Background(), owner, vehicle, []string{"telemetry:read"})
	require.ErrorIs(t, err, ErrUnavailable)
}

func TestNewOrgHost(t *testing.T) {
	t.Parallel()
	priv, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)
	dir := t.TempDir()

	sec1, err := x509.MarshalECPrivateKey(priv)
	require.NoError(t, err)
	sec1File := filepath.Join(dir, "sec1.pem")
	require.NoError(t, os.WriteFile(sec1File, pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: sec1}), 0o600))

	pkcs8, err := x509.MarshalPKCS8PrivateKey(priv)
	require.NoError(t, err)
	pkcs8File := filepath.Join(dir, "pkcs8.pem")
	require.NoError(t, os.WriteFile(pkcs8File, pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: pkcs8}), 0o600))

	notPEM := filepath.Join(dir, "not.pem")
	require.NoError(t, os.WriteFile(notPEM, []byte("nothing"), 0o600))

	cfg := OrgHostConfig{OrgHostURL: "https://orghost.example/", DauthURL: "https://dauth.example", DID: "did:dimo:vt"}

	for _, file := range []string{sec1File, pkcs8File} {
		cfg.KeyFile = file
		h, err := NewOrgHost(cfg)
		require.NoError(t, err)
		assert.Equal(t, "https://orghost.example", h.BaseURL)
	}

	cfg.KeyFile = notPEM
	_, err = NewOrgHost(cfg)
	require.Error(t, err)

	cfg.KeyFile = filepath.Join(dir, "missing.pem")
	_, err = NewOrgHost(cfg)
	require.Error(t, err)

	cfg.KeyFile = sec1File
	cfg.DID = ""
	_, err = NewOrgHost(cfg)
	require.Error(t, err, "every setting is required")
}
