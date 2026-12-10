package auth

import (
	"crypto/rand"
	"crypto/rsa"
	"encoding/base64"
	"encoding/json"
	"io"
	"math/big"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/DIMO-Network/did-directory/pkg/dpop"
	"github.com/DIMO-Network/did-directory/pkg/identity"
	"github.com/DIMO-Network/server-garage/pkg/fibercommon"
	"github.com/DIMO-Network/vt/internal/config"
	"github.com/gofiber/fiber/v2"
	"github.com/golang-jwt/jwt/v5"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const (
	publicURL = "https://vt.example.test"
	issuer    = "https://dauth.example.test/signin"
	caller    = "did:dimo:developer"
)

// harness is a dauth sign-in issuer (a key and its JWKS) and an app behind
// Middleware that answers with the caller it was given.
type harness struct {
	t      *testing.T
	signer *rsa.PrivateKey
	app    *fiber.App
}

func newHarness(t *testing.T) *harness {
	t.Helper()
	signer, err := rsa.GenerateKey(rand.Reader, 2048)
	require.NoError(t, err)
	jwks, err := json.Marshal(map[string]any{"keys": []map[string]any{{
		"kty": "RSA", "kid": "k1", "use": "sig", "alg": "RS256",
		"n": base64.RawURLEncoding.EncodeToString(signer.N.Bytes()),
		"e": base64.RawURLEncoding.EncodeToString(big.NewInt(int64(signer.E)).Bytes()),
	}}})
	require.NoError(t, err)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write(jwks)
	}))
	t.Cleanup(srv.Close)

	app := fiber.New(fiber.Config{ErrorHandler: fibercommon.ErrorHandler})
	app.Use(Middleware(&config.Settings{
		PublicURL:       publicURL + "/",
		IdentityIssuer:  issuer,
		IdentityJWKSURL: srv.URL,
	}))
	whoami := func(c *fiber.Ctx) error {
		did, err := Caller(c)
		if err != nil {
			return err
		}
		return c.SendString(did)
	}
	app.Get("/v1/webhooks", whoami)
	app.Post("/v1/webhooks", whoami)
	app.Delete("/v1/webhooks/:id", whoami)
	return &harness{t: t, signer: signer, app: app}
}

// claims are those of a good token bound to key; a test changes what it is
// about.
func goodClaims(key *dpop.Key) jwt.MapClaims {
	now := time.Now()
	return jwt.MapClaims{
		"iss":   issuer,
		"sub":   caller,
		"aud":   []string{publicURL},
		"iat":   now.Unix(),
		"exp":   now.Add(15 * time.Minute).Unix(),
		"scope": identity.FormatScope([]string{identity.ScopeRead, identity.ScopeWrite}),
		"cnf":   map[string]any{"jkt": key.Thumbprint()},
	}
}

func (h *harness) token(claims jwt.MapClaims) string {
	h.t.Helper()
	tok := jwt.NewWithClaims(jwt.SigningMethodRS256, claims)
	tok.Header["kid"] = "k1"
	raw, err := tok.SignedString(h.signer)
	require.NoError(h.t, err)
	return raw
}

// do sends a request as a client holding key would: the token under the DPoP
// scheme and a proof for this request.
func (h *harness) do(method, target, token string, key *dpop.Key) (int, string) {
	h.t.Helper()
	req := httptest.NewRequest(method, target, nil)
	if token != "" {
		req.Header.Set("Authorization", dpop.TokenType+" "+token)
	}
	if key != nil {
		proof, err := key.Proof(method, publicURL+req.URL.Path, token, time.Now())
		require.NoError(h.t, err)
		req.Header.Set(dpop.HeaderName, proof)
	}
	return h.send(req)
}

func (h *harness) send(req *http.Request) (int, string) {
	h.t.Helper()
	resp, err := h.app.Test(req)
	require.NoError(h.t, err)
	defer resp.Body.Close() //nolint:errcheck // fine for tests
	body, err := io.ReadAll(resp.Body)
	require.NoError(h.t, err)
	return resp.StatusCode, string(body)
}

func newKey(t *testing.T) *dpop.Key {
	t.Helper()
	key, err := dpop.GenerateKey()
	require.NoError(t, err)
	return key
}

func TestMiddlewareAcceptsABoundToken(t *testing.T) {
	t.Parallel()
	h := newHarness(t)
	key := newKey(t)
	token := h.token(goodClaims(key))

	status, body := h.do(http.MethodGet, "/v1/webhooks", token, key)
	assert.Equal(t, http.StatusOK, status, body)
	assert.Equal(t, caller, body)

	// The query is not part of what a proof names.
	status, body = h.do(http.MethodGet, "/v1/webhooks?limit=10", token, key)
	assert.Equal(t, http.StatusOK, status, body)

	status, body = h.do(http.MethodPost, "/v1/webhooks", token, key)
	assert.Equal(t, http.StatusOK, status, body)
}

func TestMiddlewareScope(t *testing.T) {
	t.Parallel()
	h := newHarness(t)
	key := newKey(t)

	readOnly := goodClaims(key)
	readOnly["scope"] = identity.ScopeRead
	token := h.token(readOnly)
	status, _ := h.do(http.MethodGet, "/v1/webhooks", token, key)
	assert.Equal(t, http.StatusOK, status, "a read token reads")
	status, body := h.do(http.MethodPost, "/v1/webhooks", token, key)
	assert.Equal(t, http.StatusForbidden, status, body)
	status, body = h.do(http.MethodDelete, "/v1/webhooks/1", token, key)
	assert.Equal(t, http.StatusForbidden, status, body)

	writeOnly := goodClaims(key)
	writeOnly["scope"] = identity.ScopeWrite
	token = h.token(writeOnly)
	status, body = h.do(http.MethodGet, "/v1/webhooks", token, key)
	assert.Equal(t, http.StatusForbidden, status, body)
	status, _ = h.do(http.MethodPost, "/v1/webhooks", token, key)
	assert.Equal(t, http.StatusOK, status)
}

func TestMiddlewareRefusesATokenThatIsNotForVT(t *testing.T) {
	t.Parallel()
	h := newHarness(t)
	key := newKey(t)

	for name, change := range map[string]func(jwt.MapClaims){
		"signed in for another service": func(c jwt.MapClaims) { c["aud"] = []string{"https://orghost.example.test"} },
		"no audience":                   func(c jwt.MapClaims) { delete(c, "aud") },
		"another issuer":                func(c jwt.MapClaims) { c["iss"] = "https://dauth.example.test/exchange" },
		"expired":                       func(c jwt.MapClaims) { c["exp"] = time.Now().Add(-time.Minute).Unix() },
		"no expiry":                     func(c jwt.MapClaims) { delete(c, "exp") },
		"sub is not a DID":              func(c jwt.MapClaims) { c["sub"] = "0x00112233445566778899aabbccddeeff00112233" },
		"not bound to a key":            func(c jwt.MapClaims) { delete(c, "cnf") },
		"an unknown scope":              func(c jwt.MapClaims) { c["scope"] = "read everything" },
		"no scope":                      func(c jwt.MapClaims) { delete(c, "scope") },
	} {
		t.Run(name, func(t *testing.T) {
			claims := goodClaims(key)
			change(claims)
			status, body := h.do(http.MethodGet, "/v1/webhooks", h.token(claims), key)
			assert.Equal(t, http.StatusUnauthorized, status, body)
			assert.NotContains(t, body, caller)
		})
	}
}

func TestMiddlewareRefusesATokenFromAnotherKey(t *testing.T) {
	t.Parallel()
	h := newHarness(t)
	other, err := rsa.GenerateKey(rand.Reader, 2048)
	require.NoError(t, err)
	key := newKey(t)
	tok := jwt.NewWithClaims(jwt.SigningMethodRS256, goodClaims(key))
	tok.Header["kid"] = "k1"
	forged, err := tok.SignedString(other)
	require.NoError(t, err)

	status, body := h.do(http.MethodGet, "/v1/webhooks", forged, key)
	assert.Equal(t, http.StatusUnauthorized, status, body)
}

func TestMiddlewareProof(t *testing.T) {
	t.Parallel()
	h := newHarness(t)
	key := newKey(t)
	token := h.token(goodClaims(key))

	t.Run("no token", func(t *testing.T) {
		status, _ := h.do(http.MethodGet, "/v1/webhooks", "", nil)
		assert.GreaterOrEqual(t, status, 400)
		assert.Less(t, status, 500)
	})

	t.Run("a bearer token", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodGet, "/v1/webhooks", nil)
		req.Header.Set("Authorization", "Bearer "+token)
		status, body := h.send(req)
		assert.GreaterOrEqual(t, status, 400, body)
		assert.Less(t, status, 500, body)
		assert.NotContains(t, body, caller)
	})

	t.Run("no proof", func(t *testing.T) {
		status, body := h.do(http.MethodGet, "/v1/webhooks", token, nil)
		assert.Equal(t, http.StatusUnauthorized, status, body)
	})

	t.Run("a copied token with the copier's key", func(t *testing.T) {
		status, body := h.do(http.MethodGet, "/v1/webhooks", token, newKey(t))
		assert.Equal(t, http.StatusUnauthorized, status, body)
	})

	t.Run("a proof for another request", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodPost, "/v1/webhooks", nil)
		req.Header.Set("Authorization", dpop.TokenType+" "+token)
		proof, err := key.Proof(http.MethodGet, publicURL+"/v1/webhooks", token, time.Now())
		require.NoError(t, err)
		req.Header.Set(dpop.HeaderName, proof)
		status, body := h.send(req)
		assert.Equal(t, http.StatusUnauthorized, status, body)
	})

	t.Run("a proof for another host", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodGet, "/v1/webhooks", nil)
		req.Header.Set("Authorization", dpop.TokenType+" "+token)
		proof, err := key.Proof(http.MethodGet, "https://elsewhere.example.test/v1/webhooks", token, time.Now())
		require.NoError(t, err)
		req.Header.Set(dpop.HeaderName, proof)
		status, body := h.send(req)
		assert.Equal(t, http.StatusUnauthorized, status, body)
	})

	t.Run("a proof for another token", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodGet, "/v1/webhooks", nil)
		req.Header.Set("Authorization", dpop.TokenType+" "+token)
		proof, err := key.Proof(http.MethodGet, publicURL+"/v1/webhooks", h.token(goodClaims(key))+"x", time.Now())
		require.NoError(t, err)
		req.Header.Set(dpop.HeaderName, proof)
		status, body := h.send(req)
		assert.Equal(t, http.StatusUnauthorized, status, body)
	})

	t.Run("a replayed proof", func(t *testing.T) {
		proof, err := key.Proof(http.MethodGet, publicURL+"/v1/webhooks", token, time.Now())
		require.NoError(t, err)
		send := func() (int, string) {
			req := httptest.NewRequest(http.MethodGet, "/v1/webhooks", nil)
			req.Header.Set("Authorization", dpop.TokenType+" "+token)
			req.Header.Set(dpop.HeaderName, proof)
			return h.send(req)
		}
		status, body := send()
		assert.Equal(t, http.StatusOK, status, body)
		status, body = send()
		assert.Equal(t, http.StatusUnauthorized, status, body)
	})
}

func TestCallerWithoutMiddleware(t *testing.T) {
	t.Parallel()
	app := fiber.New(fiber.Config{ErrorHandler: fibercommon.ErrorHandler})
	app.Get("/", func(c *fiber.Ctx) error {
		_, err := Caller(c)
		return err
	})
	resp, err := app.Test(httptest.NewRequest(http.MethodGet, "/", nil))
	require.NoError(t, err)
	defer resp.Body.Close() //nolint:errcheck // fine for tests
	assert.Equal(t, http.StatusInternalServerError, resp.StatusCode)
}
