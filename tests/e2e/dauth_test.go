package e2e_test

import (
	"crypto/rand"
	"crypto/rsa"
	"encoding/hex"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/DIMO-Network/did-directory/pkg/dpop"
	"github.com/go-jose/go-jose/v4"
	"github.com/golang-jwt/jwt/v5"
	"github.com/stretchr/testify/require"
)

// mockDauth stands in for dauth's sign-in: the keys vt checks identity tokens
// against, the challenge and token steps vt's own sign-in goes through, and
// tokens for the developers a test acts as.
//
// It does not check the signature over a challenge, having no DID directory
// to find the key in: any caller holding the DPoP key it named gets a token.
type mockDauth struct {
	server   *httptest.Server
	key      *rsa.PrivateKey
	keyID    string
	verifier *dpop.Verifier

	mu      sync.Mutex
	pending map[string]signIn
}

// signIn is what a challenge was issued for.
type signIn struct {
	DID      string   `json:"did"`
	Scope    string   `json:"scope"`
	JKT      string   `json:"jkt"`
	Audience []string `json:"audience"`
}

func setupDauth(t *testing.T) *mockDauth {
	t.Helper()
	key, err := rsa.GenerateKey(rand.Reader, 2048)
	require.NoError(t, err)
	m := &mockDauth{
		key:      key,
		keyID:    randomHex(t, 8),
		verifier: dpop.NewVerifier(),
		pending:  map[string]signIn{},
	}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /signin/keys", m.keys)
	mux.HandleFunc("POST /signin/challenge", m.challenge)
	mux.HandleFunc("POST /signin/token", m.token)
	m.server = httptest.NewServer(mux)
	return m
}

func (m *mockDauth) URL() string { return m.server.URL }

// Issuer is the iss of the identity tokens.
func (m *mockDauth) Issuer() string { return m.server.URL + "/signin" }

func (m *mockDauth) JWKSURL() string { return m.server.URL + "/signin/keys" }

func (m *mockDauth) Close() { m.server.Close() }

func (m *mockDauth) keys(w http.ResponseWriter, _ *http.Request) {
	_ = json.NewEncoder(w).Encode(jose.JSONWebKeySet{Keys: []jose.JSONWebKey{{
		Key: m.key.Public(), KeyID: m.keyID, Algorithm: string(jose.RS256), Use: "sig",
	}}})
}

func (m *mockDauth) challenge(w http.ResponseWriter, r *http.Request) {
	var req signIn
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil || req.DID == "" || req.JKT == "" {
		http.Error(w, "bad challenge request", http.StatusBadRequest)
		return
	}
	b := make([]byte, 16)
	_, _ = rand.Read(b)
	nonce := hex.EncodeToString(b)
	m.mu.Lock()
	m.pending[nonce] = req
	m.mu.Unlock()
	text := strings.Join([]string{
		"dauth.test wants you to sign in as",
		req.DID,
		"",
		"Key: " + req.JKT,
		"Nonce: " + nonce,
		"Scope: " + req.Scope,
		"For: " + strings.Join(req.Audience, ", "),
	}, "\n")
	_ = json.NewEncoder(w).Encode(map[string]string{"challenge": text, "nonce": nonce})
}

func (m *mockDauth) token(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Nonce string `json:"nonce"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, "bad token request", http.StatusBadRequest)
		return
	}
	m.mu.Lock()
	pending, ok := m.pending[req.Nonce]
	delete(m.pending, req.Nonce)
	m.mu.Unlock()
	if !ok {
		http.Error(w, "unknown nonce", http.StatusUnauthorized)
		return
	}
	jkt, err := m.verifier.Verify(r.Header.Get(dpop.HeaderName), r.Method, m.server.URL+"/signin/token", "")
	if err != nil || jkt != pending.JKT {
		http.Error(w, "bad DPoP proof", http.StatusUnauthorized)
		return
	}
	token, err := m.sign(pending)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	_ = json.NewEncoder(w).Encode(map[string]any{"token": token, "expires_in": 900})
}

// sign issues an identity token as dauth's sign-in does.
func (m *mockDauth) sign(s signIn) (string, error) {
	now := time.Now()
	tok := jwt.NewWithClaims(jwt.SigningMethodRS256, jwt.MapClaims{
		"iss":   m.Issuer(),
		"sub":   s.DID,
		"aud":   s.Audience,
		"iat":   now.Unix(),
		"exp":   now.Add(15 * time.Minute).Unix(),
		"scope": s.Scope,
		"cnf":   map[string]any{"jkt": s.JKT},
	})
	tok.Header["kid"] = m.keyID
	return tok.SignedString(m.key)
}

// developer is a signed-in caller of vt's API: an identity token for vt and
// the key it is bound to.
type developer struct {
	DID       string
	token     string
	key       *dpop.Key
	publicURL string
}

// NewDeveloper signs did in for vt at publicURL, to read and write.
func (m *mockDauth) NewDeveloper(t *testing.T, did, publicURL string) *developer {
	t.Helper()
	key, err := dpop.GenerateKey()
	require.NoError(t, err)
	token, err := m.sign(signIn{DID: did, Scope: "read write", JKT: key.Thumbprint(), Audience: []string{publicURL}})
	require.NoError(t, err)
	return &developer{DID: did, token: token, key: key, publicURL: publicURL}
}

// Authorize presents the developer's token on req, with a proof for it.
func (d *developer) Authorize(t *testing.T, req *http.Request) {
	t.Helper()
	proof, err := d.key.Proof(req.Method, d.publicURL+req.URL.EscapedPath(), d.token, time.Now())
	require.NoError(t, err)
	req.Header.Set("Authorization", dpop.TokenType+" "+d.token)
	req.Header.Set(dpop.HeaderName, proof)
}

func randomHex(t *testing.T, n int) string {
	t.Helper()
	b := make([]byte, n)
	_, err := rand.Read(b)
	require.NoError(t, err)
	return hex.EncodeToString(b)
}
