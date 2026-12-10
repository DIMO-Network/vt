package access

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/x509"
	"encoding/json"
	"encoding/pem"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"strings"
	"time"

	"github.com/DIMO-Network/did-directory/pkg/delegation"
	"github.com/DIMO-Network/did-directory/pkg/dpop"
	"github.com/DIMO-Network/did-directory/pkg/signin"
)

// OrgHost asks a did-directory org host what a webhook's owner may do with a
// vehicle, with POST /authorize and anyGrant, so the host finds the grant.
// vt calls as its own DID, which the host must list among its issuers.
type OrgHost struct {
	// BaseURL is the host, without a trailing slash.
	BaseURL string
	// Identity supplies vt's identity token (a signin.Client's Token).
	Identity func(ctx context.Context) (string, error)
	// Key is the DPoP key that token is bound to.
	Key *dpop.Key
	// HTTP is the client to send with; nil means a 10s-timeout client.
	HTTP *http.Client
}

// OrgHostConfig is what vt needs to ask an org host.
type OrgHostConfig struct {
	OrgHostURL string
	DauthURL   string
	// DID is vt's own DID, and KeyFile holds the P-256 key of its #signing
	// method. vt signs in to dauth with it, for the org host.
	DID     string
	KeyFile string
}

// NewOrgHost builds the client and the sign-in that keeps its identity token.
// Nothing is sent until the first Authorize.
func NewOrgHost(cfg OrgHostConfig) (*OrgHost, error) {
	if cfg.OrgHostURL == "" || cfg.DauthURL == "" || cfg.DID == "" || cfg.KeyFile == "" {
		return nil, errors.New("authorization needs ORG_HOST_URL, DAUTH_URL, VT_DID and VT_KEY_FILE")
	}
	priv, err := loadKey(cfg.KeyFile)
	if err != nil {
		return nil, err
	}
	key, err := dpop.NewKey(priv)
	if err != nil {
		return nil, err
	}
	base := strings.TrimRight(cfg.OrgHostURL, "/")
	identity := &signin.Client{Request: signin.Request{
		Dauth: cfg.DauthURL, DID: cfg.DID, Key: priv,
		Audience: []string{base}, Scope: "read",
	}}
	return &OrgHost{BaseURL: base, Identity: identity.Token, Key: key}, nil
}

type authorizeRequest struct {
	AnyGrant  bool     `json:"anyGrant"`
	Caller    string   `json:"caller"`
	Vehicle   string   `json:"vehicle"`
	Abilities []string `json:"abilities"`
}

// Authorize implements Authorizer.
func (h *OrgHost) Authorize(ctx context.Context, caller, vehicle string, abilities []string) (*delegation.Coverage, error) {
	token, err := h.Identity(ctx)
	if err != nil {
		return nil, fmt.Errorf("%w: vt's identity token: %w", ErrUnavailable, err)
	}
	body, err := json.Marshal(authorizeRequest{AnyGrant: true, Caller: caller, Vehicle: vehicle, Abilities: abilities})
	if err != nil {
		return nil, err
	}
	url := strings.TrimRight(h.BaseURL, "/") + "/authorize"
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(body))
	if err != nil {
		return nil, err
	}
	proof, err := h.Key.Proof(http.MethodPost, url, token, time.Now())
	if err != nil {
		return nil, fmt.Errorf("%w: DPoP proof: %w", ErrUnavailable, err)
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", dpop.TokenType+" "+token)
	req.Header.Set(dpop.HeaderName, proof)
	client := h.HTTP
	if client == nil {
		client = &http.Client{Timeout: 10 * time.Second}
	}
	resp, err := client.Do(req)
	if err != nil {
		return nil, fmt.Errorf("%w: org host: %w", ErrUnavailable, err)
	}
	defer func() { _ = resp.Body.Close() }()
	data, err := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if err != nil {
		return nil, fmt.Errorf("%w: org host: %w", ErrUnavailable, err)
	}

	if resp.StatusCode == http.StatusOK {
		var cov delegation.Coverage
		if err := json.Unmarshal(data, &cov); err != nil {
			return nil, fmt.Errorf("%w: org host answer: %w", ErrUnavailable, err)
		}
		return &cov, nil
	}
	var refusal struct {
		Error string `json:"error"`
		Code  string `json:"code"`
	}
	_ = json.Unmarshal(data, &refusal)
	if resp.StatusCode == http.StatusForbidden && refusal.Code != "" {
		return nil, &Refusal{Code: refusal.Code, Message: refusal.Error}
	}
	// Includes a 403 with no code, which is the host refusing vt itself (not
	// configured as an issuer): an outage, not the owner's lack of a grant.
	return nil, fmt.Errorf("%w: org host: %s: %s", ErrUnavailable, resp.Status, strings.TrimSpace(string(data)))
}

var _ Authorizer = (*OrgHost)(nil)

// loadKey reads a PEM P-256 private key, SEC 1 or PKCS #8.
func loadKey(path string) (*ecdsa.PrivateKey, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("reading vt's key: %w", err)
	}
	block, _ := pem.Decode(data)
	if block == nil {
		return nil, fmt.Errorf("%s holds no PEM block", path)
	}
	if k, err := x509.ParseECPrivateKey(block.Bytes); err == nil {
		return k, nil
	}
	k, err := x509.ParsePKCS8PrivateKey(block.Bytes)
	if err != nil {
		return nil, fmt.Errorf("parsing %s: %w", path, err)
	}
	ec, ok := k.(*ecdsa.PrivateKey)
	if !ok {
		return nil, fmt.Errorf("%s is not an ECDSA key", path)
	}
	return ec, nil
}
