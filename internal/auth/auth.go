// Package auth answers "which DID is making this request, and for what".
//
// A caller signs in at dauth as its DID and presents the identity token under
// the DPoP scheme, with a fresh proof for the request from the key the token
// is bound to (RFC 9449). The checks are the ones every service that takes
// these tokens makes: the signature against dauth's sign-in keys, exp, the
// issuer, this service as the audience, a scope that covers the request, and
// the proof. The audience is what keeps a token signed in for some other
// service from managing webhooks here, and the proof is what makes a copied
// token useless without its key.
package auth

import (
	"errors"
	"fmt"
	"net/http"
	"slices"
	"strings"

	"github.com/DIMO-Network/did-directory/pkg/dpop"
	"github.com/DIMO-Network/did-directory/pkg/identity"
	"github.com/DIMO-Network/server-garage/pkg/richerrors"
	"github.com/DIMO-Network/vt/internal/config"
	"github.com/DIMO-Network/vt/internal/did"
	jwtware "github.com/gofiber/contrib/jwt"
	"github.com/gofiber/fiber/v2"
	"github.com/golang-jwt/jwt/v5"
)

const (
	// tokenKey is the Fiber context key the verified token is kept under.
	tokenKey = "identity_token"
	// CallerKey is the Fiber context key of the caller's DID, set once every
	// check has passed. Read it with Caller.
	CallerKey = "caller_did"
)

// Claims is the identity token profile (did-directory pkg/identity): the
// registered claims, the scope the DID signed in for and the key the token is
// bound to.
type Claims struct {
	jwt.RegisteredClaims
	Scope string                 `json:"scope"`
	Cnf   *identity.Confirmation `json:"cnf"`
}

// Middleware authenticates every request it fronts and stores the caller's
// DID for Caller. Reads take the read scope and anything else the write
// scope.
//
// A proof is accepted once. The record of accepted proofs is per process, so
// with several replicas a captured proof could be replayed against another
// replica while it is still fresh; the request it would repeat is the one the
// caller already made.
func Middleware(settings *config.Settings) fiber.Handler {
	v := &verifier{
		issuer:   settings.IdentityIssuer,
		audience: strings.TrimRight(settings.PublicURL, "/"),
		proofs:   dpop.NewVerifier(),
	}
	return jwtware.New(jwtware.Config{
		JWKSetURLs:     []string{settings.IdentityJWKSURL},
		Claims:         &Claims{},
		ContextKey:     tokenKey,
		AuthScheme:     dpop.TokenType,
		SuccessHandler: v.check,
	})
}

type verifier struct {
	issuer   string
	audience string
	proofs   *dpop.Verifier
}

// check runs after the signature and expiry have been verified.
func (v *verifier) check(c *fiber.Ctx) error {
	token, ok := c.Locals(tokenKey).(*jwt.Token)
	if !ok {
		return unauthenticated("no identity token")
	}
	claims, ok := token.Claims.(*Claims)
	if !ok {
		return unauthenticated("unreadable identity token")
	}
	if token.Method.Alg() != jwt.SigningMethodRS256.Alg() {
		return unauthenticated("token must be RS256")
	}
	if claims.ExpiresAt == nil {
		return unauthenticated("token has no expiry")
	}
	if claims.Issuer != v.issuer {
		return unauthenticated("wrong issuer")
	}
	if !slices.ContainsFunc(claims.Audience, func(aud string) bool { return strings.TrimRight(aud, "/") == v.audience }) {
		return unauthenticated("token is not for this service (aud)")
	}
	if !did.Valid(claims.Subject) {
		return unauthenticated("sub must be a DID")
	}
	scopes, err := identity.ParseScope(claims.Scope)
	if err != nil {
		return unauthenticated(err.Error())
	}
	if claims.Cnf == nil || claims.Cnf.JKT == "" {
		return unauthenticated("token is not bound to a key (cnf.jkt)")
	}
	want := identity.ScopeWrite
	if c.Method() == http.MethodGet || c.Method() == http.MethodHead {
		want = identity.ScopeRead
	}
	if !slices.Contains(scopes, want) {
		return richerrors.Error{
			Code:        http.StatusForbidden,
			Err:         fmt.Errorf("insufficient_scope: %s needs %q, token has %q", c.Method(), want, claims.Scope),
			ExternalMsg: fmt.Sprintf("insufficient_scope: this request needs the %q scope", want),
		}
	}

	// The proof is checked last: it is single-use, and a request refused for
	// its token should not spend it.
	proof := c.Get(dpop.HeaderName)
	if proof == "" {
		return unauthenticated("a DPoP proof header is required")
	}
	// The proof names this service's public URL and the path as it was sent;
	// the query is not part of what a proof covers.
	path, _, _ := strings.Cut(c.OriginalURL(), "?")
	jkt, err := v.proofs.Verify(proof, c.Method(), v.audience+path, token.Raw)
	if err != nil {
		if !errors.Is(err, dpop.ErrInvalid) {
			// The replay cache is full: this service's capacity, not the
			// caller's credentials. The same request may pass on retry.
			return richerrors.Error{
				Code:        http.StatusServiceUnavailable,
				Err:         err,
				ExternalMsg: "authentication temporarily unavailable",
			}
		}
		return unauthenticated(err.Error())
	}
	if jkt != claims.Cnf.JKT {
		return unauthenticated("the DPoP proof is not from the key the token is bound to")
	}

	c.Locals(CallerKey, claims.Subject)
	return c.Next()
}

func unauthenticated(reason string) error {
	return richerrors.Error{
		Code:        http.StatusUnauthorized,
		Err:         errors.New(reason),
		ExternalMsg: "unauthenticated: " + reason,
	}
}

// Caller returns the DID the request was authenticated as.
func Caller(c *fiber.Ctx) (string, error) {
	caller, ok := c.Locals(CallerKey).(string)
	if !ok || caller == "" {
		return "", richerrors.Error{
			Code:        http.StatusInternalServerError,
			Err:         errors.New("no authenticated caller in the request context"),
			ExternalMsg: "failed to read the caller's identity",
		}
	}
	return caller, nil
}
