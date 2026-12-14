package webhooksender

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"time"

	"github.com/DIMO-Network/cloudevent"
	"github.com/DIMO-Network/server-garage/pkg/richerrors"
	"github.com/DIMO-Network/vt/internal/controllers/webhook"
	"github.com/DIMO-Network/vt/internal/db/models"
	vtnats "github.com/DIMO-Network/vt/internal/nats"
	"github.com/DIMO-Network/vt/internal/safetransport"
)

// signatureHeaders sign the request body using the trigger's signing_secret.
// Receivers verify with HMAC-SHA256(secret, timestamp + "." + body). The
// timestamp is included to give the receiver a replay window check (out-of-
// order delivery is fine; arbitrary-time replay is not). When the trigger's
// secret is null/empty (legacy rows pre-migration 00006), we skip signing -
// receivers should treat unsigned requests as an error.
func signatureHeaders(secret string, body []byte) (timestamp, signature string) {
	if secret == "" {
		return "", ""
	}
	timestamp = strconv.FormatInt(time.Now().Unix(), 10)
	mac := hmac.New(sha256.New, []byte(secret))
	mac.Write([]byte(timestamp))
	mac.Write([]byte{'.'})
	mac.Write(body)
	signature = hex.EncodeToString(mac.Sum(nil))
	return timestamp, signature
}

const (
	// WebhookFailureCode is the code returned when a webhook caused an error
	WebhookFailureCode = -1

	// Default timeout for webhook requests
	defaultWebhookTimeout = 30 * time.Second
	// Maximum response body size to read for error logging
	maxResponseBodySize = 1024
	// maxDrainBytes bounds how much of a response body is read and thrown away
	// so the connection can be reused. A receiver that sends more than this
	// costs a new connection; that is cheaper than reading it all.
	maxDrainBytes = 64 << 10
)

// ErrPermanent wraps receiver responses that retrying will never fix
// (most 4xx). The dispatcher checks for this with errors.Is and skips its
// in-worker retry loop, surfacing the failure immediately to onFailure so
// the FailureCount bookkeeping engages instead of burning the retry budget
// and per-host rate-limit tokens on a broken receiver.
var ErrPermanent = errors.New("webhook permanent failure")

// ErrUnreachable wraps a TRANSPORT-level send failure — the request never got an HTTP
// response (connection refused/reset, DNS failure, TLS handshake failure, dial/response
// timeout). It is distinct from an HTTP-status failure (the host responded, but that
// endpoint returned 4xx/5xx): the host circuit breaker must trip only on unreachability,
// so a single trigger's 5xx cannot fast-fail a healthy sibling trigger on the same host.
var ErrUnreachable = errors.New("webhook host unreachable")

// isRetryableStatus returns false for 4xx that won't recover on retry. We
// keep 408 (Request Timeout), 425 (Too Early), and 429 (Too Many Requests)
// retryable because they signal "try again later," not "request is broken."
// 5xx is always retryable.
func isRetryableStatus(code int) bool {
	if code < 400 {
		return true
	}
	if code >= 500 {
		return true
	}
	switch code {
	case http.StatusRequestTimeout, http.StatusTooEarly, http.StatusTooManyRequests:
		return true
	}
	return false
}

// WebhookSender handles all webhook delivery operations
type WebhookSender struct {
	client *http.Client
}

// NewClient returns the HTTP client for webhook delivery: policy's
// SSRF-guarded client (dial-time address check, no proxy, capped redirects)
// with a transport tuned for high-throughput dispatch. Go's
// MaxIdleConnsPerHost=2 default forces a new TCP+TLS handshake on the third
// concurrent request to a receiver, which dominates per-fire latency at any
// real production rate, so the keep-alive pool is widened.
func NewClient(policy *safetransport.Policy) *http.Client {
	client := policy.Client(defaultWebhookTimeout)
	tune(client.Transport.(*http.Transport))
	return client
}

// NewWebhookSender creates a WebhookSender. A nil client gets an SSRF-guarded
// client that blocks every internal address range. A non-nil client is used
// as is; production callers should build it with NewClient.
func NewWebhookSender(client *http.Client) *WebhookSender {
	if client == nil {
		client = NewClient(safetransport.Strict())
	}
	return &WebhookSender{
		client: client,
	}
}

// tune applies the production pool settings to t. We keep a generous
// per-host pool because a single popular receiver may handle many triggers
// across many vehicles, all from the same pod. The dialer and proxy settings
// installed by safetransport are left untouched.
func tune(t *http.Transport) {
	t.MaxIdleConns = 1024
	t.MaxIdleConnsPerHost = 64
	t.MaxConnsPerHost = 0 // 0 = unlimited; pool will reuse, not block
	t.IdleConnTimeout = 90 * time.Second
	t.TLSHandshakeTimeout = 10 * time.Second
	t.ResponseHeaderTimeout = 20 * time.Second
	t.ExpectContinueTimeout = 1 * time.Second
	t.ForceAttemptHTTP2 = true
}

// SendWebhook sends a webhook notification to the specified trigger
// Returns error for failures, nil for success
func (w *WebhookSender) SendWebhook(ctx context.Context, t *models.Trigger, payload *cloudevent.CloudEvent[webhook.WebhookPayload]) error {
	// Marshal payload
	body, err := json.Marshal(payload)
	if err != nil {
		return fmt.Errorf("failed to marshal webhook payload: %w", err)
	}

	// Create request
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, t.TargetURI, bytes.NewBuffer(body))
	if err != nil {
		var urlErr *url.Error
		if errors.As(err, &urlErr) {
			return richerrors.Error{
				Code: WebhookFailureCode,
				Err:  fmt.Errorf("invalid URL: %w", err),
			}
		}
		return fmt.Errorf("failed to create webhook request: %w", err)

	}

	// Set headers
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("User-Agent", "DIMO-Webhook/1.0")
	if trace := vtnats.TraceFromContext(ctx); trace != "" {
		req.Header.Set("X-DIMO-Trace-ID", trace)
	}
	if t.SigningSecret.Valid && t.SigningSecret.String != "" {
		ts, sig := signatureHeaders(t.SigningSecret.String, body)
		req.Header.Set("X-DIMO-Timestamp", ts)
		req.Header.Set("X-DIMO-Signature", sig)
		req.Header.Set("X-DIMO-Signature-Version", "v1")
	}

	// Send request
	resp, err := w.client.Do(req)
	if err != nil {
		return richerrors.Error{
			Code: WebhookFailureCode,
			Err:  fmt.Errorf("%w: failed to POST to webhook: %w", ErrUnreachable, err),
		}
	}
	defer drainAndClose(resp.Body)

	// Check status code
	if resp.StatusCode >= 400 {
		// Read response body for error details (limited size for security)
		respBody, _ := io.ReadAll(io.LimitReader(resp.Body, maxResponseBodySize))
		baseErr := fmt.Errorf("webhook returned status code %d: %s", resp.StatusCode, string(respBody))
		if !isRetryableStatus(resp.StatusCode) {
			// Wrap ErrPermanent so the dispatcher recognises this with
			// errors.Is and skips its retry loop. richerrors carries the
			// existing failure code untouched so FailureCount accounting
			// still engages.
			baseErr = fmt.Errorf("%w: %w", ErrPermanent, baseErr)
		}
		return richerrors.Error{
			Code: WebhookFailureCode,
			Err:  baseErr,
		}
	}

	return nil
}

// drainAndClose reads what is left of body, up to maxDrainBytes, then closes
// it. The transport returns a connection to the idle pool only when its body
// was read to EOF; closing it unread discards the connection, so the next
// delivery to that receiver dials and handshakes again.
func drainAndClose(body io.ReadCloser) {
	_, _ = io.Copy(io.Discard, io.LimitReader(body, maxDrainBytes))
	_ = body.Close()
}
