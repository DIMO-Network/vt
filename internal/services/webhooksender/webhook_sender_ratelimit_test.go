package webhooksender

import (
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/DIMO-Network/cloudevent"
	"github.com/DIMO-Network/vt/internal/controllers/webhook"
	"github.com/DIMO-Network/vt/internal/db/models"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestSendWebhook_429IsRateLimitedNotPermanent pins the scale-review #15
// sentinel: a 429 response must wrap ErrRateLimited (distinct from both
// ErrPermanent and ErrUnreachable) so the dispatcher can skip its in-worker
// retry and treat the outcome as a receiver-requested shed rather than a
// delivery failure (adversarial review F1). It must NOT be ErrPermanent -
// the receiver will recover once the fleet backs off. The parsed Retry-After
// hint rides the error as RateLimitedError so the dispatcher can log it.
func TestSendWebhook_429IsRateLimitedNotPermanent(t *testing.T) {
	t.Parallel()
	testServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Retry-After", "30")
		w.WriteHeader(http.StatusTooManyRequests)
	}))
	defer testServer.Close()

	sender := NewWebhookSender(unguardedClient())
	err := sender.SendWebhook(t.Context(), &models.Trigger{TargetURI: testServer.URL}, &cloudevent.CloudEvent[webhook.WebhookPayload]{})
	require.Error(t, err)
	assert.True(t, errors.Is(err, ErrRateLimited), "429 must wrap ErrRateLimited")
	assert.False(t, errors.Is(err, ErrPermanent), "429 is not permanent - the receiver recovers when we back off")
	assert.False(t, errors.Is(err, ErrUnreachable), "the host responded; it is not unreachable")

	var rl *RateLimitedError
	require.True(t, errors.As(err, &rl), "429 must carry RateLimitedError for the Retry-After hint")
	assert.Equal(t, 30*time.Second, rl.RetryAfter, "the Retry-After hint must be parsed onto the error")
}

// TestSendWebhook_408And425StayRetryable: only 429 gets the new sentinel;
// 408 (Request Timeout) and 425 (Too Early) keep their existing in-worker
// retry behavior - retryable, neither permanent nor rate-limited.
func TestSendWebhook_408And425StayRetryable(t *testing.T) {
	t.Parallel()
	for _, code := range []int{http.StatusRequestTimeout, http.StatusTooEarly} {
		testServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(code)
		}))
		sender := NewWebhookSender(unguardedClient())
		err := sender.SendWebhook(t.Context(), &models.Trigger{TargetURI: testServer.URL}, &cloudevent.CloudEvent[webhook.WebhookPayload]{})
		require.Error(t, err)
		assert.False(t, errors.Is(err, ErrRateLimited), "status %d must not be classified rate-limited", code)
		assert.False(t, errors.Is(err, ErrPermanent), "status %d must stay retryable", code)
		testServer.Close()
	}
}

// TestParseRetryAfter covers both RFC 9110 forms: delay-seconds and
// HTTP-date. Full Retry-After-scheduled retry is out of scope (we log it);
// parsing still has to be right for the log to be useful.
func TestParseRetryAfter(t *testing.T) {
	t.Parallel()
	d, ok := parseRetryAfter("30")
	require.True(t, ok)
	assert.Equal(t, "30s", d.String())

	_, ok = parseRetryAfter("Wed, 21 Oct 2043 07:28:00 GMT")
	assert.True(t, ok, "HTTP-date form must parse")

	_, ok = parseRetryAfter("not-a-value")
	assert.False(t, ok)
}

// unguardedClient is a plain client for httptest servers on loopback, which
// the SSRF-guarded default client refuses.
func unguardedClient() *http.Client {
	return &http.Client{Timeout: defaultWebhookTimeout}
}
