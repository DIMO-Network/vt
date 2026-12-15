package webhooksender

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/DIMO-Network/cloudevent"
	"github.com/DIMO-Network/server-garage/pkg/richerrors"
	"github.com/DIMO-Network/vt/internal/controllers/webhook"
	"github.com/DIMO-Network/vt/internal/db/models"
	"github.com/DIMO-Network/vt/internal/safetransport"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestWebhookSender_SendWebhook(t *testing.T) {
	t.Parallel()

	t.Run("successful webhook delivery", func(t *testing.T) {
		// Setup test server
		testServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			// Verify request headers
			assert.Equal(t, "application/json", r.Header.Get("Content-Type"))
			assert.Equal(t, "DIMO-Webhook/1.0", r.Header.Get("User-Agent"))
			assert.Equal(t, http.MethodPost, r.Method)

			// Verify payload can be parsed
			body, err := io.ReadAll(r.Body)
			require.NoError(t, err)

			var payload cloudevent.CloudEvent[webhook.WebhookPayload]
			err = json.Unmarshal(body, &payload)
			require.NoError(t, err)
			assert.Equal(t, "test-webhook-id", payload.Data.WebhookID)

			w.WriteHeader(http.StatusOK)
			_, _ = fmt.Fprint(w, "success")
		}))
		defer testServer.Close()

		sender := newLoopbackSender(t)
		trigger := &models.Trigger{
			ID:        "test-webhook-id",
			TargetURI: testServer.URL,
			OwnerDid:  "did:dimo:owner1234",
		}

		payload := createTestPayload("test-webhook-id")
		ctx := context.Background()

		err := sender.SendWebhook(ctx, trigger, payload)
		assert.NoError(t, err)
	})

	t.Run("webhook returns 400 error", func(t *testing.T) {
		testServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.WriteHeader(http.StatusBadRequest)
			_, _ = fmt.Fprint(w, "invalid request")
		}))
		defer testServer.Close()

		sender := newLoopbackSender(t)
		trigger := &models.Trigger{
			ID:        "test-webhook-id",
			TargetURI: testServer.URL,
		}

		payload := createTestPayload("test-webhook-id")
		ctx := context.Background()

		err := sender.SendWebhook(ctx, trigger, payload)
		require.Error(t, err)

		// Should be a webhook failure error
		richErr, ok := richerrors.AsRichError(err)
		require.True(t, ok)
		assert.Equal(t, WebhookFailureCode, richErr.Code)
	})

	t.Run("webhook returns 500 error", func(t *testing.T) {
		testServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.WriteHeader(http.StatusInternalServerError)
			_, _ = fmt.Fprint(w, "server error")
		}))
		defer testServer.Close()

		sender := newLoopbackSender(t)
		trigger := &models.Trigger{
			ID:        "test-webhook-id",
			TargetURI: testServer.URL,
		}

		payload := createTestPayload("test-webhook-id")
		ctx := context.Background()

		err := sender.SendWebhook(ctx, trigger, payload)
		require.Error(t, err)

		richErr, ok := richerrors.AsRichError(err)
		require.True(t, ok)
		assert.Equal(t, WebhookFailureCode, richErr.Code)
	})

	t.Run("network connection failure", func(t *testing.T) {
		sender := newLoopbackSender(t)
		trigger := &models.Trigger{
			ID:        "test-webhook-id",
			TargetURI: "http://invalid.localhost:0", // Invalid endpoint
		}

		payload := createTestPayload("test-webhook-id")
		ctx := context.Background()

		err := sender.SendWebhook(ctx, trigger, payload)
		require.Error(t, err)

		richErr, ok := richerrors.AsRichError(err)
		require.True(t, ok)
		assert.Equal(t, WebhookFailureCode, richErr.Code)
	})

	t.Run("invalid URL format", func(t *testing.T) {
		sender := newLoopbackSender(t)
		trigger := &models.Trigger{
			ID:        "test-webhook-id",
			TargetURI: "://invalid-url", // Invalid URL format
		}

		payload := createTestPayload("test-webhook-id")
		ctx := context.Background()

		err := sender.SendWebhook(ctx, trigger, payload)
		require.Error(t, err)
		richErr, ok := richerrors.AsRichError(err)
		require.True(t, ok)
		assert.Equal(t, WebhookFailureCode, richErr.Code)
	})

	t.Run("request timeout", func(t *testing.T) {
		// Setup server that delays response longer than client timeout
		testServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			time.Sleep(100 * time.Millisecond) // Delay longer than client timeout
			w.WriteHeader(http.StatusOK)
		}))
		defer testServer.Close()

		// Create client with very short timeout
		client := &http.Client{
			Timeout: 10 * time.Millisecond,
		}
		sender := NewWebhookSender(client)

		trigger := &models.Trigger{
			ID:        "test-webhook-id",
			TargetURI: testServer.URL,
		}

		payload := createTestPayload("test-webhook-id")
		ctx := context.Background()

		err := sender.SendWebhook(ctx, trigger, payload)
		require.Error(t, err)

		richErr, ok := richerrors.AsRichError(err)
		require.True(t, ok)
		assert.Equal(t, WebhookFailureCode, richErr.Code)
	})

	t.Run("context cancellation", func(t *testing.T) {
		testServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			time.Sleep(100 * time.Millisecond) // Delay to allow context cancellation
			w.WriteHeader(http.StatusOK)
		}))
		defer testServer.Close()

		sender := newLoopbackSender(t)
		trigger := &models.Trigger{
			ID:        "test-webhook-id",
			TargetURI: testServer.URL,
		}

		payload := createTestPayload("test-webhook-id")
		ctx, cancel := context.WithCancel(context.Background())

		// Cancel context after a short delay
		go func() {
			time.Sleep(10 * time.Millisecond)
			cancel()
		}()

		err := sender.SendWebhook(ctx, trigger, payload)
		require.Error(t, err)

		richErr, ok := richerrors.AsRichError(err)
		require.True(t, ok)
		assert.Equal(t, WebhookFailureCode, richErr.Code)
	})

	t.Run("large response body is truncated", func(t *testing.T) {
		largeResponse := strings.Repeat("x", 2048) // Larger than maxResponseBodySize
		testServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.WriteHeader(http.StatusBadRequest)
			_, _ = fmt.Fprint(w, largeResponse)
		}))
		defer testServer.Close()

		sender := newLoopbackSender(t)
		trigger := &models.Trigger{
			ID:        "test-webhook-id",
			TargetURI: testServer.URL,
		}

		payload := createTestPayload("test-webhook-id")
		ctx := context.Background()

		err := sender.SendWebhook(ctx, trigger, payload)
		require.Error(t, err)

		// Error message should contain truncated response (limited by maxResponseBodySize)
		assert.Contains(t, err.Error(), "webhook returned status code 400")
		// The full large response should not be in the error (should be truncated).
		// Buffer accommodates the "webhook permanent failure:" wrap added for 400.
		assert.True(t, len(err.Error()) <= maxResponseBodySize+128, "Response should be truncated")
	})

	t.Run("HTTPS server with custom client", func(t *testing.T) {
		testServer := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.WriteHeader(http.StatusOK)
			_, _ = fmt.Fprint(w, "success")
		}))
		defer testServer.Close()

		// Create client that accepts self-signed certificates
		client := &http.Client{
			Transport: &http.Transport{
				TLSClientConfig: &tls.Config{InsecureSkipVerify: true}, //nolint:gosec // test only
			},
		}

		sender := NewWebhookSender(client)
		trigger := &models.Trigger{
			ID:        "test-webhook-id",
			TargetURI: testServer.URL,
		}

		payload := createTestPayload("test-webhook-id")
		ctx := context.Background()

		err := sender.SendWebhook(ctx, trigger, payload)
		assert.NoError(t, err)
	})

	t.Run("successful 201 response", func(t *testing.T) {
		testServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.WriteHeader(http.StatusCreated) // 201 is still success
			_, _ = fmt.Fprint(w, "created")
		}))
		defer testServer.Close()

		sender := newLoopbackSender(t)
		trigger := &models.Trigger{
			ID:        "test-webhook-id",
			TargetURI: testServer.URL,
		}

		payload := createTestPayload("test-webhook-id")
		ctx := context.Background()

		err := sender.SendWebhook(ctx, trigger, payload)
		assert.NoError(t, err)
	})

	t.Run("empty response body on error", func(t *testing.T) {
		testServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.WriteHeader(http.StatusNotFound)
			// No response body
		}))
		defer testServer.Close()

		sender := newLoopbackSender(t)
		trigger := &models.Trigger{
			ID:        "test-webhook-id",
			TargetURI: testServer.URL,
		}

		payload := createTestPayload("test-webhook-id")
		ctx := context.Background()

		err := sender.SendWebhook(ctx, trigger, payload)
		require.Error(t, err)

		richErr, ok := richerrors.AsRichError(err)
		require.True(t, ok)
		assert.Equal(t, WebhookFailureCode, richErr.Code)
	})
}

func TestNewWebhookSender(t *testing.T) {
	t.Parallel()

	t.Run("with nil client creates default", func(t *testing.T) {
		sender := NewWebhookSender(nil)
		require.NotNil(t, sender)
		require.NotNil(t, sender.client)
		assert.Equal(t, defaultWebhookTimeout, sender.client.Timeout)
	})

	t.Run("with custom client uses provided", func(t *testing.T) {
		customTimeout := 5 * time.Second
		customClient := &http.Client{
			Timeout: customTimeout,
		}

		sender := NewWebhookSender(customClient)
		require.NotNil(t, sender)
		assert.Equal(t, customClient, sender.client)
		assert.Equal(t, customTimeout, sender.client.Timeout)
	})
}

func TestWebhookSender_SSRFGuard(t *testing.T) {
	t.Parallel()

	t.Run("default sender refuses loopback target", func(t *testing.T) {
		t.Parallel()
		var hits atomic.Int32
		testServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			hits.Add(1)
			w.WriteHeader(http.StatusOK)
		}))
		defer testServer.Close()

		sender := NewWebhookSender(nil)
		trigger := &models.Trigger{ID: "test-webhook-id", TargetURI: testServer.URL}

		err := sender.SendWebhook(context.Background(), trigger, createTestPayload("test-webhook-id"))
		require.Error(t, err)
		require.ErrorIs(t, err, safetransport.ErrBlockedAddress)
		richErr, ok := richerrors.AsRichError(err)
		require.True(t, ok)
		assert.Equal(t, WebhookFailureCode, richErr.Code, "blocked targets count as webhook failures")
		assert.Zero(t, hits.Load())
	})

	t.Run("sender built from a strict policy refuses metadata address", func(t *testing.T) {
		t.Parallel()
		sender := NewWebhookSender(NewClient(safetransport.Strict()))
		trigger := &models.Trigger{ID: "test-webhook-id", TargetURI: "http://169.254.169.254/latest/meta-data/"}

		err := sender.SendWebhook(context.Background(), trigger, createTestPayload("test-webhook-id"))
		require.ErrorIs(t, err, safetransport.ErrBlockedAddress)
	})

	t.Run("redirect to a blocked address is refused", func(t *testing.T) {
		t.Parallel()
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

		redirector := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			http.Redirect(w, r, internal.URL, http.StatusTemporaryRedirect)
		}))
		defer redirector.Close()

		// 127.0.0.0/8 (the redirector) is allowed; ::1 (the target) is not.
		sender := newLoopbackSender(t)
		trigger := &models.Trigger{ID: "test-webhook-id", TargetURI: redirector.URL}

		err = sender.SendWebhook(context.Background(), trigger, createTestPayload("test-webhook-id"))
		require.ErrorIs(t, err, safetransport.ErrBlockedAddress)
		assert.Zero(t, internalHits.Load())
	})

	t.Run("redirect chain is capped", func(t *testing.T) {
		t.Parallel()
		var hits atomic.Int32
		var loop *httptest.Server
		loop = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			hits.Add(1)
			http.Redirect(w, r, loop.URL+"/next", http.StatusTemporaryRedirect)
		}))
		defer loop.Close()

		sender := newLoopbackSender(t)
		trigger := &models.Trigger{ID: "test-webhook-id", TargetURI: loop.URL}

		err := sender.SendWebhook(context.Background(), trigger, createTestPayload("test-webhook-id"))
		require.Error(t, err)
		assert.LessOrEqual(t, hits.Load(), int32(4), "initial request plus at most 3 redirects")
	})

	t.Run("delivery client keeps the tuned pool and ignores proxy env", func(t *testing.T) {
		t.Parallel()
		client := NewClient(safetransport.Strict())
		tr, ok := client.Transport.(*http.Transport)
		require.True(t, ok)
		assert.Nil(t, tr.Proxy, "proxy env must not route around the dial check")
		assert.Equal(t, 64, tr.MaxIdleConnsPerHost)
		assert.NotNil(t, client.CheckRedirect)
		assert.Equal(t, defaultWebhookTimeout, client.Timeout)
	})
}

// newLoopbackSender returns a sender whose SSRF guard allows 127.0.0.0/8 so
// httptest servers can stand in for public endpoints.
func newLoopbackSender(t *testing.T) *WebhookSender {
	t.Helper()
	policy, err := safetransport.NewPolicy([]string{"127.0.0.0/8"})
	require.NoError(t, err)
	return NewWebhookSender(NewClient(policy))
}

// Helper function to create test webhook payload
func createTestPayload(webhookID string) *cloudevent.CloudEvent[webhook.WebhookPayload] {
	assetDID := "did:dimo:veh1"

	return &cloudevent.CloudEvent[webhook.WebhookPayload]{
		CloudEventHeader: cloudevent.CloudEventHeader{
			ID:              "test-event-id",
			Source:          "vt",
			Subject:         assetDID,
			Time:            time.Now().UTC(),
			DataContentType: "application/json",
			DataVersion:     "signals/v1.0",
			Type:            "dimo.trigger",
			SpecVersion:     "1.0",
		},
		Data: webhook.WebhookPayload{
			Service:     "signals",
			MetricName:  "vss.speed",
			WebhookID:   webhookID,
			WebhookName: "Test Webhook",
			AssetDID:    assetDID,
			Condition:   "valueNumber > 55",
		},
	}
}

// A receiver that answers 200 with a body must not cost a new connection per
// delivery: the transport only reuses a connection whose body was read to EOF.
func TestWebhookSender_ReusesConnectionWhenReceiverSendsBody(t *testing.T) {
	t.Parallel()
	for _, status := range []int{http.StatusOK, http.StatusBadRequest} {
		t.Run(http.StatusText(status), func(t *testing.T) {
			t.Parallel()
			var newConns atomic.Int32
			srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.WriteHeader(status)
				_, _ = fmt.Fprint(w, strings.Repeat("x", 4096))
			}))
			srv.Config.ConnState = func(_ net.Conn, s http.ConnState) {
				if s == http.StateNew {
					newConns.Add(1)
				}
			}
			srv.Start()
			defer srv.Close()

			sender := newLoopbackSender(t)
			trigger := &models.Trigger{ID: "reuse", TargetURI: srv.URL, OwnerDid: "did:dimo:owner1234"}
			for range 5 {
				_ = sender.SendWebhook(context.Background(), trigger, createTestPayload("reuse"))
			}
			assert.Equal(t, int32(1), newConns.Load(), "every delivery after the first should reuse the connection")
		})
	}
}
