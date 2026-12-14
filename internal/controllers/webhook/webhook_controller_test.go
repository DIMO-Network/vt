//go:generate go tool mockgen -source=webhook_controller.go -destination=webhook_controller_mock_test.go -package=webhook
package webhook

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"os"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/DIMO-Network/server-garage/pkg/fibercommon"
	"github.com/DIMO-Network/vt/internal/auth"
	"github.com/DIMO-Network/vt/internal/db/models"
	"github.com/DIMO-Network/vt/internal/safetransport"
	"github.com/DIMO-Network/vt/internal/services/triggersrepo"
	"github.com/DIMO-Network/vt/internal/signals"
	"github.com/aarondl/null/v8"
	"github.com/gofiber/fiber/v2"
	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"
)

func TestMain(m *testing.M) {
	// Ensure the application's HTTP client (which uses the default transport)
	// accepts the self-signed certificate used by the TLS test server.
	if transport, ok := http.DefaultTransport.(*http.Transport); ok {
		// Clone or initialize TLS config and skip verification for tests.
		tlsCfg := transport.TLSClientConfig
		if tlsCfg == nil {
			tlsCfg = &tls.Config{}
		}
		tlsCfg.InsecureSkipVerify = true //nolint:gosec // test-only: allow self-signed cert from httptest server
		transport.TLSClientConfig = tlsCfg
	}

	flag.Parse()
	os.Exit(m.Run())
}

func TestWebhookController_RegisterWebhook(t *testing.T) {
	t.Parallel()

	t.Run("successful webhook registration", func(t *testing.T) {
		controller, mockRepo, _ := newWebhookControllerAndMocks(t)

		app := newApp()
		owner := "did:dimo:owner1234567890abcdef"
		app.Use(tokenInjector(owner))
		app.Post("/webhooks", controller.RegisterWebhook)

		// Setup test server for webhook verification
		testServer := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.WriteHeader(http.StatusOK)
			_, _ = fmt.Fprint(w, "test-token")
		}))
		defer testServer.Close()

		payload := RegisterWebhookRequest{
			Service:           triggersrepo.ServiceSignal,
			MetricName:        "vss.speed",
			Condition:         "valueNumber > 55",
			CoolDownPeriod:    30,
			Description:       "Speed alert webhook",
			DisplayName:       "Speed Alert",
			TargetURL:         testServer.URL,
			Status:            "enabled",
			VerificationToken: "test-token",
		}

		expectedTrigger := &models.Trigger{
			ID:             "test-trigger-id",
			Service:        triggersrepo.ServiceSignal,
			MetricName:     "vss.speed",
			Condition:      "valueNumber > 55",
			TargetURI:      testServer.URL,
			Status:         "enabled",
			Description:    null.StringFrom("Speed alert webhook"),
			CooldownPeriod: 30,
			DisplayName:    "Speed Alert",
		}

		mockRepo.EXPECT().
			CreateTrigger(gomock.Any(), gomock.Any()).
			Return(expectedTrigger, nil).
			Times(1)

		body, _ := json.Marshal(payload)
		req := httptest.NewRequest(http.MethodPost, "/webhooks", bytes.NewReader(body))
		req.Header.Set("Content-Type", "application/json")

		resp, err := app.Test(req)
		require.NoError(t, err)
		defer resp.Body.Close() //nolint:errcheck // fine for tests

		if !assert.Equal(t, fiber.StatusCreated, resp.StatusCode) {
			body, _ := io.ReadAll(resp.Body)
			t.Log(string(body))
			return
		}

		var response RegisterWebhookResponse
		err = json.NewDecoder(resp.Body).Decode(&response)
		require.NoError(t, err)
		assert.Equal(t, "test-trigger-id", response.ID)
		assert.Equal(t, "Webhook registered successfully", response.Message)
	})

	t.Run("invalid request payload", func(t *testing.T) {
		controller, _, _ := newWebhookControllerAndMocks(t)

		app := newApp()
		owner := "did:dimo:owner1234567890abcdef"
		app.Use(tokenInjector(owner))
		app.Post("/webhooks", controller.RegisterWebhook)

		req := httptest.NewRequest(http.MethodPost, "/webhooks", bytes.NewReader([]byte("invalid json")))
		req.Header.Set("Content-Type", "application/json")

		resp, err := app.Test(req)
		require.NoError(t, err)
		defer resp.Body.Close() //nolint:errcheck // fine for tests

		assert.Equal(t, fiber.StatusBadRequest, resp.StatusCode)
	})

	t.Run("invalid target URL", func(t *testing.T) {
		controller, _, _ := newWebhookControllerAndMocks(t)

		app := newApp()
		owner := "did:dimo:owner1234567890abcdef"
		app.Use(tokenInjector(owner))
		app.Post("/webhooks", controller.RegisterWebhook)

		payload := RegisterWebhookRequest{
			Service:           triggersrepo.ServiceSignal,
			MetricName:        "vss.speed",
			Condition:         "valueNumber > 55",
			CoolDownPeriod:    30,
			TargetURL:         "http://example.com", // Invalid: not HTTPS
			Status:            "enabled",
			VerificationToken: "test-token",
		}

		body, _ := json.Marshal(payload)
		req := httptest.NewRequest(http.MethodPost, "/webhooks", bytes.NewReader(body))
		req.Header.Set("Content-Type", "application/json")

		resp, err := app.Test(req)
		require.NoError(t, err)
		defer resp.Body.Close() //nolint:errcheck // fine for tests

		if !assert.Equal(t, fiber.StatusBadRequest, resp.StatusCode) {
			body, _ := io.ReadAll(resp.Body)
			t.Log(string(body))
			return
		}
	})

	t.Run("invalid service name", func(t *testing.T) {
		controller, _, _ := newWebhookControllerAndMocks(t)

		app := newApp()
		owner := "did:dimo:owner1234567890abcdef"
		app.Use(tokenInjector(owner))
		app.Post("/webhooks", controller.RegisterWebhook)

		payload := RegisterWebhookRequest{
			Service:           "invalid.service",
			MetricName:        "speed",
			Condition:         "valueNumber > 55",
			CoolDownPeriod:    30,
			TargetURL:         "https://example.com",
			Status:            "enabled",
			VerificationToken: "test-token",
		}

		body, _ := json.Marshal(payload)
		req := httptest.NewRequest(http.MethodPost, "/webhooks", bytes.NewReader(body))
		req.Header.Set("Content-Type", "application/json")

		resp, err := app.Test(req)
		require.NoError(t, err)
		defer resp.Body.Close() //nolint:errcheck // fine for tests

		assert.Equal(t, fiber.StatusBadRequest, resp.StatusCode)
	})

	t.Run("webhook verification failure", func(t *testing.T) {
		controller, _, _ := newWebhookControllerAndMocks(t)

		app := newApp()
		owner := "did:dimo:owner1234567890abcdef"
		app.Use(tokenInjector(owner))
		app.Post("/webhooks", controller.RegisterWebhook)

		// Setup test server that returns wrong token
		testServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.WriteHeader(http.StatusOK)
			_, _ = fmt.Fprint(w, "wrong-token")
		}))
		defer testServer.Close()

		payload := RegisterWebhookRequest{
			Service:           triggersrepo.ServiceSignal,
			MetricName:        "vss.speed",
			Condition:         "valueNumber > 55",
			CoolDownPeriod:    30,
			TargetURL:         testServer.URL,
			Status:            "enabled",
			VerificationToken: "expected-token",
		}

		body, _ := json.Marshal(payload)
		req := httptest.NewRequest(http.MethodPost, "/webhooks", bytes.NewReader(body))
		req.Header.Set("Content-Type", "application/json")

		resp, err := app.Test(req)
		require.NoError(t, err)
		defer resp.Body.Close() //nolint:errcheck // fine for tests

		assert.Equal(t, fiber.StatusBadRequest, resp.StatusCode)
	})
}

func TestWebhookController_RegisterWebhook_SSRF(t *testing.T) {
	t.Parallel()

	var hits atomic.Int32
	tlsServer := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		hits.Add(1)
		w.WriteHeader(http.StatusOK)
		_, _ = fmt.Fprint(w, "test-token")
	}))
	defer tlsServer.Close()
	_, port, err := net.SplitHostPort(tlsServer.Listener.Addr().String())
	require.NoError(t, err)

	tests := []struct {
		name      string
		targetURL string
		wantMsg   string
	}{
		{"not https", "http://example.com/hook", "must be HTTPS"},
		{"credentials in URL", "https://user:pass@example.com/hook", "must not contain credentials"},
		{"RFC 1918 literal", "https://10.0.64.189:3000/hook", "public internet address"},
		{"cloud metadata literal", "https://169.254.169.254/latest/meta-data", "public internet address"},
		{"loopback literal", "https://127.0.0.1:" + port, "public internet address"},
		{"IPv6 loopback literal", "https://[::1]:8443/hook", "public internet address"},
		{"IPv4-mapped IPv6 loopback", "https://[::ffff:127.0.0.1]:8443/hook", "public internet address"},
		{"NAT64 of RFC 1918", "https://[64:ff9b::a00:1]/hook", "public internet address"},
		{"CGNAT literal", "https://100.64.0.1/hook", "public internet address"},
		{"unspecified address", "https://0.0.0.0:8080/hook", "public internet address"},
		{"hostname resolving to private IP", "https://internal.example/hook", "public internet address"},
		{"hostname resolving to metadata IP", "https://metadata.example/hook", "public internet address"},
		{"hostname with any private IP", "https://cluster.example/hook", "public internet address"},
		{"unresolvable hostname", "https://nope.example/hook", "could not be resolved"},
		// Passes the registration check (fake DNS says public), but the dialer
		// sees the real 127.0.0.1 and refuses the verification request.
		{"DNS rebinding caught at dial time", "https://localhost:" + port, "public internet address"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			// No allowlist: production behaviour.
			controller, _, _ := newWebhookControllerWithAllowlist(t, nil)
			app := newApp()
			app.Use(tokenInjector("did:dimo:owner1234567890abcdef"))
			app.Post("/webhooks", controller.RegisterWebhook)

			payload := RegisterWebhookRequest{
				Service:           triggersrepo.ServiceSignal,
				MetricName:        "vss.speed",
				Condition:         "valueNumber > 55",
				CoolDownPeriod:    30,
				TargetURL:         tt.targetURL,
				Status:            "enabled",
				VerificationToken: "test-token",
			}
			body, _ := json.Marshal(payload)
			req := httptest.NewRequest(http.MethodPost, "/webhooks", bytes.NewReader(body))
			req.Header.Set("Content-Type", "application/json")

			resp, err := app.Test(req)
			require.NoError(t, err)
			defer resp.Body.Close() //nolint:errcheck // fine for tests

			respBody, _ := io.ReadAll(resp.Body)
			assert.Equal(t, fiber.StatusBadRequest, resp.StatusCode, string(respBody))
			assert.True(t, strings.Contains(string(respBody), tt.wantMsg), "body %q should contain %q", respBody, tt.wantMsg)
		})
	}

	assert.Zero(t, hits.Load(), "no request may reach the loopback server")
}

func TestWebhookController_RegisterWebhook_TruncatesEchoedToken(t *testing.T) {
	t.Parallel()

	long := strings.Repeat("A", 3000) + "SECRET-TAIL"
	testServer := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = fmt.Fprint(w, long)
	}))
	defer testServer.Close()

	controller, _, _ := newWebhookControllerAndMocks(t)
	app := newApp()
	app.Use(tokenInjector("did:dimo:owner1234567890abcdef"))
	app.Post("/webhooks", controller.RegisterWebhook)

	payload := RegisterWebhookRequest{
		Service:           triggersrepo.ServiceSignal,
		MetricName:        "vss.speed",
		Condition:         "valueNumber > 55",
		CoolDownPeriod:    30,
		TargetURL:         testServer.URL,
		Status:            "enabled",
		VerificationToken: "expected-token",
	}
	body, _ := json.Marshal(payload)
	req := httptest.NewRequest(http.MethodPost, "/webhooks", bytes.NewReader(body))
	req.Header.Set("Content-Type", "application/json")

	resp, err := app.Test(req)
	require.NoError(t, err)
	defer resp.Body.Close() //nolint:errcheck // fine for tests

	respBody, _ := io.ReadAll(resp.Body)
	assert.Equal(t, fiber.StatusBadRequest, resp.StatusCode)
	assert.Contains(t, string(respBody), "verification token mismatch")
	assert.NotContains(t, string(respBody), "SECRET-TAIL")
	assert.NotContains(t, string(respBody), strings.Repeat("A", 257), "at most 256 chars of the response may be echoed")
}

func TestWebhookController_UpdateWebhook_SSRF(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name      string
		targetURL string
	}{
		{"RFC 1918 literal", "https://10.0.30.233:8080/hook"},
		{"cloud metadata literal", "https://169.254.169.254/latest/meta-data"},
		{"hostname resolving to private IP", "https://internal.example/hook"},
		{"credentials in URL", "https://user:pass@example.com/hook"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			controller, mockRepo, _ := newWebhookControllerWithAllowlist(t, nil)
			app := newApp()
			owner := "did:dimo:owner1234567890abcdef"
			app.Use(tokenInjector(owner))
			app.Put("/webhooks/:webhookId", controller.UpdateWebhook)

			triggerID := uuid.New().String()
			mockRepo.EXPECT().
				GetTriggerByIDAndOwner(gomock.Any(), triggerID, gomock.Any()).
				Return(&models.Trigger{ID: triggerID, TargetURI: "https://example.com/webhook", OwnerDid: owner}, nil).
				Times(1)
			// UpdateTrigger must not be called.

			targetURL := tt.targetURL
			body, _ := json.Marshal(UpdateWebhookRequest{TargetURL: &targetURL, VerificationToken: ref("test-token")})
			req := httptest.NewRequest(http.MethodPut, "/webhooks/"+triggerID, bytes.NewReader(body))
			req.Header.Set("Content-Type", "application/json")

			resp, err := app.Test(req)
			require.NoError(t, err)
			defer resp.Body.Close() //nolint:errcheck // fine for tests
			assert.Equal(t, fiber.StatusBadRequest, resp.StatusCode)
		})
	}

	t.Run("public hostname passes the URL check but still needs a verification token", func(t *testing.T) {
		t.Parallel()
		controller, mockRepo, _ := newWebhookControllerWithAllowlist(t, nil)
		app := newApp()
		owner := "did:dimo:owner1234567890abcdef"
		app.Use(tokenInjector(owner))
		app.Put("/webhooks/:webhookId", controller.UpdateWebhook)

		triggerID := uuid.New().String()
		mockRepo.EXPECT().
			GetTriggerByIDAndOwner(gomock.Any(), triggerID, gomock.Any()).
			Return(&models.Trigger{ID: triggerID, TargetURI: "https://example.com/webhook", OwnerDid: owner}, nil).
			Times(1)
		// UpdateTrigger must not be called.

		targetURL := "https://example.com/new-hook"
		body, _ := json.Marshal(UpdateWebhookRequest{TargetURL: &targetURL})
		req := httptest.NewRequest(http.MethodPut, "/webhooks/"+triggerID, bytes.NewReader(body))
		req.Header.Set("Content-Type", "application/json")

		resp, err := app.Test(req)
		require.NoError(t, err)
		defer resp.Body.Close() //nolint:errcheck // fine for tests
		respBody, _ := io.ReadAll(resp.Body)
		assert.Equal(t, fiber.StatusBadRequest, resp.StatusCode, string(respBody))
		assert.Contains(t, string(respBody), errMsgVerificationTokenRequired)
	})
}

func TestWebhookController_ListWebhooks(t *testing.T) {
	t.Parallel()

	t.Run("successful list", func(t *testing.T) {
		controller, mockRepo, _ := newWebhookControllerAndMocks(t)

		app := newApp()
		owner := "did:dimo:owner1234567890abcdef"
		app.Use(tokenInjector(owner))
		app.Get("/webhooks", controller.ListWebhooks)

		triggers := []*models.Trigger{
			{
				ID:             "trigger-1",
				Service:        triggersrepo.ServiceSignal,
				MetricName:     "vss.speed",
				Condition:      "valueNumber > 55",
				TargetURI:      "https://example.com/webhook",
				Status:         "enabled",
				Description:    null.StringFrom("Speed alert"),
				CooldownPeriod: 30,
				DisplayName:    "Speed Alert",
				FailureCount:   0,
			},
		}

		mockRepo.EXPECT().
			GetTriggersByOwner(gomock.Any(), gomock.Any()).
			Return(triggers, nil).
			Times(1)

		req := httptest.NewRequest(http.MethodGet, "/webhooks", nil)

		resp, err := app.Test(req)
		require.NoError(t, err)
		defer resp.Body.Close() //nolint:errcheck // fine for tests

		assert.Equal(t, fiber.StatusOK, resp.StatusCode)

		var webhooks []WebhookView
		err = json.NewDecoder(resp.Body).Decode(&webhooks)
		require.NoError(t, err)
		assert.Len(t, webhooks, 1)
		assert.Equal(t, "trigger-1", webhooks[0].ID)
		assert.Equal(t, "vss.speed", webhooks[0].MetricName)
	})

	t.Run("empty list", func(t *testing.T) {
		controller, mockRepo, _ := newWebhookControllerAndMocks(t)

		app := newApp()
		owner := "did:dimo:owner1234567890abcdef"
		app.Use(tokenInjector(owner))
		app.Get("/webhooks", controller.ListWebhooks)

		mockRepo.EXPECT().
			GetTriggersByOwner(gomock.Any(), gomock.Any()).
			Return([]*models.Trigger{}, nil).
			Times(1)

		req := httptest.NewRequest(http.MethodGet, "/webhooks", nil)

		resp, err := app.Test(req)
		require.NoError(t, err)
		defer resp.Body.Close() //nolint:errcheck // fine for tests

		assert.Equal(t, fiber.StatusOK, resp.StatusCode)

		var webhooks []WebhookView
		err = json.NewDecoder(resp.Body).Decode(&webhooks)
		require.NoError(t, err)
		assert.Len(t, webhooks, 0)
	})
}

func TestWebhookController_UpdateWebhook(t *testing.T) {
	t.Parallel()

	const (
		currentURLPath = "/current"
		newURLPath     = "/new"
		goodToken      = "test-token"
	)

	tests := []struct {
		name string
		// payload builds the request; newURL is the verification server's URL
		// for the new target, currentURL is the URL already stored.
		payload func(currentURL, newURL string) UpdateWebhookRequest
		// challengeStatus and challengeBody are what the new target returns.
		challengeStatus int
		challengeBody   string
		wantStatus      int
		wantMsg         string
		wantProbes      int32
		// wantSaved is the target URL that must be saved; empty means no save.
		wantSaved func(currentURL, newURL string) string
	}{
		{
			name: "URL change without verificationToken is rejected",
			payload: func(_, newURL string) UpdateWebhookRequest {
				return UpdateWebhookRequest{TargetURL: &newURL}
			},
			wantStatus: fiber.StatusBadRequest,
			wantMsg:    errMsgVerificationTokenRequired,
			wantProbes: 0,
		},
		{
			name: "URL change with empty verificationToken is rejected",
			payload: func(_, newURL string) UpdateWebhookRequest {
				return UpdateWebhookRequest{TargetURL: &newURL, VerificationToken: ref("")}
			},
			wantStatus: fiber.StatusBadRequest,
			wantMsg:    errMsgVerificationTokenRequired,
			wantProbes: 0,
		},
		{
			name: "URL change with mismatched challenge response is rejected",
			payload: func(_, newURL string) UpdateWebhookRequest {
				return UpdateWebhookRequest{TargetURL: &newURL, VerificationToken: ref(goodToken)}
			},
			challengeStatus: http.StatusOK,
			challengeBody:   "someone-elses-token",
			wantStatus:      fiber.StatusBadRequest,
			wantMsg:         "verification token mismatch",
			wantProbes:      1,
		},
		{
			name: "URL change with non-200 challenge response is rejected",
			payload: func(_, newURL string) UpdateWebhookRequest {
				return UpdateWebhookRequest{TargetURL: &newURL, VerificationToken: ref(goodToken)}
			},
			challengeStatus: http.StatusNotFound,
			challengeBody:   goodToken,
			wantStatus:      fiber.StatusBadRequest,
			wantMsg:         "did not return status 200",
			wantProbes:      1,
		},
		{
			name: "URL change with passing challenge is saved",
			payload: func(_, newURL string) UpdateWebhookRequest {
				return UpdateWebhookRequest{TargetURL: &newURL, VerificationToken: ref(goodToken)}
			},
			challengeStatus: http.StatusOK,
			challengeBody:   goodToken,
			wantStatus:      fiber.StatusOK,
			wantProbes:      1,
			wantSaved:       func(_, newURL string) string { return newURL },
		},
		{
			name: "URL change that fails other validation does not probe the URL",
			payload: func(_, newURL string) UpdateWebhookRequest {
				return UpdateWebhookRequest{TargetURL: &newURL, VerificationToken: ref(goodToken), Status: ref("bogus")}
			},
			challengeStatus: http.StatusOK,
			challengeBody:   goodToken,
			wantStatus:      fiber.StatusBadRequest,
			wantMsg:         "Invalid status",
			wantProbes:      0,
		},
		{
			name: "non-URL update needs no verificationToken",
			payload: func(_, _ string) UpdateWebhookRequest {
				return UpdateWebhookRequest{Condition: ref("valueNumber > 60"), Description: ref("updated")}
			},
			wantStatus: fiber.StatusOK,
			wantProbes: 0,
			wantSaved:  func(currentURL, _ string) string { return currentURL },
		},
		{
			name: "resending the current URL needs no verificationToken",
			payload: func(currentURL, _ string) UpdateWebhookRequest {
				return UpdateWebhookRequest{TargetURL: &currentURL, Status: ref("disabled")}
			},
			wantStatus: fiber.StatusOK,
			wantProbes: 0,
			wantSaved:  func(currentURL, _ string) string { return currentURL },
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			var probes atomic.Int32
			server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path == newURLPath {
					probes.Add(1)
				}
				status := tt.challengeStatus
				if status == 0 {
					status = http.StatusOK
				}
				w.WriteHeader(status)
				_, _ = fmt.Fprint(w, tt.challengeBody)
			}))
			defer server.Close()
			currentURL := server.URL + currentURLPath
			newURL := server.URL + newURLPath

			controller, mockRepo, mockCache := newWebhookControllerAndMocks(t)
			app := newApp()
			owner := "did:dimo:owner1234567890abcdef"
			app.Use(tokenInjector(owner))
			app.Put("/webhooks/:webhookId", controller.UpdateWebhook)

			triggerID := uuid.New().String()
			mockRepo.EXPECT().
				GetTriggerByIDAndOwner(gomock.Any(), triggerID, owner).
				Return(&models.Trigger{
					ID:             triggerID,
					OwnerDid:       owner,
					Service:        triggersrepo.ServiceSignal,
					MetricName:     "vss.speed",
					Condition:      "valueNumber > 55",
					TargetURI:      currentURL,
					Status:         "enabled",
					CooldownPeriod: 30,
					FailureCount:   5,
				}, nil).
				Times(1)
			if tt.wantSaved != nil {
				wantURL := tt.wantSaved(currentURL, newURL)
				mockRepo.EXPECT().
					UpdateTrigger(gomock.Any(), gomock.Any()).
					DoAndReturn(func(_ context.Context, trigger *models.Trigger) error {
						assert.Equal(t, wantURL, trigger.TargetURI)
						assert.Equal(t, 0, trigger.FailureCount)
						return nil
					}).
					Times(1)
				mockCache.EXPECT().ScheduleRefresh(gomock.Any()).Times(1)
			}
			// Otherwise UpdateTrigger must not be called; gomock fails on it.

			body, _ := json.Marshal(tt.payload(currentURL, newURL))
			req := httptest.NewRequest(http.MethodPut, "/webhooks/"+triggerID, bytes.NewReader(body))
			req.Header.Set("Content-Type", "application/json")

			resp, err := app.Test(req, 15_000)
			require.NoError(t, err)
			defer resp.Body.Close() //nolint:errcheck // fine for tests
			respBody, _ := io.ReadAll(resp.Body)

			assert.Equal(t, tt.wantStatus, resp.StatusCode, string(respBody))
			if tt.wantMsg != "" {
				assert.Contains(t, string(respBody), tt.wantMsg)
			}
			assert.Equal(t, tt.wantProbes, probes.Load(), "verification requests sent to the new URL")
			if tt.wantStatus == fiber.StatusOK {
				var response UpdateWebhookResponse
				require.NoError(t, json.Unmarshal(respBody, &response))
				assert.Equal(t, triggerID, response.ID)
				assert.Equal(t, "Webhook updated successfully", response.Message)
			}
		})
	}

	t.Run("invalid webhook id", func(t *testing.T) {
		t.Parallel()
		controller, _, _ := newWebhookControllerAndMocks(t)
		app := newApp()
		app.Use(tokenInjector("did:dimo:owner1234567890abcdef"))
		app.Put("/webhooks/:webhookId", controller.UpdateWebhook)

		body, _ := json.Marshal(UpdateWebhookRequest{Description: ref("x")})
		req := httptest.NewRequest(http.MethodPut, "/webhooks/not-a-uuid", bytes.NewReader(body))
		req.Header.Set("Content-Type", "application/json")

		resp, err := app.Test(req)
		require.NoError(t, err)
		defer resp.Body.Close() //nolint:errcheck // fine for tests
		assert.Equal(t, fiber.StatusBadRequest, resp.StatusCode)
	})
}

func TestWebhookController_DeleteWebhook(t *testing.T) {
	t.Parallel()

	t.Run("successful delete", func(t *testing.T) {
		controller, mockRepo, mockCache := newWebhookControllerAndMocks(t)

		triggerID := uuid.New().String()
		app := newApp()
		owner := "did:dimo:owner1234567890abcdef"
		app.Use(tokenInjector(owner))
		app.Delete("/webhooks/:webhookId", controller.DeleteWebhook)

		mockRepo.EXPECT().
			GetTriggerByIDAndOwner(gomock.Any(), triggerID, gomock.Any()).
			Return(&models.Trigger{
				ID:       triggerID,
				OwnerDid: owner,
			}, nil).
			Times(1)

		mockRepo.EXPECT().
			DeleteTrigger(gomock.Any(), triggerID, gomock.Any()).
			Return(nil).
			Times(1)

		mockCache.EXPECT().
			ScheduleRefresh(gomock.Any()).
			Times(1)

		req := httptest.NewRequest(http.MethodDelete, "/webhooks/"+triggerID, nil)

		resp, err := app.Test(req)
		require.NoError(t, err)
		defer resp.Body.Close() //nolint:errcheck // fine for tests

		assert.Equal(t, fiber.StatusOK, resp.StatusCode)

		var response GenericResponse
		err = json.NewDecoder(resp.Body).Decode(&response)
		require.NoError(t, err)
		assert.Equal(t, "Webhook deleted successfully", response.Message)
	})
}

func TestWebhookController_GetSignalNames(t *testing.T) {
	t.Parallel()

	t.Run("successful get signal names", func(t *testing.T) {
		controller, _, _ := newWebhookControllerAndMocks(t)

		app := newApp()
		owner := "did:dimo:owner1234567890abcdef"
		app.Use(tokenInjector(owner))
		app.Get("/signals", controller.GetSignalNames)

		req := httptest.NewRequest(http.MethodGet, "/signals", nil)

		resp, err := app.Test(req)
		require.NoError(t, err)
		defer resp.Body.Close() //nolint:errcheck // fine for tests

		assert.Equal(t, fiber.StatusOK, resp.StatusCode)

		var signals []signals.SignalDefinition
		err = json.NewDecoder(resp.Body).Decode(&signals)
		require.NoError(t, err)
		assert.NotEmpty(t, signals)
	})
}

// Helper function to inject a test token into the fiber context
// tokenInjector marks every request as authenticated as owner, as
// auth.Middleware does once a token has passed its checks.
func tokenInjector(owner string) fiber.Handler {
	return func(c *fiber.Ctx) error {
		c.Locals(auth.CallerKey, owner)
		return c.Next()
	}
}

func newApp() *fiber.App {
	app := fiber.New(fiber.Config{
		ErrorHandler: func(c *fiber.Ctx, err error) error {
			return fibercommon.ErrorHandler(c, err)
		},
		DisableStartupMessage: true,
	})
	return app
}

// testResolver is a fixed DNS table so URL validation needs no network.
type testResolver map[string][]netip.Addr

func (r testResolver) LookupNetIP(_ context.Context, _, host string) ([]netip.Addr, error) {
	addrs, ok := r[host]
	if !ok {
		return nil, fmt.Errorf("lookup %s: no such host", host)
	}
	return addrs, nil
}

var testDNS = testResolver{
	"example.com":      {netip.MustParseAddr("93.184.215.14")},
	"internal.example": {netip.MustParseAddr("10.0.64.189")},
	"metadata.example": {netip.MustParseAddr("169.254.169.254")},
	"cluster.example":  {netip.MustParseAddr("172.20.0.10"), netip.MustParseAddr("93.184.215.14")},
	// "localhost" claims a public address here but the dialer resolves the
	// real one (127.0.0.1): simulates DNS rebinding after validation.
	"localhost": {netip.MustParseAddr("93.184.215.14")},
}

// newWebhookControllerAndMocks returns a controller whose policy allows
// loopback, so the httptest servers can stand in for public endpoints.
func newWebhookControllerAndMocks(t *testing.T) (*WebhookController, *MockRepository, *MockWebhookCache) {
	return newWebhookControllerWithAllowlist(t, []string{"127.0.0.0/8"})
}

func newWebhookControllerWithAllowlist(t *testing.T, allowedCIDRs []string) (*WebhookController, *MockRepository, *MockWebhookCache) {
	ctrl := gomock.NewController(t)
	mockRepo := NewMockRepository(ctrl)
	mockCache := NewMockWebhookCache(ctrl)
	policy, err := safetransport.NewPolicy(allowedCIDRs, safetransport.WithResolver(testDNS))
	require.NoError(t, err)
	controller, err := NewWebhookController(mockRepo, mockCache, 0, policy)
	require.NoError(t, err)
	return controller, mockRepo, mockCache
}

func ref[T any](v T) *T {
	return &v
}
