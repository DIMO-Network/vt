package webhook

import (
	"bytes"
	"database/sql"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"

	"github.com/DIMO-Network/server-garage/pkg/richerrors"
	"github.com/DIMO-Network/vt/internal/db/models"
	"github.com/DIMO-Network/vt/internal/safetransport"
	"github.com/DIMO-Network/vt/internal/services/triggersrepo"
	"github.com/gofiber/fiber/v2"
	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"
)

const (
	ownershipCaller = "did:dimo:00000000000000000000000000ca11e0"
	ownershipOwner  = "did:dimo:000000000000000000000000000beef0"
	ownershipAsset  = "did:dimo:veh12345"
)

// ownershipTestApp wires every webhook route the way app.go does, backed by
// strict mocks: any repository or access call that a test does not expect
// fails the test.
type ownershipTestApp struct {
	app               *fiber.App
	repo              *MockRepository
	verificationProbe *atomic.Int32
	verificationURL   string
}

func newOwnershipTestApp(t *testing.T, caller string) *ownershipTestApp {
	t.Helper()
	ctrl := gomock.NewController(t)
	repo := NewMockRepository(ctrl)
	cache := NewMockWebhookCache(ctrl)
	access := NewMockAccessChecker(ctrl)

	policy, err := safetransport.NewPolicy([]string{"127.0.0.0/8"}, safetransport.WithResolver(testDNS))
	require.NoError(t, err)
	webhookController, err := NewWebhookController(repo, cache, 0, policy)
	require.NoError(t, err)
	subController := NewVehicleSubscriptionController(repo, access, cache)

	var probes atomic.Int32
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		probes.Add(1)
		w.WriteHeader(http.StatusOK)
		_, _ = fmt.Fprint(w, "test-token")
	}))
	t.Cleanup(server.Close)

	app := newApp()
	app.Use(tokenInjector(caller))
	app.Get("/v1/webhooks", webhookController.ListWebhooks)
	app.Get("/v1/webhooks/:webhookId", subController.ListVehiclesForWebhook)
	app.Put("/v1/webhooks/:webhookId", webhookController.UpdateWebhook)
	app.Delete("/v1/webhooks/:webhookId", webhookController.DeleteWebhook)
	app.Post("/v1/webhooks/:webhookId/rotate-secret", webhookController.RotateSigningSecret)
	app.Post("/v1/webhooks/:webhookId/subscribe/list", subController.SubscribeVehiclesFromList)
	app.Post("/v1/webhooks/:webhookId/subscribe/:assetDID", subController.AssignVehicleToWebhook)
	app.Delete("/v1/webhooks/:webhookId/unsubscribe/list", subController.UnsubscribeVehiclesFromList)
	app.Delete("/v1/webhooks/:webhookId/unsubscribe/all", subController.UnsubscribeAllVehiclesFromWebhook)
	app.Delete("/v1/webhooks/:webhookId/unsubscribe/:assetDID", subController.RemoveVehicleFromWebhook)
	app.Get("/v1/webhooks/vehicles/:assetDID", subController.ListSubscriptions)

	return &ownershipTestApp{
		app:               app,
		repo:              repo,
		verificationProbe: &probes,
		verificationURL:   server.URL + "/new-target",
	}
}

// webhookIDEndpoint is an endpoint that acts on a webhook named in the path.
type webhookIDEndpoint struct {
	name   string
	method string
	path   func(webhookID string) string
	body   func(a *ownershipTestApp) any
}

// ownerCheckedEndpoints are the endpoints that load the webhook through
// ownerCheck before acting.
func ownerCheckedEndpoints() []webhookIDEndpoint {
	listBody := func(*ownershipTestApp) any {
		return VehicleListRequest{AssetDIDs: []string{ownershipAsset}}
	}
	return []webhookIDEndpoint{
		{
			name:   "GET webhook vehicles",
			method: http.MethodGet,
			path:   func(id string) string { return "/v1/webhooks/" + id },
		},
		{
			name:   "PUT webhook (non-URL change)",
			method: http.MethodPut,
			path:   func(id string) string { return "/v1/webhooks/" + id },
			body:   func(*ownershipTestApp) any { return UpdateWebhookRequest{Status: ref("disabled")} },
		},
		{
			name:   "PUT webhook (URL change with token)",
			method: http.MethodPut,
			path:   func(id string) string { return "/v1/webhooks/" + id },
			body: func(a *ownershipTestApp) any {
				return UpdateWebhookRequest{TargetURL: &a.verificationURL, VerificationToken: ref("test-token")}
			},
		},
		{
			name:   "DELETE webhook",
			method: http.MethodDelete,
			path:   func(id string) string { return "/v1/webhooks/" + id },
		},
		{
			name:   "POST subscribe vehicle",
			method: http.MethodPost,
			path:   func(id string) string { return "/v1/webhooks/" + id + "/subscribe/" + ownershipAsset },
		},
		{
			name:   "POST subscribe list",
			method: http.MethodPost,
			path:   func(id string) string { return "/v1/webhooks/" + id + "/subscribe/list" },
			body:   listBody,
		},
		{
			name:   "DELETE unsubscribe vehicle",
			method: http.MethodDelete,
			path:   func(id string) string { return "/v1/webhooks/" + id + "/unsubscribe/" + ownershipAsset },
		},
		{
			name:   "DELETE unsubscribe list",
			method: http.MethodDelete,
			path:   func(id string) string { return "/v1/webhooks/" + id + "/unsubscribe/list" },
			body:   listBody,
		},
		{
			name:   "DELETE unsubscribe all",
			method: http.MethodDelete,
			path:   func(id string) string { return "/v1/webhooks/" + id + "/unsubscribe/all" },
		},
	}
}

var rotateSecretEndpoint = webhookIDEndpoint{
	name:   "POST rotate secret",
	method: http.MethodPost,
	path:   func(id string) string { return "/v1/webhooks/" + id + "/rotate-secret" },
}

func doOwnershipRequest(t *testing.T, a *ownershipTestApp, ep webhookIDEndpoint, webhookID string) (int, string) {
	t.Helper()
	var reqBody io.Reader
	if ep.body != nil {
		b, err := json.Marshal(ep.body(a))
		require.NoError(t, err)
		reqBody = bytes.NewReader(b)
	}
	req := httptest.NewRequest(ep.method, ep.path(webhookID), reqBody)
	if reqBody != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := a.app.Test(req, 15_000)
	require.NoError(t, err)
	defer resp.Body.Close() //nolint:errcheck // fine for tests
	respBody, _ := io.ReadAll(resp.Body)
	return resp.StatusCode, string(respBody)
}

// TestWebhookIDEndpoints_CrossOwner checks that every endpoint taking a
// webhook ID loads the webhook scoped to the caller before doing anything
// else, and answers 404 for a webhook it does not own: no subscription,
// access, delete, update or verification call may happen.
func TestWebhookIDEndpoints_CrossOwner(t *testing.T) {
	t.Parallel()

	// How the repository answers a scoped lookup for someone else's webhook.
	lookups := []struct {
		name   string
		result func(webhookID string) (*models.Trigger, error)
	}{
		{
			// What the real repository does: the owner is part of the query.
			name: "scoped lookup finds nothing",
			result: func(string) (*models.Trigger, error) {
				return nil, richerrors.Error{ExternalMsg: "Webhook not found", Err: sql.ErrNoRows, Code: http.StatusNotFound}
			},
		},
		{
			// Defense in depth: even if a lookup returned another owner's
			// webhook, the handler must still refuse it.
			name: "lookup returns another owner's webhook",
			result: func(id string) (*models.Trigger, error) {
				return &models.Trigger{
					ID:         id,
					OwnerDid:   ownershipOwner,
					Service:    triggersrepo.ServiceSignal,
					MetricName: "vss.speed",
					Condition:  "valueNumber > 55",
					TargetURI:  "https://example.com/owner-hook",
					Status:     "enabled",
				}, nil
			},
		},
	}

	for _, lookup := range lookups {
		for _, ep := range ownerCheckedEndpoints() {
			t.Run(lookup.name+"/"+ep.name, func(t *testing.T) {
				t.Parallel()
				a := newOwnershipTestApp(t, ownershipCaller)
				webhookID := uuid.New().String()

				a.repo.EXPECT().
					GetTriggerByIDAndOwner(gomock.Any(), webhookID, ownershipCaller).
					DoAndReturn(func(_ any, id string, _ string) (*models.Trigger, error) {
						return lookup.result(id)
					}).
					Times(1)
				// No other mock call is expected: gomock fails the test on any.

				status, body := doOwnershipRequest(t, a, ep, webhookID)
				assert.Equal(t, http.StatusNotFound, status, body)
				assert.Contains(t, body, "Webhook not found")
				assert.NotContains(t, body, ownershipOwner)
				assert.NotContains(t, body, "owner-hook")
				assert.Zero(t, a.verificationProbe.Load(), "no verification request may be sent for a webhook the caller does not own")
			})
		}
	}

	t.Run("rotate secret", func(t *testing.T) {
		t.Parallel()
		// The rotation is scoped to the owner in the repository.
		a := newOwnershipTestApp(t, ownershipCaller)
		webhookID := uuid.New().String()
		a.repo.EXPECT().
			RotateSigningSecret(gomock.Any(), webhookID, ownershipCaller).
			Return("", richerrors.Error{ExternalMsg: "Webhook not found", Err: sql.ErrNoRows, Code: http.StatusNotFound}).
			Times(1)

		status, body := doOwnershipRequest(t, a, rotateSecretEndpoint, webhookID)
		assert.Equal(t, http.StatusNotFound, status, body)
		assert.NotContains(t, body, "signingSecret")
	})
}

// TestWebhookIDEndpoints_InvalidID checks that a malformed webhook ID is
// rejected before any lookup.
func TestWebhookIDEndpoints_InvalidID(t *testing.T) {
	t.Parallel()

	for _, ep := range append(ownerCheckedEndpoints(), rotateSecretEndpoint) {
		t.Run(ep.name, func(t *testing.T) {
			t.Parallel()
			a := newOwnershipTestApp(t, ownershipCaller)
			status, body := doOwnershipRequest(t, a, ep, "not-a-uuid")
			assert.Equal(t, http.StatusBadRequest, status, body)
		})
	}
}

// TestListEndpoints_ScopedToCaller checks that the list endpoints, which take
// no webhook ID, query by the caller only.
func TestListEndpoints_ScopedToCaller(t *testing.T) {
	t.Parallel()

	t.Run("GET webhooks", func(t *testing.T) {
		t.Parallel()
		a := newOwnershipTestApp(t, ownershipCaller)
		a.repo.EXPECT().GetTriggersByOwner(gomock.Any(), ownershipCaller).Return([]*models.Trigger{}, nil).Times(1)
		status, body := doOwnershipRequest(t, a, webhookIDEndpoint{
			method: http.MethodGet,
			path:   func(string) string { return "/v1/webhooks" },
		}, "")
		assert.Equal(t, http.StatusOK, status, body)
	})

	t.Run("GET vehicle subscriptions", func(t *testing.T) {
		t.Parallel()
		a := newOwnershipTestApp(t, ownershipCaller)
		a.repo.EXPECT().
			GetVehicleSubscriptionsByVehicleAndOwner(gomock.Any(), ownershipAsset, ownershipCaller).
			Return([]*models.VehicleSubscription{}, nil).
			Times(1)
		status, body := doOwnershipRequest(t, a, webhookIDEndpoint{
			method: http.MethodGet,
			path:   func(string) string { return "/v1/webhooks/vehicles/" + ownershipAsset },
		}, "")
		assert.Equal(t, http.StatusOK, status, body)
	})
}
