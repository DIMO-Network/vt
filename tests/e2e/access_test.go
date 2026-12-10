package e2e_test

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"testing"

	"github.com/DIMO-Network/vt/internal/app"
	"github.com/DIMO-Network/vt/internal/controllers/webhook"
	"github.com/DIMO-Network/vt/internal/services/triggersrepo"
	"github.com/DIMO-Network/vt/tests"
	"github.com/rs/zerolog"
	"github.com/stretchr/testify/require"
)

// Who may call the API, whose webhooks they see, and which vehicles they may
// subscribe: the identity token and the org host's answer, end to end.
func TestAPIAccess(t *testing.T) {
	t.Parallel()
	tc := GetTestServices(t)
	servers, err := app.CreateServers(t.Context(), &tc.Settings, zerolog.New(os.Stdout))
	require.NoError(t, err)
	receiver := NewWebhookReceiver()
	t.Cleanup(receiver.Close)

	send := func(t *testing.T, method, path string, body []byte, sign func(*http.Request)) (int, string) {
		t.Helper()
		req, err := newRequest(t.Context(), method, path, bytes.NewReader(body))
		require.NoError(t, err)
		req.Header.Set("Content-Type", "application/json")
		if sign != nil {
			sign(req)
		}
		resp, err := servers.Application.Test(req, -1)
		require.NoError(t, err)
		defer resp.Body.Close() //nolint:errcheck // fine for tests
		data, err := io.ReadAll(resp.Body)
		require.NoError(t, err)
		return resp.StatusCode, string(data)
	}

	owner := tc.Auth.NewDeveloper(t, tests.RandomDID(t), tc.Settings.PublicURL)
	as := func(d *developer) func(*http.Request) {
		return func(req *http.Request) { d.Authorize(t, req) }
	}

	registration, err := json.Marshal(webhook.RegisterWebhookRequest{
		Service:           triggersrepo.ServiceSignal,
		MetricName:        "vss.speed",
		Condition:         "valueNumber > 20",
		Description:       "access e2e",
		TargetURL:         receiver.URL(),
		Status:            triggersrepo.StatusEnabled,
		VerificationToken: "test-verification-token",
	})
	require.NoError(t, err)
	status, body := send(t, http.MethodPost, "/v1/webhooks", registration, as(owner))
	require.Equal(t, http.StatusCreated, status, body)
	var created struct {
		ID string `json:"id"`
	}
	require.NoError(t, json.Unmarshal([]byte(body), &created))
	require.NotEmpty(t, created.ID)

	t.Run("no token", func(t *testing.T) {
		status, body := send(t, http.MethodGet, "/v1/webhooks", nil, nil)
		require.GreaterOrEqual(t, status, 400, body)
		require.Less(t, status, 500, body)
		require.NotContains(t, body, created.ID)
	})

	t.Run("the token as a bearer token", func(t *testing.T) {
		status, body := send(t, http.MethodGet, "/v1/webhooks", nil, func(req *http.Request) {
			req.Header.Set("Authorization", "Bearer "+owner.token)
		})
		require.GreaterOrEqual(t, status, 400, body)
		require.Less(t, status, 500, body)
		require.NotContains(t, body, created.ID)
	})

	t.Run("a token for another service", func(t *testing.T) {
		// Signed in at the same dauth, as the same DID, for the org host.
		elsewhere := tc.Auth.NewDeveloper(t, owner.DID, tc.Settings.OrgHostURL)
		elsewhere.publicURL = tc.Settings.PublicURL
		status, body := send(t, http.MethodGet, "/v1/webhooks", nil, as(elsewhere))
		require.Equal(t, http.StatusUnauthorized, status, body)
		require.NotContains(t, body, created.ID)
	})

	t.Run("another developer does not see the webhook", func(t *testing.T) {
		other := tc.Auth.NewDeveloper(t, tests.RandomDID(t), tc.Settings.PublicURL)
		tc.OrgHost.SetAccess(other.DID, true)

		status, body := send(t, http.MethodGet, "/v1/webhooks", nil, as(other))
		require.Equal(t, http.StatusOK, status, body)
		require.NotContains(t, body, created.ID)

		status, body = send(t, http.MethodPost, fmt.Sprintf("/v1/webhooks/%s/subscribe/%s", created.ID, tests.RandomDID(t)), nil, as(other))
		require.Equal(t, http.StatusNotFound, status, body)

		status, body = send(t, http.MethodDelete, "/v1/webhooks/"+created.ID, nil, as(other))
		require.Equal(t, http.StatusNotFound, status, body)

		status, body = send(t, http.MethodGet, "/v1/webhooks", nil, as(owner))
		require.Equal(t, http.StatusOK, status, body)
		require.Contains(t, body, created.ID, "the owner still has it")
	})

	t.Run("a vehicle the owner has no grant over", func(t *testing.T) {
		vehicle := tests.RandomDID(t)
		status, body := send(t, http.MethodPost, fmt.Sprintf("/v1/webhooks/%s/subscribe/%s", created.ID, vehicle), nil, as(owner))
		require.Equal(t, http.StatusForbidden, status, body)

		status, body = send(t, http.MethodGet, "/v1/webhooks/"+created.ID, nil, as(owner))
		require.Equal(t, http.StatusOK, status, body)
		require.NotContains(t, body, vehicle, "nothing was subscribed")
	})
}
