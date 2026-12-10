package e2e_test

import (
	"context"
	"crypto/tls"
	"io"
	"net/http"
	"os"
	"sync"
	"testing"

	"github.com/DIMO-Network/vt/internal/config"
	"github.com/DIMO-Network/vt/internal/safetransport"
	"github.com/DIMO-Network/vt/tests"
	"github.com/ethereum/go-ethereum/common"
	"github.com/rs/zerolog"
	"github.com/stretchr/testify/require"
)

var (
	testServices *TestServices
	servicesOnce sync.Once
)

type TestServices struct {
	Identity      *mockIdentityServer
	Auth          *mockAuthServer
	Postgres      *tests.TestContainer
	TokenExchange *mockTokenExchangeServer
	Settings      config.Settings
}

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
	// The webhook verification probe and delivery client are SSRF-guarded and
	// refuse to dial loopback. The e2e receivers run on 127.0.0.1, so relax the
	// guard for the test binary (mirrors WEBHOOK_ALLOW_PRIVATE_TARGETS in dev).
	safetransport.SetAllowPrivateTargets(true)

	code := m.Run()

	// Tear down the shared services once, after every test has finished. Keeping
	// them alive for the whole package run (rather than ref-counting per test) is
	// what makes the parallel e2e tests safe: nothing can terminate the shared
	// postgres container while another test still holds its connection settings.
	if testServices != nil {
		testServices.close()
	}
	os.Exit(code)
}

func (tc *TestServices) close() {
	if tc.Identity != nil {
		tc.Identity.Close()
	}
	if tc.Auth != nil {
		tc.Auth.Close()
	}
	if tc.TokenExchange != nil {
		tc.TokenExchange.Close()
	}
	if tc.Postgres != nil {
		tc.Postgres.Close()
	}
}

func GetTestServices(t *testing.T) *TestServices {
	t.Helper()
	tests.SkipIfNoDocker(t)
	servicesOnce.Do(func() {
		logger := zerolog.New(os.Stdout).Level(zerolog.WarnLevel)
		zerolog.DefaultContextLogger = &logger
		settings := config.Settings{
			Port:                8080,
			MonPort:             9090,
			JWKKeySetURL:        "http://127.0.0.1:3003/keys",
			VehicleNFTAddress:   common.HexToAddress("0xbA5738a18d83D41847dfFbDC6101d37C69c9B0cF"),
			DIMORegistryChainID: 137,
			Cache:               config.CacheSettings{DebounceTime: -1},
		}

		// Setup services
		testServices = &TestServices{
			Settings: settings,
		}
		var (
			wg    sync.WaitGroup
			dbErr error
		)
		waitForSetup(t, &wg, func(t *testing.T) {
			identity := setupIdentityServer(t)
			testServices.Identity = identity
			testServices.Settings.IdentityAPIURL = identity.URL()
		})
		waitForSetup(t, &wg, func(t *testing.T) {
			auth := setupAuthServer(t)
			testServices.Auth = auth
			testServices.Settings.JWKKeySetURL = auth.URL() + "/keys"
		})
		waitForSetup(t, &wg, func(_ *testing.T) {
			db, err := tests.NewTestContainer(context.Background())
			if err != nil {
				dbErr = err
				return
			}
			testServices.Postgres = db
			testServices.Settings.DB = db.Settings
		})
		waitForSetup(t, &wg, func(t *testing.T) {
			tokenExchange := NewTestTokenExchangeAPI(t)
			testServices.Settings.TokenExchangeGRPCAddr = tokenExchange.URL()
			testServices.TokenExchange = tokenExchange
		})
		wg.Wait()
		// require lives on the test goroutine (unlike the setup goroutines above),
		// so a container failure fails the triggering test cleanly.
		require.NoError(t, dbErr)
	})
	return testServices
}

func waitForSetup(t *testing.T, wg *sync.WaitGroup, setup func(*testing.T)) {
	wg.Add(1)
	go func() {
		defer wg.Done()
		setup(t)
	}()
}

// newRequest builds a request for the app's Test method. The URL is absolute so
// that the request carries a Host header: fasthttp 1.74 refuses an HTTP/1.1
// request without one.
func newRequest(ctx context.Context, method, path string, body io.Reader) (*http.Request, error) {
	return http.NewRequestWithContext(ctx, method, "http://vt.test"+path, body)
}
