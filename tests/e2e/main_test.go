package e2e_test

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"encoding/pem"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"sync"
	"testing"

	"github.com/DIMO-Network/vt/internal/config"
	"github.com/DIMO-Network/vt/internal/safetransport"
	"github.com/DIMO-Network/vt/tests"
	"github.com/rs/zerolog"
	"github.com/stretchr/testify/require"
)

var (
	testServices *TestServices
	servicesOnce sync.Once
)

// publicURL is the origin vt is told it is served at. newRequest sends every
// request there, so a developer's DPoP proof names the URL vt expects.
const publicURL = "http://vt.test"

// vtDID is the DID vt signs in as to ask the org host.
const vtDID = "did:dimo:vt-e2e"

type TestServices struct {
	Auth     *mockDauth
	OrgHost  *mockOrgHost
	Postgres *tests.TestContainer
	Settings config.Settings
	keyDir   string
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
	if tc.Auth != nil {
		tc.Auth.Close()
	}
	if tc.OrgHost != nil {
		tc.OrgHost.Close()
	}
	if tc.keyDir != "" {
		_ = os.RemoveAll(tc.keyDir)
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
			Port:      8080,
			MonPort:   9090,
			PublicURL: publicURL,
			DID:       vtDID,
			Cache:     config.CacheSettings{DebounceTime: -1},
		}

		// Setup services
		testServices = &TestServices{
			Settings: settings,
		}
		var (
			wg    sync.WaitGroup
			dbErr error
		)
		waitForSetup(t, &wg, func(_ *testing.T) {
			db, err := tests.NewTestContainer(context.Background())
			if err != nil {
				dbErr = err
				return
			}
			testServices.Postgres = db
			testServices.Settings.DB = db.Settings
		})

		// dauth and the org host, and the key vt signs in with. On the test
		// goroutine: they are quick, and the org host needs dauth.
		auth := setupDauth(t)
		testServices.Auth = auth
		testServices.Settings.DauthURL = auth.URL()
		testServices.Settings.IdentityIssuer = auth.Issuer()
		testServices.Settings.IdentityJWKSURL = auth.JWKSURL()
		orgHost := setupOrgHost(t, auth, vtDID)
		testServices.OrgHost = orgHost
		testServices.Settings.OrgHostURL = orgHost.URL()
		keyDir, keyFile := writeSigningKey(t)
		testServices.keyDir = keyDir
		testServices.Settings.KeyFile = keyFile

		wg.Wait()
		// require lives on the test goroutine (unlike the setup goroutines above),
		// so a container failure fails the triggering test cleanly.
		require.NoError(t, dbErr)
	})
	return testServices
}

// writeSigningKey writes a new P-256 key as PEM, as VT_KEY_FILE holds it. The
// directory outlives the test that happened to be first, so it is removed in
// close and not by t.TempDir.
func writeSigningKey(t *testing.T) (dir, file string) {
	t.Helper()
	priv, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)
	der, err := x509.MarshalECPrivateKey(priv)
	require.NoError(t, err)
	dir, err = os.MkdirTemp("", "vt-e2e-key")
	require.NoError(t, err)
	file = filepath.Join(dir, "key.pem")
	require.NoError(t, os.WriteFile(file, pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: der}), 0o600))
	return dir, file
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
	return http.NewRequestWithContext(ctx, method, publicURL+path, body)
}
