package client_test

import (
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"

	httpclient "github.com/buildbarn/bb-storage/pkg/http/client"
	pb "github.com/buildbarn/bb-storage/pkg/proto/configuration/http/client"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/encoding/protojson"
)

func parseHTTPClientConfiguration(t *testing.T, jsonText string) *pb.Configuration {
	t.Helper()
	var config pb.Configuration
	require.NoError(t, protojson.Unmarshal([]byte(jsonText), &config))
	return &config
}

// TestNewRoundTripperFromConfigurationProxy exercises the proxy oneof
// handling in NewRoundTripperFromConfiguration. It uses real
// httptest.Server instances for both the origin backend and the proxy,
// observing which one serves each request to detect whether traffic is
// being routed through a proxy, sent directly, or fails to construct.
func TestNewRoundTripperFromConfigurationProxy(t *testing.T) {
	var proxyHits int32
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = io.WriteString(w, "backend")
	}))
	defer backend.Close()

	proxy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		atomic.AddInt32(&proxyHits, 1)
		w.WriteHeader(http.StatusOK)
		_, _ = io.WriteString(w, "proxy")
	}))
	defer proxy.Close()

	for _, tc := range []struct {
		name       string
		config     string
		env        map[string]string
		requestURL string
		wantErr    bool
		wantBody   string
		wantHits   int32
	}{
		{
			name:     "NoProxy",
			config:   `{}`,
			wantBody: "backend",
			wantHits: 0,
		},
		{
			// Regression test for explicitly-set-but-empty proxy_url.
			// Protobuf protojson sets the oneof case for `{"proxyUrl": ""}`,
			// so without the empty-string guard this installs a broken
			// http.ProxyURL(&url.URL{}) and every request fails with
			// `proxyconnect tcp: dial tcp :0: connect: connection refused`.
			// Pre-regression behavior (and expected behavior here): the
			// empty value is ignored, yielding a direct connection.
			name:     "EmptyProxyURL",
			config:   `{"proxyUrl": ""}`,
			wantBody: "backend",
			wantHits: 0,
		},
		{
			name:     "ValidProxyURL",
			config:   fmt.Sprintf(`{"proxyUrl": %q}`, proxy.URL),
			wantBody: "proxy",
			wantHits: 1,
		},
		{
			// http.ProxyFromEnvironment hard-bypasses loopback destinations
			// (see golang.org/x/net/http/httpproxy useProxy), so route this
			// request through a non-loopback URL. The transport dials the
			// proxy (loopback), not the destination, so no DNS lookup is
			// performed and the proxy handler responds directly.
			name:       "ProxyFromEnvironment",
			config:     `{"proxyFromEnvironment": {}}`,
			env:        map[string]string{"HTTP_PROXY": proxy.URL, "NO_PROXY": ""},
			requestURL: "http://example.invalid/",
			wantBody:   "proxy",
			wantHits:   1,
		},
		{
			// ProxyFromEnvironment with no proxy env vars set must fall
			// back to a direct connection. The loopback backend is fine
			// here, as no proxying is attempted.
			name:     "ProxyFromEnvironmentUnset",
			config:   `{"proxyFromEnvironment": {}}`,
			env:      map[string]string{"HTTP_PROXY": "", "HTTPS_PROXY": "", "NO_PROXY": ""},
			wantBody: "backend",
			wantHits: 0,
		},
		{
			name:    "InvalidProxyURL",
			config:  `{"proxyUrl": "http://[::1"}`,
			wantErr: true,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			atomic.StoreInt32(&proxyHits, 0)
			for k, v := range tc.env {
				t.Setenv(k, v)
			}

			config := parseHTTPClientConfiguration(t, tc.config)
			rt, err := httpclient.NewRoundTripperFromConfiguration(config)
			if tc.wantErr {
				require.Error(t, err)
				return
			}
			require.NoError(t, err)
			require.NotNil(t, rt)

			requestURL := tc.requestURL
			if requestURL == "" {
				requestURL = backend.URL
			}
			c := &http.Client{Transport: rt}
			resp, err := c.Get(requestURL)
			require.NoError(t, err)
			body, err := io.ReadAll(resp.Body)
			_ = resp.Body.Close()
			require.NoError(t, err)

			require.Equal(t, tc.wantBody, string(body))
			require.Equal(t, tc.wantHits, atomic.LoadInt32(&proxyHits))
		})
	}
}
