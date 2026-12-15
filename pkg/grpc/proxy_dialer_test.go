package grpc

import (
	"context"
	"net/http"
	"net/http/httptest"
	"net/url"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestProxyDialWithCredentials(t *testing.T) {
	requests := make(chan *http.Request, 1)
	proxy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests <- r
		w.WriteHeader(http.StatusOK)
	}))
	defer proxy.Close()

	proxyURL, err := url.Parse(proxy.URL)
	require.NoError(t, err)
	proxyURL.User = url.UserPassword("user", "pass")
	dialer := proxyDialer{httpProxy: http.ProxyURL(proxyURL)}

	const backendAddr = "backend.example:443"
	conn, err := dialer.proxyDial(context.Background(), backendAddr)
	require.NoError(t, err)
	defer conn.Close()

	select {
	case req := <-requests:
		require.Equal(t, http.MethodConnect, req.Method)
		require.Equal(t, backendAddr, req.RequestURI)
		require.Equal(t, "Basic dXNlcjpwYXNz", req.Header.Get("Proxy-Authorization"))
	default:
		t.Fatal("dial completed without a CONNECT request")
	}
}
