package grpc

import (
	"bufio"
	"context"
	"io"
	"net"
	"net/http"
	"net/url"
	"testing"

	"github.com/stretchr/testify/require"
)

// readConnectRequest reads a single HTTP CONNECT request from r and
// returns it. It aborts the test on any read/parse error.
func readConnectRequest(t *testing.T, r io.Reader) *http.Request {
	t.Helper()
	req, err := http.ReadRequest(bufio.NewReader(r))
	require.NoError(t, err, "failed to read CONNECT request from proxy side")
	return req
}

func TestDoHTTPConnectHandshake_WithCredentials(t *testing.T) {
	// Regression test for the panic reported when the configured
	// proxy URL carries userinfo. The request's Header map used to be
	// nil, so req.Header.Add("Proxy-Authorization", ...) panicked with
	// "assignment to entry in nil map" on every connection attempt.
	clientConn, proxyConn := net.Pipe()
	defer clientConn.Close()

	proxyURL := &url.URL{
		Scheme: "http",
		Host:   "proxy.example:3128",
		User:   url.UserPassword("user", "pass"),
	}

	requestReceived := make(chan *http.Request, 1)
	go func() {
		defer proxyConn.Close()
		req := readConnectRequest(t, proxyConn)
		// Acknowledge the CONNECT so the handshake completes.
		if _, err := proxyConn.Write([]byte("HTTP/1.1 200 OK\r\n\r\n")); err != nil {
			t.Errorf("failed to write proxy response: %v", err)
			return
		}
		requestReceived <- req
	}()

	// This used to panic before the Header map was initialized.
	conn, err := doHTTPConnectHandshake(
		context.Background(),
		clientConn,
		"backend.example:443",
		proxyURL)
	require.NoError(t, err, "handshake must not crash with credentials in proxy URL")
	require.NotNil(t, conn)
	defer conn.Close()

	req := <-requestReceived
	require.Equal(t, http.MethodConnect, req.Method)
	require.Equal(t, "backend.example:443", req.RequestURI)
	require.Equal(
		t,
		"Basic "+basicAuth("user", "pass"),
		req.Header.Get(proxyAuthHeaderKey))
}

func TestProxyDial_WithCredentialsEndToEnd(t *testing.T) {
	// End-to-end test of the dialer wired up by base_client_factory.go:
	// a local TCP proxy speaks HTTP CONNECT, the proxyDialer is
	// configured with credentials through http.ProxyURL (exactly as
	// base_client_factory.go does), and the full dial path must send a
	// CONNECT request carrying Proxy-Authorization.
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	defer listener.Close()

	proxyURL, err := url.Parse("http://user:pass@" + listener.Addr().String())
	require.NoError(t, err)

	const backendAddr = "backend.example:443"

	requestReceived := make(chan *http.Request, 1)
	go func() {
		conn, err := listener.Accept()
		if err != nil {
			return
		}
		defer conn.Close()
		req, err := http.ReadRequest(bufio.NewReader(conn))
		if err != nil {
			return
		}
		if _, err := conn.Write([]byte("HTTP/1.1 200 OK\r\n\r\n")); err != nil {
			return
		}
		requestReceived <- req
		// Keep the connection alive until the client closes it.
		_, _ = io.Copy(io.Discard, conn)
	}()

	d := &proxyDialer{httpProxy: http.ProxyURL(proxyURL)}
	conn, err := d.proxyDial(context.Background(), backendAddr)
	require.NoError(t, err)
	require.NotNil(t, conn)
	defer conn.Close()

	req := <-requestReceived
	require.Equal(t, http.MethodConnect, req.Method)
	require.Equal(t, backendAddr, req.RequestURI)
	require.Equal(
		t,
		"Basic "+basicAuth("user", "pass"),
		req.Header.Get(proxyAuthHeaderKey))
}
