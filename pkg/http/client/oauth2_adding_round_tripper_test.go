package client_test

import (
	"errors"
	"io"
	"net/http"
	"strings"
	"testing"

	"github.com/buildbarn/bb-storage/internal/mock"
	http_client "github.com/buildbarn/bb-storage/pkg/http/client"
	"github.com/stretchr/testify/require"

	"go.uber.org/mock/gomock"
	"golang.org/x/oauth2"
)

const testBearerToken = "leaky-bearer-token"

// newBearerTransport wraps the mock base RoundTripper with the OAuth2
// decorator under test, using a static token source so the bearer value
// is deterministic.
func newBearerTransport(base http.RoundTripper) http.RoundTripper {
	return http_client.NewOAuth2AddingRoundTripperWithSource(
		base,
		oauth2.StaticTokenSource(&oauth2.Token{
			AccessToken: testBearerToken,
			TokenType:   "Bearer",
		}),
	)
}

type failingTokenSource struct{}

func (failingTokenSource) Token() (*oauth2.Token, error) {
	return nil, errors.New("no token available")
}

type closeRecorder struct {
	io.Reader
	closed bool
}

func (r *closeRecorder) Close() error {
	r.closed = true
	return nil
}

func TestOAuth2AddingRoundTripper(t *testing.T) {
	expectedAuth := "Bearer " + testBearerToken
	wrap := newBearerTransport

	t.Run("NoRedirect", func(t *testing.T) {
		require.Equal(t, []string{expectedAuth}, runChain(t, wrap, "Authorization", []hop{
			{url: "https://idp.example.com/userinfo"},
		}))
	})

	t.Run("SameHostRedirect", func(t *testing.T) {
		require.Equal(t, []string{expectedAuth, expectedAuth}, runChain(t, wrap, "Authorization", []hop{
			{url: "https://idp.example.com/userinfo", location: "https://idp.example.com/userinfo/v2"},
			{url: "https://idp.example.com/userinfo/v2"},
		}))
	})

	// net/http lets credentials follow a redirect into a subdomain.
	t.Run("SubdomainRedirect", func(t *testing.T) {
		require.Equal(t, []string{expectedAuth, expectedAuth}, runChain(t, wrap, "Authorization", []hop{
			{url: "https://example.com/userinfo", location: "https://api.example.com/userinfo"},
			{url: "https://api.example.com/userinfo"},
		}))
	})

	t.Run("CrossHostRedirect", func(t *testing.T) {
		require.Equal(t, []string{expectedAuth, ""}, runChain(t, wrap, "Authorization", []hop{
			{url: "https://idp.example.com/token", location: "https://attacker.example.net/leak"},
			{url: "https://attacker.example.net/leak"},
		}))
	})

	// net/http decides once and stays decided, so returning to the
	// origin host does not bring the bearer token back.
	t.Run("ReturnToOriginAfterCrossHostRedirect", func(t *testing.T) {
		require.Equal(t, []string{expectedAuth, "", ""}, runChain(t, wrap, "Authorization", []hop{
			{url: "https://idp.example.com/token", location: "https://attacker.example.net/leak"},
			{url: "https://attacker.example.net/leak", location: "https://idp.example.com/token/v2"},
			{url: "https://idp.example.com/token/v2"},
		}))
	})

	t.Run("TokenFailureClosesBody", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		roundTripper := http_client.NewOAuth2AddingRoundTripperWithSource(
			mock.NewMockRoundTripper(ctrl),
			failingTokenSource{},
		)
		body := &closeRecorder{Reader: strings.NewReader("Hello")}
		request, err := http.NewRequest(http.MethodPost, "https://idp.example.com/token", body)
		require.NoError(t, err)

		_, err = roundTripper.RoundTrip(request)
		require.EqualError(t, err, "no token available")
		require.True(t, body.closed)
	})

	// A sibling subdomain is not a subdomain of the origin, so the
	// bearer token must be withheld.
	t.Run("SiblingSubdomainRedirect", func(t *testing.T) {
		require.Equal(t, []string{expectedAuth, ""}, runChain(t, wrap, "Authorization", []hop{
			{url: "https://idp.example.com/token", location: "https://evilidp.example.com/leak"},
			{url: "https://evilidp.example.com/leak"},
		}))
	})
}
