package client_test

import (
	"net/http"
	"testing"

	http_client "github.com/buildbarn/bb-storage/pkg/http/client"
	"github.com/stretchr/testify/require"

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

	// A sibling subdomain is not a subdomain of the origin, so the
	// bearer token must be withheld.
	t.Run("SiblingSubdomainRedirect", func(t *testing.T) {
		require.Equal(t, []string{expectedAuth, ""}, runChain(t, wrap, "Authorization", []hop{
			{url: "https://idp.example.com/token", location: "https://evilidp.example.com/leak"},
			{url: "https://evilidp.example.com/leak"},
		}))
	})
}
