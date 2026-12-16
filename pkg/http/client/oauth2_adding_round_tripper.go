package client

import (
	"net/http"

	pb "github.com/buildbarn/bb-storage/pkg/proto/configuration/http/client"

	"golang.org/x/oauth2"
)

// oauth2AddingRoundTripper is a decorator for RoundTripper that requests
// an OAuth2 token from the TokenSource and attaches it to the
// Authorization header of outgoing requests.
//
// It deliberately replaces a plain oauth2.Transport, which unconditionally
// sets the bearer token on every request it sees — including redirect hops.
// Because oauth2.Transport runs below http.Client, that token would bypass
// net/http's own cross-domain stripping and leak to a different host when
// the token or user info endpoint responds with a cross-domain 3xx
// redirect. This implementation withholds the token once leftOriginDomain
// reports that the redirect chain has crossed to a different domain,
// mirroring net/http's shouldCopyHeaderOnRedirect.
type oauth2AddingRoundTripper struct {
	source oauth2.TokenSource
	base   http.RoundTripper
}

// NewOAuth2AddingRoundTripper is a decorator for RoundTripper that requests a
// OAuth2 token from the TokenSource and add its to the HTTP header on all
// outgoing requests.
func NewOAuth2AddingRoundTripper(base http.RoundTripper, config *pb.OAuth2Configuration) (http.RoundTripper, error) {
	source, err := NewOAuth2TokenSourceFromConfiguration(config)
	if err != nil {
		return nil, err
	}
	return NewOAuth2AddingRoundTripperWithSource(base, source), nil
}

// NewOAuth2AddingRoundTripperWithSource is like NewOAuth2AddingRoundTripper,
// but attaches an OAuth2 token obtained from the provided TokenSource.
// Callers that already hold a TokenSource (and tests with a static token)
// can use it directly.
func NewOAuth2AddingRoundTripperWithSource(base http.RoundTripper, source oauth2.TokenSource) http.RoundTripper {
	return &oauth2AddingRoundTripper{
		source: source,
		base:   base,
	}
}

func (rt *oauth2AddingRoundTripper) RoundTrip(req *http.Request) (*http.Response, error) {
	// This runs below http.Client, so the Authorization header set by
	// SetAuthHeader would escape net/http's redirect-scoping. Withhold
	// it once the redirect chain has crossed to a different domain,
	// matching net/http's shouldCopyHeaderOnRedirect.
	if leftOriginDomain(req) {
		return rt.base.RoundTrip(req)
	}

	token, err := rt.source.Token()
	if err != nil {
		// RoundTrip() must always close the body.
		if req.Body != nil {
			req.Body.Close()
		}
		return nil, err
	}
	newReq := *req
	newReq.Header = req.Header.Clone()
	token.SetAuthHeader(&newReq)
	return rt.base.RoundTrip(&newReq)
}
