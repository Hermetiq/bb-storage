package client

import (
	"net/http"

	pb "github.com/buildbarn/bb-storage/pkg/proto/configuration/http/client"
)

type headerAddingRoundTripper struct {
	base         http.RoundTripper
	headerValues []*pb.Configuration_HeaderValues
}

// NewHeaderAddingRoundTripper is a decorator for RoundTripper that adds
// additional HTTP header values to all outgoing requests.
func NewHeaderAddingRoundTripper(base http.RoundTripper, headerValues []*pb.Configuration_HeaderValues) http.RoundTripper {
	return &headerAddingRoundTripper{
		base:         base,
		headerValues: headerValues,
	}
}

func (rt *headerAddingRoundTripper) RoundTrip(req *http.Request) (*http.Response, error) {
	newReq := *req
	newReq.Header = req.Header.Clone()
	// This runs below http.Client, so headers added here escape
	// http.Client's own rule on what may follow a redirect. Apply that
	// rule ourselves by withholding sensitive headers once the redirect
	// chain has crossed to a different domain.
	offDomain := leftOriginDomain(req)
	for _, headerValues := range rt.headerValues {
		if offDomain && sensitiveHeaders[http.CanonicalHeaderKey(headerValues.Header)] {
			continue
		}
		for _, value := range headerValues.Values {
			newReq.Header.Add(headerValues.Header, value)
		}
	}
	return rt.base.RoundTrip(&newReq)
}
