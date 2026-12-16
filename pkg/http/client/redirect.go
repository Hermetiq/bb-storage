package client

import (
	"net/http"
	"strings"
)

// Keep in sync with the sensitive header list in net/http's
// makeHeadersCopier (net/http/client.go). Go strips these six headers on
// cross-host redirect: Authorization, Cookie, Cookie2, Www-Authenticate
// (caller-originated credentials) plus Proxy-Authorization and
// Proxy-Authenticate (forward-proxy credentials). Withholding the full set
// here keeps the round-tripper-layer fix consistent with net/http, so an
// operator who places a proxy credential in add_headers is protected too.
var sensitiveHeaders = map[string]bool{
	"Authorization":       true,
	"Cookie":              true,
	"Cookie2":             true,
	"Www-Authenticate":    true,
	"Proxy-Authorization": true,
	"Proxy-Authenticate":  true,
}

// leftOriginDomain reports whether the redirect chain that produced req
// has crossed from the original request's host to a different domain.
//
// http.Client builds each redirect hop as a fresh http.Request whose
// Response is the redirecting 3xx response and whose Response.Request
// is the prior hop. Walking Response.Request therefore reaches the
// request that was originally issued (the one with Response == nil).
//
// Every hop is checked, not just the most recent, because net/http's
// decision is sticky: once a redirect leaves the origin domain, the
// sensitive headers stay stripped for the remainder of the chain. A
// host counts as the same domain when it is equal to (or a subdomain
// of) the origin's host, matching net/http's shouldCopyHeaderOnRedirect
// and isDomainOrSubdomain helpers.
//
// Credential-injecting round trippers (headerAddingRoundTripper,
// oauth2AddingRoundTripper) run below http.Client, so the headers they
// attach bypass net/http's own cross-domain stripping. Consulting this
// function before attaching those credentials restores that protection,
// preventing Authorization (and other sensitive headers) from being
// delivered to a different host when the configured endpoint responds
// with a cross-domain 3xx redirect.
func leftOriginDomain(req *http.Request) bool {
	origin := req
	for origin.Response != nil {
		if origin.Response.Request == nil {
			// Origin unknown, so withhold rather than guess.
			return true
		}
		origin = origin.Response.Request
	}
	originHost := strings.ToLower(origin.URL.Hostname())
	for hop := req; hop != origin; hop = hop.Response.Request {
		host := strings.ToLower(hop.URL.Hostname())
		if host != originHost && !strings.HasSuffix(host, "."+originHost) {
			return true
		}
	}
	return false
}
