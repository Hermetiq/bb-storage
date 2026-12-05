package server

import (
	"net/url"
	"testing"
)

func TestSanitizeOriginalRequestURI(t *testing.T) {
	cases := []struct {
		name  string
		input string
		want  string
	}{
		// Scheme-relative / authority-prefixed targets: the
		// reported exploit and its variants. All must normalize
		// to "/" so the post-login redirect stays same-host.
		{"SchemeRelative", "//evil.com/phishing", "/"},
		{"SchemeRelativeWithPort", "//evil.com:8080/x", "/"},
		{"TripleSlash", "///evil.com", "/"},
		{"SchemeRelativeRoot", "//evil.com", "/"},
		{"SchemeRelativeTrailingSlash", "//evil.com/", "/"},
		// Backslash in the second position: browsers normalize it
		// to a slash, so "/\evil.com" resolves as scheme-relative.
		{"BackslashSecondPosition", "/\\evil.com/phishing", "/"},
		{"BackslashSecondPositionRoot", "/\\evil.com", "/"},

		// Absolute URLs (explicit scheme): off-site redirects.
		{"AbsoluteHTTPS", "https://evil.com/", "/"},
		{"AbsoluteHTTP", "http://evil.com/x", "/"},
		{"AbsoluteWithQuery", "https://evil.com/x?a=b", "/"},

		// Relative / empty / malformed targets: not absolute
		// paths, so they cannot be same-host redirect targets.
		{"Empty", "", "/"},
		{"Relative", "relative/path", "/"},
		{"DotSegment", "./x", "/"},
		{"BackslashAuthority", "\\evil.com", "/"},

		// Benign same-host absolute paths: must pass through
		// unchanged (no over-sanitization, no re-encoding).
		{"Root", "/", "/"},
		{"SimplePath", "/favicon.ico", "/favicon.ico"},
		{"PathWithQuery", "/index.html?foo=bar&baz=qux", "/index.html?foo=bar&baz=qux"},
		{"NestedPath", "/a/b/c", "/a/b/c"},
		{"PathWithEncoded", "/path%20name", "/path%20name"},
		{"PathWithFragment", "/page#section", "/page#section"},
		{"SingleSegment", "/a", "/a"},
		{"PathWithDash", "/-/_", "/-/_"},
	}

	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			if got := sanitizeOriginalRequestURI(c.input); got != c.want {
				t.Errorf("sanitizeOriginalRequestURI(%q) = %q, want %q", c.input, got, c.want)
			}
		})
	}
}

// TestSanitizeOriginalRequestURI_NoOffsiteRedirect is the security
// invariant: for any attacker-supplied input, the value returned by
// the helper — when used as a Location header target and re-parsed by
// url.Parse (as http.Redirect does internally) — must have an empty
// Scheme and an empty Host. Browsers therefore cannot resolve it to an
// off-site URL, regardless of scheme-relative resolution quirks.
func TestSanitizeOriginalRequestURI_NoOffsiteRedirect(t *testing.T) {
	attackerInputs := []string{
		"//evil.com/phishing",
		"//evil.com:8080/x",
		"///evil.com",
		"//evil.com",
		"/\\evil.com/phishing",
		"/\\evil.com",
		"https://evil.com/",
		"http://evil.com/x",
		"https://evil.com/x?a=b",
		"",
		"relative/path",
		"\\evil.com",
		"/index.html?foo=bar&baz=qux",
		"/favicon.ico",
		"/a/b/c",
		"/path%20name",
	}
	for _, in := range attackerInputs {
		out := sanitizeOriginalRequestURI(in)
		u, err := url.Parse(out)
		if err != nil {
			t.Errorf("sanitizeOriginalRequestURI(%q) = %q, url.Parse error: %v", in, out, err)
			continue
		}
		if u.Scheme != "" || u.Host != "" {
			t.Errorf("sanitizeOriginalRequestURI(%q) = %q, parsed Scheme=%q Host=%q; want both empty (off-site redirect!)",
				in, out, u.Scheme, u.Host)
		}
	}
}
