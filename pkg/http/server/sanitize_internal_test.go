package server

import (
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
		{"BackslashInPath", `/documents/file\name`, "/"},
		{"BackslashInQuery", `/documents?q=file\name`, `/documents?q=file\name`},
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
