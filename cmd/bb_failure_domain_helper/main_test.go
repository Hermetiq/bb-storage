package main

import (
	"context"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
)

func TestFetchNodeLabel(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer secret" {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		switch r.URL.Path {
		case "/api/v1/nodes/zoned":
			w.Write([]byte(`{"metadata":{"labels":{"topology.kubernetes.io/zone":"us-central1-a","other":"x"}}}`))
		case "/api/v1/nodes/unzoned":
			w.Write([]byte(`{"metadata":{"labels":{"other":"x"}}}`))
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer server.Close()
	ctx := context.Background()
	const label = "topology.kubernetes.io/zone"

	domain, err := fetchNodeLabel(ctx, server.Client(), server.URL, "secret", "zoned", label)
	if err != nil || domain != "us-central1-a" {
		t.Fatalf("got %#v, %v; want us-central1-a", domain, err)
	}
	domain, err = fetchNodeLabel(ctx, server.Client(), server.URL, "secret", "unzoned", label)
	if err != nil || domain != "" {
		t.Fatalf("got %#v, %v; want an empty domain", domain, err)
	}
	if _, err := fetchNodeLabel(ctx, server.Client(), server.URL, "secret", "missing", label); err == nil {
		t.Fatal("expected an error for a missing node")
	}
	if _, err := fetchNodeLabel(ctx, server.Client(), server.URL, "wrong", "zoned", label); err == nil {
		t.Fatal("expected an error for a refused token")
	}
}

func TestWriteFileAtomically(t *testing.T) {
	path := filepath.Join(t.TempDir(), "failure-domain")
	if err := writeFileAtomically(path, "us-central1-a"); err != nil {
		t.Fatal(err)
	}
	contents, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	// No trailing newline: the value is used as is.
	if string(contents) != "us-central1-a" {
		t.Fatalf("got %#v", string(contents))
	}
}
