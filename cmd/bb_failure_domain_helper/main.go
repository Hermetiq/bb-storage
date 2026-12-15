// bb_failure_domain_helper writes the failure domain of the Kubernetes
// node a storage pod runs on to a file, for bb_storage's configuration
// to read with importstr.
//
// It is meant to run as an init container. It reads the node through
// the Kubernetes API with the pod's service account token, and writes
// the value of one of the node's labels, by default
// topology.kubernetes.io/zone, without a trailing newline. It uses only
// the Go standard library.
//
// A node without the label gives an empty file. So does an API that
// keeps failing for the retry period, so that a storage pod is never
// kept from starting by this helper: an empty domain makes the pod a
// failure domain of its own, and clients' failure_domain_unknown
// metric shows it.
package main

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"net"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"time"
)

type node struct {
	Metadata struct {
		Labels map[string]string `json:"labels"`
	} `json:"metadata"`
}

// fetchNodeLabel reads a node from the Kubernetes API and returns the
// value of one of its labels, or an empty string if it has no such
// label.
func fetchNodeLabel(ctx context.Context, client *http.Client, apiURL, token, nodeName, label string) (string, error) {
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, apiURL+"/api/v1/nodes/"+url.PathEscape(nodeName), nil)
	if err != nil {
		return "", err
	}
	request.Header.Set("Authorization", "Bearer "+token)
	request.Header.Set("Accept", "application/json")
	response, err := client.Do(request)
	if err != nil {
		return "", err
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusOK {
		return "", fmt.Errorf("reading node %#v returned HTTP status %s", nodeName, response.Status)
	}
	var n node
	if err := json.NewDecoder(response.Body).Decode(&n); err != nil {
		return "", fmt.Errorf("decoding node %#v: %w", nodeName, err)
	}
	return n.Metadata.Labels[label], nil
}

// writeFileAtomically writes a file through a temporary file in the
// same directory, so that a reader never sees it half written.
func writeFileAtomically(path, contents string) error {
	temporary, err := os.CreateTemp(filepath.Dir(path), ".failure-domain-*")
	if err != nil {
		return err
	}
	if _, err := temporary.WriteString(contents); err != nil {
		temporary.Close()
		os.Remove(temporary.Name())
		return err
	}
	if err := temporary.Chmod(0o644); err != nil {
		temporary.Close()
		os.Remove(temporary.Name())
		return err
	}
	if err := temporary.Close(); err != nil {
		os.Remove(temporary.Name())
		return err
	}
	return os.Rename(temporary.Name(), path)
}

func newAPIClient(caPath string) (*http.Client, error) {
	ca, err := os.ReadFile(caPath)
	if err != nil {
		return nil, err
	}
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(ca) {
		return nil, fmt.Errorf("no certificates found in %#v", caPath)
	}
	return &http.Client{
		Timeout: 10 * time.Second,
		Transport: &http.Transport{
			TLSClientConfig: &tls.Config{RootCAs: pool, MinVersion: tls.VersionTLS12},
		},
	}, nil
}

func main() {
	label := flag.String("label", "topology.kubernetes.io/zone", "Node label holding the failure domain")
	output := flag.String("output", "/run/buildbarn/failure-domain", "File to write the failure domain to")
	tokenPath := flag.String("token", "/var/run/secrets/kubernetes.io/serviceaccount/token", "Service account token file")
	caPath := flag.String("ca", "/var/run/secrets/kubernetes.io/serviceaccount/ca.crt", "Kubernetes API CA certificate file")
	retryFor := flag.Duration("retry-for", 30*time.Second, "How long to keep retrying the Kubernetes API before writing an empty domain")
	flag.Parse()

	nodeName := os.Getenv("NODE_NAME")
	if nodeName == "" {
		log.Fatal("NODE_NAME must be set, for example from the downward API's spec.nodeName")
	}
	host, port := os.Getenv("KUBERNETES_SERVICE_HOST"), os.Getenv("KUBERNETES_SERVICE_PORT")
	if host == "" || port == "" {
		log.Fatal("KUBERNETES_SERVICE_HOST and KUBERNETES_SERVICE_PORT must be set")
	}
	apiURL := "https://" + net.JoinHostPort(host, port)

	domain, err := fetchWithRetries(apiURL, nodeName, *label, *tokenPath, *caPath, *retryFor)
	if err != nil {
		log.Printf("Giving up on reading node %#v, so this pod has no known failure domain: %s", nodeName, err)
		domain = ""
	} else if domain == "" {
		log.Printf("Node %#v has no label %#v, so this pod has no known failure domain", nodeName, *label)
	}
	if err := writeFileAtomically(*output, domain); err != nil {
		log.Fatalf("Failed to write %#v: %s", *output, err)
	}
	log.Printf("Failure domain %#v written to %#v", domain, *output)
}

func fetchWithRetries(apiURL, nodeName, label, tokenPath, caPath string, retryFor time.Duration) (string, error) {
	deadline := time.Now().Add(retryFor)
	delay := time.Second
	for {
		domain, err := fetchOnce(apiURL, nodeName, label, tokenPath, caPath)
		if err == nil {
			return domain, nil
		}
		if time.Now().Add(delay).After(deadline) {
			return "", err
		}
		log.Printf("Reading node %#v failed, retrying in %s: %s", nodeName, delay, err)
		time.Sleep(delay)
		delay *= 2
	}
}

func fetchOnce(apiURL, nodeName, label, tokenPath, caPath string) (string, error) {
	// Read the token and CA every attempt, as a projected token can
	// be rotated.
	token, err := os.ReadFile(tokenPath)
	if err != nil {
		return "", err
	}
	client, err := newAPIClient(caPath)
	if err != nil {
		return "", err
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	return fetchNodeLabel(ctx, client, apiURL, strings.TrimSpace(string(token)), nodeName, label)
}
