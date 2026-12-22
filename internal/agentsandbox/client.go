// Copyright 2026 Google LLC
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package agentsandbox

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"strings"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
)

const (
	inClusterTokenFile     = "/var/run/secrets/kubernetes.io/serviceaccount/token"
	inClusterCAFile        = "/var/run/secrets/kubernetes.io/serviceaccount/ca.crt"
	InClusterNamespaceFile = "/var/run/secrets/kubernetes.io/serviceaccount/namespace"

	defaultRequestTimeout = 30 * time.Second
	maxErrorBodyBytes     = 64 << 10
	namespacesPath        = "/api/v1/namespaces"
)

var (
	// ErrNotFound reports an HTTP 404 from the Kubernetes API server.
	ErrNotFound = errors.New("kubernetes resource not found")
	// ErrAlreadyExists reports an HTTP 409 from the Kubernetes API server.
	ErrAlreadyExists = errors.New("kubernetes resource already exists")
)

// ClientOptions configures a Client.
//
// When BaseURL is empty, in-cluster configuration is used:
// KUBERNETES_SERVICE_HOST and KUBERNETES_SERVICE_PORT form the API server URL,
// and empty TokenFile or CAFile default to the mounted ServiceAccount paths.
// When BaseURL is set explicitly, TokenFile and CAFile are used only if set.
type ClientOptions struct {
	BaseURL    string
	TokenFile  string
	CAFile     string
	HTTPClient *http.Client
}

// Client is a minimal Kubernetes REST client over net/http operating on
// unstructured objects. When configured with a token file, it re-reads the
// file on every request so projected ServiceAccount token rotation works
// without restarting.
type Client struct {
	baseURL    string
	tokenFile  string
	httpClient *http.Client
}

// NewClient constructs a Kubernetes REST client from opts.
func NewClient(opts ClientOptions) (*Client, error) {
	baseURL := strings.TrimRight(opts.BaseURL, "/")
	tokenFile := opts.TokenFile
	caFile := opts.CAFile

	if baseURL == "" {
		host := os.Getenv("KUBERNETES_SERVICE_HOST")
		port := os.Getenv("KUBERNETES_SERVICE_PORT")
		if host == "" || port == "" {
			return nil, errors.New("kubernetes API server URL not configured and KUBERNETES_SERVICE_HOST/KUBERNETES_SERVICE_PORT are not set")
		}
		baseURL = "https://" + net.JoinHostPort(host, port)
		if tokenFile == "" {
			tokenFile = inClusterTokenFile
		}
		if caFile == "" {
			caFile = inClusterCAFile
		}
	}

	httpClient := opts.HTTPClient
	if httpClient == nil {
		transport := http.DefaultTransport.(*http.Transport).Clone()
		if caFile != "" {
			caPEM, err := os.ReadFile(caFile)
			if err != nil {
				return nil, fmt.Errorf("reading kubernetes CA file %q: %w", caFile, err)
			}
			pool := x509.NewCertPool()
			if !pool.AppendCertsFromPEM(caPEM) {
				return nil, fmt.Errorf("parsing kubernetes CA certificate from %q", caFile)
			}
			transport.TLSClientConfig = &tls.Config{
				MinVersion: tls.VersionTLS12,
				RootCAs:    pool,
			}
		}
		httpClient = &http.Client{
			Transport: transport,
			Timeout:   defaultRequestTimeout,
		}
	}

	return &Client{
		baseURL:    baseURL,
		tokenFile:  tokenFile,
		httpClient: httpClient,
	}, nil
}

// Get retrieves a single unstructured object at path.
func (c *Client) Get(ctx context.Context, path string) (*unstructured.Unstructured, error) {
	body, err := c.do(ctx, http.MethodGet, path, "", nil)
	if err != nil {
		return nil, err
	}
	obj := &unstructured.Unstructured{}
	if err := obj.UnmarshalJSON(body); err != nil {
		return nil, fmt.Errorf("decoding GET %s response: %w", path, err)
	}
	return obj, nil
}

// List retrieves all unstructured objects at path matching labelSelector (if
// non-empty), following Kubernetes continue tokens across pages.
func (c *Client) List(ctx context.Context, path, labelSelector string) ([]unstructured.Unstructured, error) {
	var (
		all           []unstructured.Unstructured
		continueToken string
	)
	for {
		q := url.Values{}
		if labelSelector != "" {
			q.Set("labelSelector", labelSelector)
		}
		if continueToken != "" {
			q.Set("continue", continueToken)
		}
		reqPath := path
		if encoded := q.Encode(); encoded != "" {
			reqPath += "?" + encoded
		}
		body, err := c.do(ctx, http.MethodGet, reqPath, "", nil)
		if err != nil {
			return nil, err
		}
		var list unstructured.UnstructuredList
		if err := list.UnmarshalJSON(body); err != nil {
			return nil, fmt.Errorf("decoding LIST %s response: %w", path, err)
		}
		all = append(all, list.Items...)
		continueToken = list.GetContinue()
		if continueToken == "" {
			return all, nil
		}
	}
}

// Create posts obj to path and returns the decoded response object.
func (c *Client) Create(ctx context.Context, path string, obj *unstructured.Unstructured) (*unstructured.Unstructured, error) {
	payload, err := obj.MarshalJSON()
	if err != nil {
		return nil, fmt.Errorf("encoding POST %s request: %w", path, err)
	}
	body, err := c.do(ctx, http.MethodPost, path, "application/json", payload)
	if err != nil {
		return nil, err
	}
	out := &unstructured.Unstructured{}
	if err := out.UnmarshalJSON(body); err != nil {
		return nil, fmt.Errorf("decoding POST %s response: %w", path, err)
	}
	return out, nil
}

// Patch applies a JSON merge patch (RFC 7386) to path and returns the decoded
// response object.
func (c *Client) Patch(ctx context.Context, path string, patch []byte) (*unstructured.Unstructured, error) {
	body, err := c.do(ctx, http.MethodPatch, path, "application/merge-patch+json", patch)
	if err != nil {
		return nil, err
	}
	out := &unstructured.Unstructured{}
	if err := out.UnmarshalJSON(body); err != nil {
		return nil, fmt.Errorf("decoding PATCH %s response: %w", path, err)
	}
	return out, nil
}

// Preconditions holds Kubernetes DeleteOptions preconditions checked by the API
// server before deleting an object. A mismatch returns HTTP 409
// (ErrAlreadyExists).
type Preconditions struct {
	UID             string `json:"uid,omitempty"`
	ResourceVersion string `json:"resourceVersion,omitempty"`
}

// DeleteOptions carries optional preconditions for Client.Delete.
type DeleteOptions struct {
	APIVersion    string         `json:"apiVersion"`
	Kind          string         `json:"kind"`
	Preconditions *Preconditions `json:"preconditions,omitempty"`
}

// Delete sends an HTTP DELETE to path, optionally encoding opts as a Kubernetes
// DeleteOptions JSON body.
func (c *Client) Delete(ctx context.Context, path string, opts *DeleteOptions) error {
	var (
		contentType string
		payload     []byte
		err         error
	)
	if opts != nil {
		body := *opts
		if body.APIVersion == "" {
			body.APIVersion = "meta.k8s.io/v1"
		}
		if body.Kind == "" {
			body.Kind = "DeleteOptions"
		}
		payload, err = json.Marshal(body)
		if err != nil {
			return fmt.Errorf("encoding DELETE %s options: %w", path, err)
		}
		contentType = "application/json"
	}
	_, err = c.do(ctx, http.MethodDelete, path, contentType, payload)
	return err
}

func (c *Client) do(ctx context.Context, method, path, contentType string, body []byte) ([]byte, error) {
	var bodyReader io.Reader
	if body != nil {
		bodyReader = bytes.NewReader(body)
	}
	req, err := http.NewRequestWithContext(ctx, method, c.baseURL+path, bodyReader)
	if err != nil {
		return nil, fmt.Errorf("building %s %s request: %w", method, path, err)
	}
	req.Header.Set("Accept", "application/json")
	if contentType != "" {
		req.Header.Set("Content-Type", contentType)
	}
	if c.tokenFile != "" {
		tok, err := os.ReadFile(c.tokenFile)
		if err != nil {
			return nil, fmt.Errorf("reading kubernetes token file %q: %w", c.tokenFile, err)
		}
		req.Header.Set("Authorization", "Bearer "+strings.TrimSpace(string(tok)))
	}

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return nil, fmt.Errorf("%s %s: %w", method, path, err)
	}
	defer resp.Body.Close()

	if resp.StatusCode >= 200 && resp.StatusCode < 300 {
		if method == http.MethodDelete {
			_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, maxErrorBodyBytes))
			return nil, nil
		}
		data, err := io.ReadAll(resp.Body)
		if err != nil {
			return nil, fmt.Errorf("reading %s %s response: %w", method, path, err)
		}
		return data, nil
	}

	errBody, _ := io.ReadAll(io.LimitReader(resp.Body, maxErrorBodyBytes))
	msg := extractStatusMessage(errBody)
	switch {
	case resp.StatusCode == http.StatusNotFound:
		return nil, fmt.Errorf("%s %s: %w: %s", method, path, ErrNotFound, msg)
	case resp.StatusCode == http.StatusConflict:
		return nil, fmt.Errorf("%s %s: %w: %s", method, path, ErrAlreadyExists, msg)
	case resp.StatusCode == http.StatusTooManyRequests || resp.StatusCode >= http.StatusInternalServerError:
		// Return codes.Unavailable so substrate.IsTransientError treats 429 and
		// 5xx responses as transient without altering the server error mapper.
		return nil, status.Errorf(codes.Unavailable, "%s %s: HTTP %d: %s", method, path, resp.StatusCode, msg)
	default:
		return nil, fmt.Errorf("%s %s: HTTP %d: %s", method, path, resp.StatusCode, msg)
	}
}

func extractStatusMessage(body []byte) string {
	var st struct {
		Message string `json:"message"`
	}
	if json.Unmarshal(body, &st) == nil && st.Message != "" {
		return st.Message
	}
	return strings.TrimSpace(string(body))
}

func namespacePath(name string) string {
	return namespacesPath + "/" + url.PathEscape(name)
}

func sandboxesPath(namespace string) string {
	return fmt.Sprintf("/apis/%s/%s/namespaces/%s/%s", SandboxGroup, SandboxVersion, url.PathEscape(namespace), SandboxResource)
}

func sandboxPath(namespace, name string) string {
	return sandboxesPath(namespace) + "/" + url.PathEscape(name)
}
