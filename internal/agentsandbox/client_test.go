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
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"

	"github.com/google/ax/internal/substrate"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
)

func TestClientVerbs(t *testing.T) {
	var lastMethod, lastPath, lastQuery, lastContentType, lastBody string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		lastMethod = r.Method
		lastPath = r.URL.Path
		lastQuery = r.URL.RawQuery
		lastContentType = r.Header.Get("Content-Type")
		lastBody = string(b)

		w.Header().Set("Content-Type", "application/json")
		switch r.Method {
		case http.MethodGet:
			if r.URL.Path == sandboxesPath("team-a") {
				if r.URL.Query().Get("continue") == "" {
					_, _ = w.Write([]byte(`{"apiVersion":"agents.x-k8s.io/v1beta1","kind":"SandboxList","metadata":{"continue":"tok1"},"items":[{"apiVersion":"agents.x-k8s.io/v1beta1","kind":"Sandbox","metadata":{"name":"s1"}}]}`))
					return
				}
				_, _ = w.Write([]byte(`{"apiVersion":"agents.x-k8s.io/v1beta1","kind":"SandboxList","metadata":{},"items":[{"apiVersion":"agents.x-k8s.io/v1beta1","kind":"Sandbox","metadata":{"name":"s2"}}]}`))
				return
			}
			_, _ = w.Write([]byte(`{"apiVersion":"agents.x-k8s.io/v1beta1","kind":"Sandbox","metadata":{"name":"s1"}}`))
		case http.MethodPost, http.MethodPatch:
			_, _ = w.Write([]byte(`{"apiVersion":"agents.x-k8s.io/v1beta1","kind":"Sandbox","metadata":{"name":"s1","generation":2}}`))
		case http.MethodDelete:
			_, _ = w.Write([]byte(`{"kind":"Status","status":"Success"}`))
		}
	}))
	defer srv.Close()

	c, err := NewClient(ClientOptions{BaseURL: srv.URL, HTTPClient: srv.Client()})
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	ctx := context.Background()

	got, err := c.Get(ctx, sandboxPath("team-a", "s1"))
	if err != nil || got.GetName() != "s1" {
		t.Fatalf("Get = (%v, %v), want name s1", got, err)
	}
	if lastMethod != http.MethodGet || lastPath != "/apis/agents.x-k8s.io/v1beta1/namespaces/team-a/sandboxes/s1" {
		t.Fatalf("Get sent %s %s", lastMethod, lastPath)
	}

	items, err := c.List(ctx, sandboxesPath("team-a"), ManagedBySelector)
	if err != nil || len(items) != 2 || items[0].GetName() != "s1" || items[1].GetName() != "s2" {
		t.Fatalf("List = (%v, %v), want [s1 s2]", items, err)
	}
	if lastMethod != http.MethodGet || lastPath != "/apis/agents.x-k8s.io/v1beta1/namespaces/team-a/sandboxes" {
		t.Fatalf("List sent %s %s", lastMethod, lastPath)
	}
	if lastQuery != "continue=tok1&labelSelector=app.kubernetes.io%2Fmanaged-by%3Dax-server" {
		t.Fatalf("List query = %q", lastQuery)
	}

	in := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": SandboxAPIVersion,
		"kind":       SandboxKind,
		"metadata":   map[string]any{"name": "s1"},
	}}
	created, err := c.Create(ctx, sandboxesPath("team-a"), in)
	if err != nil || created.GetName() != "s1" {
		t.Fatalf("Create = (%v, %v)", created, err)
	}
	if lastMethod != http.MethodPost || lastContentType != "application/json" {
		t.Fatalf("Create sent %s Content-Type=%q", lastMethod, lastContentType)
	}
	var decoded map[string]any
	if err := json.Unmarshal([]byte(lastBody), &decoded); err != nil || decoded["kind"] != SandboxKind {
		t.Fatalf("Create body = %q (err=%v)", lastBody, err)
	}

	patchBytes := []byte(`{"spec":{"operatingMode":"Running"}}`)
	patched, err := c.Patch(ctx, sandboxPath("team-a", "s1"), patchBytes)
	if err != nil || patched.GetGeneration() != 2 {
		t.Fatalf("Patch = (%v, %v), want generation 2", patched, err)
	}
	if lastMethod != http.MethodPatch || lastContentType != "application/merge-patch+json" || lastBody != string(patchBytes) {
		t.Fatalf("Patch sent %s Content-Type=%q body=%q", lastMethod, lastContentType, lastBody)
	}

	if err := c.Delete(ctx, sandboxPath("team-a", "s1"), &DeleteOptions{
		Preconditions: &Preconditions{UID: "u-1", ResourceVersion: "7"},
	}); err != nil {
		t.Fatalf("Delete: %v", err)
	}
	if lastMethod != http.MethodDelete || lastPath != "/apis/agents.x-k8s.io/v1beta1/namespaces/team-a/sandboxes/s1" {
		t.Fatalf("Delete sent %s %s", lastMethod, lastPath)
	}
	if lastContentType != "application/json" {
		t.Fatalf("Delete Content-Type = %q, want application/json", lastContentType)
	}
	var delOpts DeleteOptions
	if err := json.Unmarshal([]byte(lastBody), &delOpts); err != nil {
		t.Fatalf("Delete body unmarshal (%q): %v", lastBody, err)
	}
	if delOpts.APIVersion != "meta.k8s.io/v1" || delOpts.Kind != "DeleteOptions" || delOpts.Preconditions == nil || delOpts.Preconditions.UID != "u-1" || delOpts.Preconditions.ResourceVersion != "7" {
		t.Fatalf("DeleteOptions = %+v (pre=%+v)", delOpts, delOpts.Preconditions)
	}
}

func TestClientStatusCodes(t *testing.T) {
	tests := []struct {
		httpCode      int
		wantErr       error
		wantTransient bool
	}{
		{httpCode: http.StatusNotFound, wantErr: ErrNotFound},
		{httpCode: http.StatusConflict, wantErr: ErrAlreadyExists},
		{httpCode: http.StatusTooManyRequests, wantTransient: true},
		{httpCode: http.StatusInternalServerError, wantTransient: true},
		{httpCode: http.StatusBadGateway, wantTransient: true},
		{httpCode: http.StatusServiceUnavailable, wantTransient: true},
		{httpCode: http.StatusForbidden},
	}

	for _, tt := range tests {
		t.Run(fmt.Sprintf("HTTP_%d", tt.httpCode), func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.WriteHeader(tt.httpCode)
				_, _ = w.Write([]byte(`{"kind":"Status","message":"synthetic error"}`))
			}))
			defer srv.Close()

			c, err := NewClient(ClientOptions{BaseURL: srv.URL, HTTPClient: srv.Client()})
			if err != nil {
				t.Fatalf("NewClient: %v", err)
			}
			_, err = c.Get(context.Background(), "/api/v1/namespaces/default")
			if err == nil {
				t.Fatalf("expected error for HTTP %d", tt.httpCode)
			}
			if tt.wantErr != nil && !errors.Is(err, tt.wantErr) {
				t.Fatalf("err = %v, want errors.Is(_, %v)", err, tt.wantErr)
			}
			if got := substrate.IsTransientError(err); got != tt.wantTransient {
				t.Fatalf("IsTransientError(%v) = %v, want %v", err, got, tt.wantTransient)
			}
			if tt.wantTransient && status.Code(err) != codes.Unavailable {
				t.Fatalf("status.Code(%v) = %v, want Unavailable", err, status.Code(err))
			}
		})
	}
}

func TestClientRereadsTokenFile(t *testing.T) {
	dir := t.TempDir()
	tokenFile := filepath.Join(dir, "token")
	if err := os.WriteFile(tokenFile, []byte("first-token\n"), 0o600); err != nil {
		t.Fatalf("write token 1: %v", err)
	}

	var gotAuth []string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotAuth = append(gotAuth, r.Header.Get("Authorization"))
		_, _ = w.Write([]byte(`{"apiVersion":"v1","kind":"Namespace","metadata":{"name":"default"}}`))
	}))
	defer srv.Close()

	c, err := NewClient(ClientOptions{BaseURL: srv.URL, TokenFile: tokenFile, HTTPClient: srv.Client()})
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	if _, err := c.Get(context.Background(), namespacePath("default")); err != nil {
		t.Fatalf("first Get: %v", err)
	}

	if err := os.WriteFile(tokenFile, []byte("second-token"), 0o600); err != nil {
		t.Fatalf("write token 2: %v", err)
	}
	if _, err := c.Get(context.Background(), namespacePath("default")); err != nil {
		t.Fatalf("second Get: %v", err)
	}

	if len(gotAuth) != 2 || gotAuth[0] != "Bearer first-token" || gotAuth[1] != "Bearer second-token" {
		t.Fatalf("Authorization headers = %q, want [Bearer first-token Bearer second-token]", gotAuth)
	}
}
