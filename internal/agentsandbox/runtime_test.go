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
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/ax/internal/controller"
	"github.com/google/ax/internal/server"
	"github.com/google/ax/internal/store"
	"github.com/google/ax/internal/store/memory"
	"github.com/google/ax/internal/substrate"
	"github.com/google/ax/pkg/apis/v1alpha1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/types"
)

const (
	testAgentImage  = "ghcr.io/example/agent@sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
	testRunnerImage = "ghcr.io/google/ax/ax-runner-volume@sha256:bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"
)

type fakeKubeServer struct {
	mu           sync.Mutex
	nextRV       int64
	namespaces   map[string]bool
	nsDeleted    int
	sandboxes    map[string]*unstructured.Unstructured
	deleteDelay  int // number of GETs to still return after DELETE
	deleteLeft   map[string]int
	beforePatch  func(key string, sbx *unstructured.Unstructured)
	beforeDelete func(key string, sbx *unstructured.Unstructured)
	onPatch      func(key string, sbx *unstructured.Unstructured)
	onGet        func(key string, sbx *unstructured.Unstructured) int // optional HTTP error code
	afterDelete  func(key string)
	server       *httptest.Server
}

func (f *fakeKubeServer) bumpRV(obj *unstructured.Unstructured) {
	f.nextRV++
	obj.SetResourceVersion(strconv.FormatInt(f.nextRV, 10))
}

func newFakeKubeServer(t *testing.T) *fakeKubeServer {
	t.Helper()
	f := &fakeKubeServer{
		namespaces: make(map[string]bool),
		sandboxes:  make(map[string]*unstructured.Unstructured),
		deleteLeft: make(map[string]int),
	}
	f.server = httptest.NewServer(http.HandlerFunc(f.handle))
	t.Cleanup(f.server.Close)
	return f
}

func (f *fakeKubeServer) handle(w http.ResponseWriter, r *http.Request) {
	f.mu.Lock()
	defer f.mu.Unlock()
	w.Header().Set("Content-Type", "application/json")

	if r.URL.Path == namespacesPath && r.Method == http.MethodPost {
		var obj unstructured.Unstructured
		_ = json.NewDecoder(r.Body).Decode(&obj.Object)
		name := obj.GetName()
		if f.namespaces[name] {
			http.Error(w, `{"message":"already exists"}`, http.StatusConflict)
			return
		}
		f.namespaces[name] = true
		_ = json.NewEncoder(w).Encode(obj.Object)
		return
	}
	if ns, ok := strings.CutPrefix(r.URL.Path, namespacesPath+"/"); ok && !strings.Contains(ns, "/") {
		switch r.Method {
		case http.MethodGet:
			if !f.namespaces[ns] {
				http.Error(w, `{"message":"not found"}`, http.StatusNotFound)
				return
			}
			_ = json.NewEncoder(w).Encode(map[string]any{"apiVersion": "v1", "kind": "Namespace", "metadata": map[string]any{"name": ns}})
		case http.MethodDelete:
			f.nsDeleted++
			delete(f.namespaces, ns)
			_, _ = w.Write([]byte(`{"kind":"Status","status":"Success"}`))
		}
		return
	}

	prefix := "/apis/" + SandboxAPIVersion + "/namespaces/"
	rest, ok := strings.CutPrefix(r.URL.Path, prefix)
	if !ok {
		http.Error(w, `{"message":"unexpected path"}`, http.StatusNotFound)
		return
	}
	parts := strings.Split(rest, "/")
	if len(parts) < 2 || parts[1] != SandboxResource {
		http.Error(w, `{"message":"unexpected resource"}`, http.StatusNotFound)
		return
	}
	ns := parts[0]

	if len(parts) == 2 {
		switch r.Method {
		case http.MethodGet:
			sel := r.URL.Query().Get("labelSelector")
			var items []any
			for k, s := range f.sandboxes {
				if !strings.HasPrefix(k, ns+"/") {
					continue
				}
				if sel == ManagedBySelector && !isManagedByAX(s) {
					continue
				}
				items = append(items, s.DeepCopy().Object)
			}
			_ = json.NewEncoder(w).Encode(map[string]any{
				"apiVersion": SandboxAPIVersion,
				"kind":       "SandboxList",
				"items":      items,
			})
		case http.MethodPost:
			var obj unstructured.Unstructured
			_ = json.NewDecoder(r.Body).Decode(&obj.Object)
			key := ns + "/" + obj.GetName()
			if _, exists := f.sandboxes[key]; exists {
				http.Error(w, `{"message":"already exists"}`, http.StatusConflict)
				return
			}
			obj.SetUID(types.UID("uid-" + obj.GetName()))
			obj.SetGeneration(1)
			f.bumpRV(&obj)
			f.sandboxes[key] = &obj
			_ = json.NewEncoder(w).Encode(obj.Object)
		}
		return
	}

	name := parts[2]
	key := ns + "/" + name
	switch r.Method {
	case http.MethodGet:
		sbx, exists := f.sandboxes[key]
		if !exists {
			if f.onGet != nil {
				if code := f.onGet(key, nil); code != 0 {
					http.Error(w, `{"message":"injected get error"}`, code)
					return
				}
			}
			http.Error(w, `{"message":"not found"}`, http.StatusNotFound)
			return
		}
		if left, deleting := f.deleteLeft[key]; deleting {
			if left <= 0 {
				delete(f.deleteLeft, key)
				delete(f.sandboxes, key)
				if f.afterDelete != nil {
					f.afterDelete(key)
				}
				if sbx2, ok := f.sandboxes[key]; ok {
					_ = json.NewEncoder(w).Encode(sbx2.DeepCopy().Object)
					return
				}
				http.Error(w, `{"message":"not found"}`, http.StatusNotFound)
				return
			}
			f.deleteLeft[key] = left - 1
		}
		if f.onGet != nil {
			if code := f.onGet(key, sbx); code != 0 {
				http.Error(w, `{"message":"injected get error"}`, code)
				return
			}
		}
		_ = json.NewEncoder(w).Encode(sbx.DeepCopy().Object)
	case http.MethodPatch:
		sbx, exists := f.sandboxes[key]
		if !exists {
			http.Error(w, `{"message":"not found"}`, http.StatusNotFound)
			return
		}
		if f.beforePatch != nil {
			f.beforePatch(key, sbx)
		}
		var patch map[string]any
		_ = json.NewDecoder(r.Body).Decode(&patch)
		if metaPatch, ok := patch["metadata"].(map[string]any); ok {
			if rv, ok := metaPatch["resourceVersion"].(string); ok && rv != "" && rv != sbx.GetResourceVersion() {
				http.Error(w, `{"message":"resourceVersion conflict"}`, http.StatusConflict)
				return
			}
		}
		if specPatch, ok := patch["spec"].(map[string]any); ok {
			if mode, ok := specPatch["operatingMode"].(string); ok {
				_ = unstructured.SetNestedField(sbx.Object, mode, "spec", "operatingMode")
			}
		}
		sbx.SetGeneration(sbx.GetGeneration() + 1)
		f.bumpRV(sbx)
		if f.onPatch != nil {
			f.onPatch(key, sbx)
		}
		_ = json.NewEncoder(w).Encode(sbx.DeepCopy().Object)
	case http.MethodDelete:
		sbx, exists := f.sandboxes[key]
		if !exists {
			http.Error(w, `{"message":"not found"}`, http.StatusNotFound)
			return
		}
		if f.beforeDelete != nil {
			f.beforeDelete(key, sbx)
		}
		rawBody, _ := io.ReadAll(r.Body)
		if len(rawBody) > 0 {
			var opts DeleteOptions
			if err := json.Unmarshal(rawBody, &opts); err != nil {
				http.Error(w, `{"message":"invalid delete options"}`, http.StatusBadRequest)
				return
			}
			if pre := opts.Preconditions; pre != nil {
				if pre.UID != "" && pre.UID != string(sbx.GetUID()) {
					http.Error(w, `{"message":"uid precondition failed"}`, http.StatusConflict)
					return
				}
				if pre.ResourceVersion != "" && pre.ResourceVersion != sbx.GetResourceVersion() {
					http.Error(w, `{"message":"resourceVersion precondition failed"}`, http.StatusConflict)
					return
				}
			}
		}
		if f.deleteDelay > 0 {
			f.deleteLeft[key] = f.deleteDelay
		} else {
			delete(f.sandboxes, key)
			if f.afterDelete != nil {
				f.afterDelete(key)
			}
		}
		_, _ = w.Write([]byte(`{"kind":"Status","status":"Success"}`))
	}
}

type rewriteHostTransport struct {
	target string
	base   http.RoundTripper
	mu     sync.Mutex
	hosts  []string
}

func (rt *rewriteHostTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	rt.mu.Lock()
	rt.hosts = append(rt.hosts, req.URL.Host)
	rt.mu.Unlock()
	clone := req.Clone(req.Context())
	clone.URL.Host = rt.target
	return rt.base.RoundTrip(clone)
}

func newTestRuntime(t *testing.T, kube *fakeKubeServer, runner *httptest.Server) (*Runtime, *rewriteHostTransport) {
	t.Helper()
	client, err := NewClient(ClientOptions{BaseURL: kube.server.URL, HTTPClient: kube.server.Client()})
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	var rw *rewriteHostTransport
	var runnerHTTP *http.Client
	if runner != nil {
		rw = &rewriteHostTransport{target: runner.Listener.Addr().String(), base: http.DefaultTransport}
		runnerHTTP = &http.Client{Transport: rw}
	}
	rt, err := NewRuntime(client, RuntimeOptions{
		RunnerVolumeImage:     testRunnerImage,
		WorkspaceSize:         "1Gi",
		ServerNamespace:       "ax-system",
		WorkspaceReadyTimeout: 500 * time.Millisecond,
		PollInterval:          5 * time.Millisecond,
		RunnerHTTPClient:      runnerHTTP,
	})
	if err != nil {
		t.Fatalf("NewRuntime: %v", err)
	}
	return rt, rw
}

func sampleTask(ns, name string) *v1alpha1.Task {
	return &v1alpha1.Task{
		Metadata: &v1alpha1.ObjectMeta{Atespace: ns, Name: name},
		Spec:     &v1alpha1.TaskSpec{Profile: &v1alpha1.Profile{Image: testAgentImage}},
		Status:   &v1alpha1.TaskStatus{},
	}
}

func TestRuntimeCreateAndDelete(t *testing.T) {
	kube := newFakeKubeServer(t)
	kube.deleteDelay = 2
	rt, _ := newTestRuntime(t, kube, nil)
	ctx := context.Background()

	task := sampleTask("team-a", "t1")
	if err := rt.Create(ctx, task, nil, nil); err != nil {
		t.Fatalf("Create: %v", err)
	}
	if !kube.namespaces["team-a"] {
		t.Fatalf("expected namespace team-a to be created")
	}
	sbx := kube.sandboxes["team-a/t1"]
	if sbx == nil {
		t.Fatalf("expected sandbox team-a/t1")
	}
	mode, _, _ := unstructured.NestedString(sbx.Object, "spec", "operatingMode")
	if mode != OperatingModeSuspended {
		t.Fatalf("operatingMode = %q, want Suspended", mode)
	}
	if sbx.GetLabels()[ManagedByLabelKey] != ManagedByLabelValue {
		t.Fatalf("missing managed-by label: %v", sbx.GetLabels())
	}
	if task.GetStatus().GetAteTemplate() != nil {
		t.Fatalf("expected status.ate_template to stay unset")
	}

	if err := rt.DeleteTask(ctx, task); err != nil {
		t.Fatalf("DeleteTask: %v", err)
	}
	if _, exists := kube.sandboxes["team-a/t1"]; exists {
		t.Fatalf("expected sandbox to be deleted after waiting for 404")
	}
	if kube.nsDeleted != 0 || !kube.namespaces["team-a"] {
		t.Fatalf("namespace must never be deleted")
	}
	// Deleting a missing sandbox succeeds.
	if err := rt.DeleteTask(ctx, task); err != nil {
		t.Fatalf("second DeleteTask: %v", err)
	}
}

func TestRuntimeRejections(t *testing.T) {
	kube := newFakeKubeServer(t)
	rt, _ := newTestRuntime(t, kube, nil)
	ctx := context.Background()

	for _, ns := range []string{"kube-system", "kube-public", "kube-node-lease", "agent-sandbox-system", "ax-system"} {
		err := rt.Create(ctx, sampleTask(ns, "t1"), nil, nil)
		if !errors.Is(err, server.ErrUnsupported) {
			t.Errorf("Create in %q = %v, want ErrUnsupported", ns, err)
		}
		if kube.namespaces[ns] {
			t.Errorf("reserved namespace %q should not be created", ns)
		}
	}

	gwTask := sampleTask("default", "t-gw")
	gwTask.Spec.Gateway = &v1alpha1.GatewayRef{Name: "egress"}
	if err := rt.Create(ctx, gwTask, nil, &v1alpha1.Gateway{}); !errors.Is(err, server.ErrUnsupported) {
		t.Errorf("gateway Create = %v, want ErrUnsupported", err)
	}

	debugTask := sampleTask("default", "t-dbg")
	debugTask.Spec.Debug = true
	if err := rt.Create(ctx, debugTask, nil, nil); !errors.Is(err, server.ErrUnsupported) {
		t.Errorf("debug Create = %v, want ErrUnsupported", err)
	}

	tplTask := sampleTask("default", "t-tpl")
	tplTask.Spec.Profile = &v1alpha1.Profile{AteTemplate: &v1alpha1.ObjectRef{Name: "custom"}}
	if err := rt.Create(ctx, tplTask, nil, nil); !errors.Is(err, server.ErrUnsupported) {
		t.Errorf("task ateTemplate Create = %v, want ErrUnsupported", err)
	}

	wsTplTask := &v1alpha1.Task{
		Metadata: &v1alpha1.ObjectMeta{Atespace: "default", Name: "t-wstpl"},
		Spec:     &v1alpha1.TaskSpec{},
	}
	ws := &v1alpha1.Workspace{
		Spec: &v1alpha1.WorkspaceSpec{Profile: &v1alpha1.Profile{AteTemplate: &v1alpha1.ObjectRef{Name: "ws-custom"}}},
	}
	if err := rt.Create(ctx, wsTplTask, ws, nil); !errors.Is(err, server.ErrUnsupported) {
		t.Errorf("workspace ateTemplate Create = %v, want ErrUnsupported", err)
	}
}

func TestRuntimeOwnershipAndConflict(t *testing.T) {
	kube := newFakeKubeServer(t)
	kube.namespaces["default"] = true
	kube.sandboxes["default/foreign"] = &unstructured.Unstructured{
		Object: map[string]any{
			"apiVersion": SandboxAPIVersion,
			"kind":       SandboxKind,
			"metadata":   map[string]any{"name": "foreign", "namespace": "default"},
			"spec":       map[string]any{"operatingMode": OperatingModeRunning},
		},
	}
	rt, _ := newTestRuntime(t, kube, nil)
	ctx := context.Background()
	task := sampleTask("default", "foreign")

	if err := rt.Create(ctx, task, nil, nil); !errors.Is(err, ErrAlreadyExists) {
		t.Fatalf("Create on existing = %v, want ErrAlreadyExists", err)
	}
	if err := rt.DeleteTask(ctx, task); err != nil {
		t.Fatalf("DeleteTask on foreign = %v, want nil", err)
	}
	if _, exists := kube.sandboxes["default/foreign"]; !exists {
		t.Fatalf("unlabeled Sandbox must never be deleted")
	}
	if err := rt.Suspend(ctx, task); err == nil {
		t.Fatalf("Suspend on foreign should fail")
	}
	if err := rt.Resume(ctx, task, nil); err == nil {
		t.Fatalf("Resume on foreign should fail")
	}
	st, err := rt.GetStatus(ctx, "default", "foreign")
	if err != nil || st.Found {
		t.Fatalf("GetStatus on foreign = (%+v, %v), want Found=false", st, err)
	}
	listed, err := rt.ListStatuses(ctx, "default")
	if err != nil || len(listed) != 0 {
		t.Fatalf("ListStatuses = (%+v, %v), want empty", listed, err)
	}
}

func TestRuntimeResumePushAndSuspend(t *testing.T) {
	kube := newFakeKubeServer(t)
	var (
		pushMu    sync.Mutex
		pushCount int
		pushPaths []string
	)
	runner := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.ReadAll(r.Body)
		pushMu.Lock()
		pushCount++
		pushPaths = append(pushPaths, r.URL.Path)
		pushMu.Unlock()
		w.WriteHeader(http.StatusOK)
	}))
	defer runner.Close()

	polls := 0
	kube.onPatch = func(_ string, sbx *unstructured.Unstructured) {
		mode, _, _ := unstructured.NestedString(sbx.Object, "spec", "operatingMode")
		if mode == OperatingModeRunning {
			polls = 0
			_ = unstructured.SetNestedSlice(sbx.Object, []any{
				map[string]any{"type": "Ready", "status": "False", "reason": "DependenciesNotReady", "observedGeneration": sbx.GetGeneration()},
			}, "status", "conditions")
			_ = unstructured.SetNestedStringSlice(sbx.Object, nil, "status", "podIPs")
		} else {
			_ = unstructured.SetNestedSlice(sbx.Object, []any{
				map[string]any{"type": "Suspended", "status": "True", "reason": "PodTerminated", "observedGeneration": sbx.GetGeneration()},
			}, "status", "conditions")
			_ = unstructured.SetNestedStringSlice(sbx.Object, nil, "status", "podIPs")
		}
	}
	kube.onGet = func(_ string, sbx *unstructured.Unstructured) int {
		if sbx == nil {
			return 0
		}
		mode, _, _ := unstructured.NestedString(sbx.Object, "spec", "operatingMode")
		if mode != OperatingModeRunning {
			return 0
		}
		polls++
		if polls >= 2 {
			_ = unstructured.SetNestedSlice(sbx.Object, []any{
				map[string]any{"type": "Ready", "status": "True", "reason": "DependenciesReady", "observedGeneration": sbx.GetGeneration()},
			}, "status", "conditions")
			ip := "10.244.0.9"
			if sbx.GetGeneration() >= 4 {
				ip = "fd00::9"
			}
			_ = unstructured.SetNestedStringSlice(sbx.Object, []string{ip}, "status", "podIPs")
		}
		return 0
	}

	rt, rw := newTestRuntime(t, kube, runner)
	ctx := context.Background()
	task := sampleTask("default", "t1")

	if err := rt.Create(ctx, task, nil, nil); err != nil {
		t.Fatalf("Create: %v", err)
	}
	if err := rt.Resume(ctx, task, nil); err != nil {
		t.Fatalf("first Resume: %v", err)
	}
	if !conditionTrue(task, v1alpha1.ConditionWorkspaceReady) {
		t.Fatalf("expected WorkspaceReady=True after first resume")
	}

	if err := rt.Suspend(ctx, task); err != nil {
		t.Fatalf("Suspend: %v", err)
	}
	if err := rt.Resume(ctx, task, nil); err != nil {
		t.Fatalf("second Resume: %v", err)
	}

	pushMu.Lock()
	defer pushMu.Unlock()
	if pushCount != 2 {
		t.Fatalf("pushCount = %d, want 2", pushCount)
	}
	for _, p := range pushPaths {
		if p != v1alpha1.RunnerTaskPath {
			t.Errorf("push path = %q, want %q", p, v1alpha1.RunnerTaskPath)
		}
	}
	if len(rw.hosts) != 2 || rw.hosts[0] != "10.244.0.9:80" || rw.hosts[1] != "[fd00::9]:80" {
		t.Fatalf("runner target hosts = %v, want [10.244.0.9:80 [fd00::9]:80]", rw.hosts)
	}
}

func TestRuntimeResumeTimeoutAndTerminalAndMissing(t *testing.T) {
	kube := newFakeKubeServer(t)
	rt, _ := newTestRuntime(t, kube, nil)
	rt.readyTimeout = 40 * time.Millisecond
	rt.pollInterval = 5 * time.Millisecond
	ctx := context.Background()

	// Missing sandbox returns ErrActorNotFound.
	missing := sampleTask("default", "nope")
	if err := rt.Suspend(ctx, missing); !errors.Is(err, controller.ErrActorNotFound) {
		t.Fatalf("Suspend missing = %v, want ErrActorNotFound", err)
	}
	if err := rt.Resume(ctx, missing, nil); !errors.Is(err, controller.ErrActorNotFound) {
		t.Fatalf("Resume missing = %v, want ErrActorNotFound", err)
	}

	// Timeout wraps DeadlineExceeded (transient).
	task := sampleTask("default", "slow")
	if err := rt.Create(ctx, task, nil, nil); err != nil {
		t.Fatalf("Create: %v", err)
	}
	err := rt.Resume(ctx, task, nil)
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Resume timeout = %v, want DeadlineExceeded", err)
	}
	if !substrate.IsTransientError(err) {
		t.Fatalf("Resume timeout should be transient: %v", err)
	}

	// Terminal Ready reasons fail immediately and are not transient.
	rt.readyTimeout = 5 * time.Second
	for _, reason := range []string{"PodFailed", "InvalidConfiguration", "SandboxExpired", "PodSucceeded"} {
		kube.onPatch = func(_ string, sbx *unstructured.Unstructured) {
			_ = unstructured.SetNestedSlice(sbx.Object, []any{
				map[string]any{"type": "Ready", "status": "False", "reason": reason, "message": "boom", "observedGeneration": sbx.GetGeneration()},
			}, "status", "conditions")
		}
		err = rt.Resume(ctx, task, nil)
		if err == nil || !strings.Contains(err.Error(), reason) {
			t.Fatalf("Resume terminal (%s) = %v, want error mentioning %s", reason, err, reason)
		}
		if substrate.IsTransientError(err) {
			t.Fatalf("Resume terminal (%s) error must not be transient: %v", reason, err)
		}
	}
}

func TestRuntimeResumeSetupFailure(t *testing.T) {
	kube := newFakeKubeServer(t)
	runner := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		http.Error(w, "git clone failed", http.StatusInternalServerError)
	}))
	defer runner.Close()
	kube.onPatch = func(_ string, sbx *unstructured.Unstructured) {
		_ = unstructured.SetNestedSlice(sbx.Object, []any{
			map[string]any{"type": "Ready", "status": "True", "reason": "DependenciesReady", "observedGeneration": sbx.GetGeneration()},
		}, "status", "conditions")
		_ = unstructured.SetNestedStringSlice(sbx.Object, []string{"10.244.0.10"}, "status", "podIPs")
	}

	rt, _ := newTestRuntime(t, kube, runner)
	ctx := context.Background()
	task := sampleTask("default", "setup-fail")
	if err := rt.Create(ctx, task, nil, nil); err != nil {
		t.Fatalf("Create: %v", err)
	}
	// First resume records WorkspaceReady=False (SetupFailed) and returns nil, matching TaskManager.Resume.
	if err := rt.Resume(ctx, task, nil); err != nil {
		t.Fatalf("first Resume: %v", err)
	}
	if conditionTrue(task, v1alpha1.ConditionWorkspaceReady) {
		t.Fatalf("expected WorkspaceReady=False after setup failure")
	}
	var found bool
	for _, c := range task.GetStatus().GetConditions() {
		if c.GetType() == v1alpha1.ConditionWorkspaceReady {
			found = true
			if c.GetStatus() != "False" || c.GetReason() != v1alpha1.WorkspaceReasonSetupFailed {
				t.Fatalf("WorkspaceReady = %v, want False/%s", c, v1alpha1.WorkspaceReasonSetupFailed)
			}
		}
	}
	if !found {
		t.Fatalf("expected WorkspaceReady condition to be set")
	}

	// Once WorkspaceReady is True, an HTTP 500 is a start failure returned directly.
	setCondition(task, v1alpha1.ConditionWorkspaceReady, "True", v1alpha1.ReasonSetupComplete, "ok", time.Now())
	err := rt.Resume(ctx, task, nil)
	if err == nil || err.Error() != "git clone failed" {
		t.Fatalf("second Resume = %v, want 'git clone failed'", err)
	}
}

type failSaveStore struct {
	store.Store
	fail bool
}

func (f *failSaveStore) SaveTask(ctx context.Context, task *v1alpha1.Task) error {
	if f.fail {
		return errors.New("save failed")
	}
	return f.Store.SaveTask(ctx, task)
}

func TestServerCreateTaskConflictDeleteAndDigest(t *testing.T) {
	ctx := context.Background()
	kube := newFakeKubeServer(t)
	kube.namespaces["default"] = true
	// Pre-existing Sandbox carrying the ax-server label (e.g. from another AX instance).
	kube.sandboxes["default/existing"] = &unstructured.Unstructured{
		Object: map[string]any{
			"apiVersion": SandboxAPIVersion,
			"kind":       SandboxKind,
			"metadata": map[string]any{
				"name":            "existing",
				"namespace":       "default",
				"uid":             "uid-other-deployment",
				"resourceVersion": "10",
				"labels":          map[string]any{ManagedByLabelKey: ManagedByLabelValue},
			},
			"spec": map[string]any{"operatingMode": OperatingModeSuspended},
		},
	}

	rt, _ := newTestRuntime(t, kube, nil)
	st := &failSaveStore{Store: memory.NewStore()}
	srv := server.NewServerWithRuntime(st, rt)

	// 409 conflict during CreateTask must NOT delete the pre-existing labeled Sandbox.
	_, err := srv.CreateTask(ctx, &v1alpha1.CreateTaskRequest{
		Task: &v1alpha1.Task{
			Metadata: &v1alpha1.ObjectMeta{Name: "existing"},
			Spec:     &v1alpha1.TaskSpec{Profile: &v1alpha1.Profile{Image: testAgentImage}},
		},
	})
	if err == nil {
		t.Fatalf("expected CreateTask to fail on existing Sandbox")
	}
	if sbx := kube.sandboxes["default/existing"]; sbx == nil || sbx.GetUID() != "uid-other-deployment" {
		t.Fatalf("pre-existing labeled Sandbox was deleted or altered: %v", sbx)
	}

	// Normal CreateTask followed by DeleteTask (which reloads from store with empty actor_uid).
	if _, err := srv.CreateTask(ctx, &v1alpha1.CreateTaskRequest{
		Task: &v1alpha1.Task{
			Metadata: &v1alpha1.ObjectMeta{Name: "normal"},
			Spec:     &v1alpha1.TaskSpec{Profile: &v1alpha1.Profile{Image: testAgentImage}},
		},
	}); err != nil {
		t.Fatalf("CreateTask normal: %v", err)
	}
	stored, err := st.GetTask(ctx, "default", "normal")
	if err != nil || stored.GetStatus().GetActorUid() != "" {
		t.Fatalf("stored task = (%v, %v), want empty actor_uid", stored, err)
	}
	if _, err := srv.DeleteTask(ctx, &v1alpha1.DeleteTaskRequest{Name: "normal"}); err != nil {
		t.Fatalf("DeleteTask normal: %v", err)
	}
	if _, exists := kube.sandboxes["default/normal"]; exists {
		t.Fatalf("expected normal Sandbox to be deleted")
	}

	// Rollback after SaveTask failure DOES delete the Sandbox this request created.
	st.fail = true
	_, err = srv.CreateTask(ctx, &v1alpha1.CreateTaskRequest{
		Task: &v1alpha1.Task{
			Metadata: &v1alpha1.ObjectMeta{Name: "rollback"},
			Spec:     &v1alpha1.TaskSpec{Profile: &v1alpha1.Profile{Image: testAgentImage}},
		},
	})
	if err == nil {
		t.Fatalf("expected CreateTask to fail when SaveTask fails")
	}
	if _, exists := kube.sandboxes["default/rollback"]; exists {
		t.Fatalf("expected rollback Sandbox to be deleted after SaveTask failure")
	}
	st.fail = false

	// Direct tagged image and inherited tagged image from Workspace are rejected as FailedPrecondition.
	_, err = srv.CreateTask(ctx, &v1alpha1.CreateTaskRequest{
		Task: &v1alpha1.Task{
			Metadata: &v1alpha1.ObjectMeta{Name: "tagged-direct"},
			Spec:     &v1alpha1.TaskSpec{Profile: &v1alpha1.Profile{Image: "alpine:3.21"}},
		},
	})
	if status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("direct tagged image err = %v (code %v), want FailedPrecondition", err, status.Code(err))
	}
	if _, err := srv.CreateWorkspace(ctx, &v1alpha1.CreateWorkspaceRequest{
		Workspace: &v1alpha1.Workspace{
			Metadata: &v1alpha1.ObjectMeta{Name: "ws-tagged"},
			Spec:     &v1alpha1.WorkspaceSpec{Profile: &v1alpha1.Profile{Image: "alpine:3.21"}},
		},
	}); err != nil {
		t.Fatalf("CreateWorkspace: %v", err)
	}
	_, err = srv.CreateTask(ctx, &v1alpha1.CreateTaskRequest{
		Task: &v1alpha1.Task{
			Metadata: &v1alpha1.ObjectMeta{Name: "tagged-inherited"},
			Spec:     &v1alpha1.TaskSpec{Workspace: &v1alpha1.WorkspaceRef{Name: "ws-tagged"}},
		},
	})
	if status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("inherited tagged image err = %v (code %v), want FailedPrecondition", err, status.Code(err))
	}
}

func TestRuntimePatchConflictAndTOCTOU(t *testing.T) {
	ctx := context.Background()

	t.Run("retries on benign RV bump", func(t *testing.T) {
		kube := newFakeKubeServer(t)
		rt, _ := newTestRuntime(t, kube, nil)
		task := sampleTask("default", "t1")
		if err := rt.Create(ctx, task, nil, nil); err != nil {
			t.Fatalf("Create: %v", err)
		}
		bumped := false
		kube.beforePatch = func(_ string, sbx *unstructured.Unstructured) {
			if !bumped {
				bumped = true
				kube.bumpRV(sbx)
			}
		}
		if err := rt.Suspend(ctx, task); err != nil {
			t.Fatalf("Suspend after RV bump: %v", err)
		}
	})

	t.Run("fails when label stripped before patch", func(t *testing.T) {
		kube := newFakeKubeServer(t)
		rt, _ := newTestRuntime(t, kube, nil)
		task := sampleTask("default", "t2")
		if err := rt.Create(ctx, task, nil, nil); err != nil {
			t.Fatalf("Create: %v", err)
		}
		kube.beforePatch = func(_ string, sbx *unstructured.Unstructured) {
			sbx.SetLabels(nil)
			kube.bumpRV(sbx)
		}
		if err := rt.Suspend(ctx, task); err == nil {
			t.Fatalf("expected Suspend to fail when label was stripped")
		}
		if kube.sandboxes["default/t2"].GetGeneration() != 1 {
			t.Fatalf("unlabeled Sandbox must not have been patched")
		}
	})

	t.Run("fails when replaced before patch", func(t *testing.T) {
		kube := newFakeKubeServer(t)
		rt, _ := newTestRuntime(t, kube, nil)
		task := sampleTask("default", "t3")
		if err := rt.Create(ctx, task, nil, nil); err != nil {
			t.Fatalf("Create: %v", err)
		}
		kube.beforePatch = func(_ string, sbx *unstructured.Unstructured) {
			sbx.SetUID("uid-replacement")
			kube.bumpRV(sbx)
		}
		if err := rt.Suspend(ctx, task); err == nil {
			t.Fatalf("expected Suspend to fail when Sandbox was replaced")
		}
		if kube.sandboxes["default/t3"].GetGeneration() != 1 {
			t.Fatalf("replacement Sandbox must not have been patched")
		}
	})
}

func TestRuntimeDeletePreconditionsAndPostDeleteErrors(t *testing.T) {
	ctx := context.Background()

	t.Run("retries on benign RV bump", func(t *testing.T) {
		kube := newFakeKubeServer(t)
		rt, _ := newTestRuntime(t, kube, nil)
		task := sampleTask("default", "d1")
		if err := rt.Create(ctx, task, nil, nil); err != nil {
			t.Fatalf("Create: %v", err)
		}
		bumped := false
		kube.beforeDelete = func(_ string, sbx *unstructured.Unstructured) {
			if !bumped {
				bumped = true
				kube.bumpRV(sbx)
			}
		}
		if err := rt.DeleteTask(ctx, task); err != nil {
			t.Fatalf("DeleteTask: %v", err)
		}
		if _, exists := kube.sandboxes["default/d1"]; exists {
			t.Fatalf("expected Sandbox to be deleted after retry")
		}
	})

	t.Run("skips when replaced before delete", func(t *testing.T) {
		kube := newFakeKubeServer(t)
		rt, _ := newTestRuntime(t, kube, nil)
		task := sampleTask("default", "d2")
		if err := rt.Create(ctx, task, nil, nil); err != nil {
			t.Fatalf("Create: %v", err)
		}
		kube.beforeDelete = func(_ string, sbx *unstructured.Unstructured) {
			sbx.SetUID("uid-new")
			kube.bumpRV(sbx)
		}
		if err := rt.DeleteTask(ctx, task); err != nil {
			t.Fatalf("DeleteTask: %v", err)
		}
		if sbx := kube.sandboxes["default/d2"]; sbx == nil || sbx.GetUID() != "uid-new" {
			t.Fatalf("replacement Sandbox must not be deleted: %v", sbx)
		}
	})

	t.Run("skips when label stripped before delete", func(t *testing.T) {
		kube := newFakeKubeServer(t)
		rt, _ := newTestRuntime(t, kube, nil)
		task := sampleTask("default", "d2b")
		if err := rt.Create(ctx, task, nil, nil); err != nil {
			t.Fatalf("Create: %v", err)
		}
		kube.beforeDelete = func(_ string, sbx *unstructured.Unstructured) {
			sbx.SetLabels(nil)
			kube.bumpRV(sbx)
		}
		if err := rt.DeleteTask(ctx, task); err != nil {
			t.Fatalf("DeleteTask: %v", err)
		}
		if _, exists := kube.sandboxes["default/d2b"]; !exists {
			t.Fatalf("unlabeled Sandbox must not be deleted")
		}
	})

	t.Run("returns non-404 post-delete errors", func(t *testing.T) {
		for _, code := range []int{http.StatusForbidden, http.StatusServiceUnavailable} {
			kube := newFakeKubeServer(t)
			kube.deleteDelay = 5
			rt, _ := newTestRuntime(t, kube, nil)
			task := sampleTask("default", "d3")
			if err := rt.Create(ctx, task, nil, nil); err != nil {
				t.Fatalf("Create: %v", err)
			}
			getCount := 0
			kube.onGet = func(_ string, _ *unstructured.Unstructured) int {
				getCount++
				if getCount >= 2 {
					return code
				}
				return 0
			}
			err := rt.DeleteTask(ctx, task)
			if err == nil {
				t.Fatalf("expected error on post-delete HTTP %d", code)
			}
			if code == http.StatusServiceUnavailable && !substrate.IsTransientError(err) {
				t.Fatalf("expected 503 error to be transient: %v", err)
			}
		}
	})

	t.Run("treats UID change after delete as deleted", func(t *testing.T) {
		kube := newFakeKubeServer(t)
		rt, _ := newTestRuntime(t, kube, nil)
		task := sampleTask("default", "d4")
		if err := rt.Create(ctx, task, nil, nil); err != nil {
			t.Fatalf("Create: %v", err)
		}
		kube.afterDelete = func(key string) {
			kube.sandboxes[key] = &unstructured.Unstructured{
				Object: map[string]any{
					"apiVersion": SandboxAPIVersion,
					"kind":       SandboxKind,
					"metadata":   map[string]any{"name": "d4", "namespace": "default", "uid": "uid-recreated"},
				},
			}
		}
		if err := rt.DeleteTask(ctx, task); err != nil {
			t.Fatalf("DeleteTask: %v", err)
		}
	})
}

func TestRuntimeResumePollDetectsReplacementOrUnlabel(t *testing.T) {
	ctx := context.Background()
	for _, tc := range []struct {
		name   string
		mutate func(sbx *unstructured.Unstructured)
	}{
		{name: "replaced UID", mutate: func(sbx *unstructured.Unstructured) { sbx.SetUID("uid-evil") }},
		{name: "label stripped", mutate: func(sbx *unstructured.Unstructured) { sbx.SetLabels(nil) }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			kube := newFakeKubeServer(t)
			var pushes atomic.Int32
			runner := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				pushes.Add(1)
				w.WriteHeader(http.StatusOK)
			}))
			defer runner.Close()

			rt, _ := newTestRuntime(t, kube, runner)
			task := sampleTask("default", "r1")
			if err := rt.Create(ctx, task, nil, nil); err != nil {
				t.Fatalf("Create: %v", err)
			}
			getCount := 0
			kube.onGet = func(_ string, sbx *unstructured.Unstructured) int {
				getCount++
				// First GET is requireManagedSandbox before PATCH; mutate on subsequent poll GET.
				if getCount >= 2 {
					tc.mutate(sbx)
					_ = unstructured.SetNestedSlice(sbx.Object, []any{
						map[string]any{"type": "Ready", "status": "True", "reason": "DependenciesReady", "observedGeneration": sbx.GetGeneration()},
					}, "status", "conditions")
					_ = unstructured.SetNestedStringSlice(sbx.Object, []string{"10.244.0.99"}, "status", "podIPs")
				}
				return 0
			}
			if err := rt.Resume(ctx, task, nil); err == nil {
				t.Fatalf("expected Resume to fail on %s", tc.name)
			}
			if pushes.Load() != 0 {
				t.Fatalf("runner received %d pushes, want 0", pushes.Load())
			}
		})
	}
}
