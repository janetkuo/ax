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
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/google/ax/internal/server"
	"github.com/google/ax/internal/substrate"
	"github.com/google/ax/pkg/apis/v1alpha1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
)

func TestDefaultResourcesMatchSubstrate(t *testing.T) {
	if DefaultCPUMillicores != substrate.DefaultCPUMillicores {
		t.Errorf("DefaultCPUMillicores = %d, want %d", DefaultCPUMillicores, substrate.DefaultCPUMillicores)
	}
	if DefaultMemoryBytes != substrate.DefaultMemoryBytes {
		t.Errorf("DefaultMemoryBytes = %d, want %d", DefaultMemoryBytes, substrate.DefaultMemoryBytes)
	}
}

func TestBuildSandboxGolden(t *testing.T) {
	task := &v1alpha1.Task{
		Metadata: &v1alpha1.ObjectMeta{
			Atespace: "team-a",
			Name:     "demo-task",
		},
		Spec: &v1alpha1.TaskSpec{
			Env: []*v1alpha1.EnvVar{
				{Name: "FOO", Value: "bar"},
				{Name: "EMPTY", Value: ""},
			},
		},
	}
	profile := &v1alpha1.Profile{
		Image: "ghcr.io/example/agent@sha256:" + strings.Repeat("a", 64),
	}
	runnerImg := "ghcr.io/google/ax/ax-runner-volume@sha256:" + strings.Repeat("b", 64)

	obj, err := BuildSandbox(task, profile, runnerImg, "2Gi")
	if err != nil {
		t.Fatalf("BuildSandbox: %v", err)
	}
	// Verify all nested values conform to unstructured.Unstructured's JSON types.
	_ = obj.DeepCopy()

	raw, err := json.MarshalIndent(obj.Object, "", "  ")
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	raw = append(raw, '\n')

	goldenPath := filepath.Join("testdata", "sandbox.golden.json")
	want, err := os.ReadFile(goldenPath)
	if err != nil {
		t.Fatalf("read golden: %v", err)
	}
	if !bytes.Equal(raw, want) {
		t.Fatalf("BuildSandbox JSON mismatch:\n--- got ---\n%s\n--- want ---\n%s", raw, want)
	}
}

func TestBuildSandboxCustomResources(t *testing.T) {
	task := &v1alpha1.Task{
		Metadata: &v1alpha1.ObjectMeta{Name: "sized"},
	}
	profile := &v1alpha1.Profile{
		Image: "ghcr.io/example/agent@sha256:" + strings.Repeat("a", 64),
		Resources: &v1alpha1.ResourcesSpec{
			Limits: &v1alpha1.ResourceList{
				Cpu:    "500m",
				Memory: "2Gi",
			},
		},
	}
	runnerImg := "ghcr.io/google/ax/ax-runner-volume@sha256:" + strings.Repeat("b", 64)

	obj, err := BuildSandbox(task, profile, runnerImg, "")
	if err != nil {
		t.Fatalf("BuildSandbox: %v", err)
	}
	if obj.GetNamespace() != v1alpha1.DefaultAtespace {
		t.Errorf("namespace = %q, want %q", obj.GetNamespace(), v1alpha1.DefaultAtespace)
	}
	containers, _, _ := unstructured.NestedSlice(obj.Object, "spec", "podTemplate", "spec", "containers")
	c := containers[0].(map[string]any)
	cpu, _, _ := unstructured.NestedString(c, "resources", "limits", "cpu")
	mem, _, _ := unstructured.NestedString(c, "resources", "limits", "memory")
	if cpu != "500m" || mem != "2Gi" {
		t.Errorf("limits = cpu:%q mem:%q, want 500m / 2Gi", cpu, mem)
	}
	if _, hasEnv := c["env"]; hasEnv {
		t.Errorf("expected env to be omitted when spec.env is empty")
	}
}

func TestBuildSandboxRejectsUnpinnedImage(t *testing.T) {
	task := &v1alpha1.Task{Metadata: &v1alpha1.ObjectMeta{Name: "unpinned"}}
	runnerImg := "ghcr.io/google/ax/ax-runner-volume@sha256:" + strings.Repeat("b", 64)
	for _, img := range []string{"alpine:3.21", "ghcr.io/example/agent:latest", "alpine"} {
		_, err := BuildSandbox(task, &v1alpha1.Profile{Image: img}, runnerImg, "1Gi")
		if !errors.Is(err, server.ErrUnsupported) {
			t.Errorf("BuildSandbox(image=%q) = %v, want server.ErrUnsupported", img, err)
		}
	}
}

func makeSandbox(mode string, deleting bool, conds ...map[string]any) *unstructured.Unstructured {
	meta := map[string]any{
		"name":       "s1",
		"namespace":  "default",
		"uid":        "uid-123",
		"generation": int64(2),
	}
	if deleting {
		meta["deletionTimestamp"] = "2026-01-01T00:00:00Z"
	}
	rawConds := make([]any, 0, len(conds))
	for _, c := range conds {
		rawConds = append(rawConds, c)
	}
	return &unstructured.Unstructured{
		Object: map[string]any{
			"apiVersion": SandboxAPIVersion,
			"kind":       SandboxKind,
			"metadata":   meta,
			"spec": map[string]any{
				"operatingMode": mode,
			},
			"status": map[string]any{
				"conditions": rawConds,
			},
		},
	}
}

func TestStatusFromSandbox(t *testing.T) {
	tests := []struct {
		name        string
		obj         *unstructured.Unstructured
		wantFound   bool
		wantState   v1alpha1.TaskState
		wantReason  string
		wantMessage string
	}{
		{
			name:       "not found",
			obj:        nil,
			wantFound:  false,
			wantState:  v1alpha1.TaskState_TASK_STATE_UNSPECIFIED,
			wantReason: v1alpha1.ReasonActorNotFound,
		},
		{
			name:       "deletionTimestamp set",
			obj:        makeSandbox(OperatingModeRunning, true),
			wantFound:  true,
			wantState:  v1alpha1.TaskState_TASK_STATE_DELETING,
			wantReason: v1alpha1.ReasonTerminating,
		},
		{
			name: "suspended with Suspended=True",
			obj: makeSandbox(OperatingModeSuspended, false, map[string]any{
				"type":               "Suspended",
				"status":             "True",
				"reason":             "PodTerminated",
				"observedGeneration": int64(2),
			}),
			wantFound:  true,
			wantState:  v1alpha1.TaskState_TASK_STATE_SUSPENDED,
			wantReason: v1alpha1.ReasonSuspended,
		},
		{
			name: "suspended with Suspended=False",
			obj: makeSandbox(OperatingModeSuspended, false, map[string]any{
				"type":               "Suspended",
				"status":             "False",
				"reason":             "PodTerminating",
				"observedGeneration": int64(2),
			}),
			wantFound:  true,
			wantState:  v1alpha1.TaskState_TASK_STATE_SUSPENDING,
			wantReason: v1alpha1.ReasonSuspending,
		},
		{
			name:       "suspended with no condition yet",
			obj:        makeSandbox(OperatingModeSuspended, false),
			wantFound:  true,
			wantState:  v1alpha1.TaskState_TASK_STATE_SUSPENDING,
			wantReason: v1alpha1.ReasonSuspending,
		},
		{
			name: "running with Ready=True",
			obj: makeSandbox(OperatingModeRunning, false, map[string]any{
				"type":               "Ready",
				"status":             "True",
				"reason":             "DependenciesReady",
				"observedGeneration": int64(2),
			}),
			wantFound:  true,
			wantState:  v1alpha1.TaskState_TASK_STATE_RUNNING,
			wantReason: v1alpha1.ReasonTaskRunning,
		},
		{
			name: "running with Ready=False PodFailed",
			obj: makeSandbox(OperatingModeRunning, false, map[string]any{
				"type":               "Ready",
				"status":             "False",
				"reason":             "PodFailed",
				"message":            "Pod failed; exit code 137",
				"observedGeneration": int64(2),
			}),
			wantFound:   true,
			wantState:   v1alpha1.TaskState_TASK_STATE_CRASHED,
			wantReason:  v1alpha1.ReasonSandboxCrashed,
			wantMessage: "Pod failed; exit code 137",
		},
		{
			name: "running with Ready=False PodSucceeded",
			obj: makeSandbox(OperatingModeRunning, false, map[string]any{
				"type":               "Ready",
				"status":             "False",
				"reason":             "PodSucceeded",
				"message":            "Pod completed successfully",
				"observedGeneration": int64(2),
			}),
			wantFound:   true,
			wantState:   v1alpha1.TaskState_TASK_STATE_CRASHED,
			wantReason:  v1alpha1.ReasonSandboxCrashed,
			wantMessage: "Pod completed successfully",
		},
		{
			name: "running with Ready=False SandboxExpired",
			obj: makeSandbox(OperatingModeRunning, false, map[string]any{
				"type":               "Ready",
				"status":             "False",
				"reason":             "SandboxExpired",
				"message":            "shutdownTime reached",
				"observedGeneration": int64(2),
			}),
			wantFound:   true,
			wantState:   v1alpha1.TaskState_TASK_STATE_CRASHED,
			wantReason:  v1alpha1.ReasonSandboxCrashed,
			wantMessage: "shutdownTime reached",
		},
		{
			name: "running with Ready=False InvalidConfiguration",
			obj: makeSandbox(OperatingModeRunning, false, map[string]any{
				"type":               "Ready",
				"status":             "False",
				"reason":             "InvalidConfiguration",
				"message":            "name too long",
				"observedGeneration": int64(2),
			}),
			wantFound:   true,
			wantState:   v1alpha1.TaskState_TASK_STATE_CRASHED,
			wantReason:  v1alpha1.ReasonSandboxCrashed,
			wantMessage: "name too long",
		},
		{
			name: "running with Ready=False DependenciesNotReady",
			obj: makeSandbox(OperatingModeRunning, false, map[string]any{
				"type":               "Ready",
				"status":             "False",
				"reason":             "DependenciesNotReady",
				"message":            "Pod is Pending",
				"observedGeneration": int64(2),
			}),
			wantFound:   true,
			wantState:   v1alpha1.TaskState_TASK_STATE_RESUMING,
			wantReason:  v1alpha1.ReasonResuming,
			wantMessage: "Pod is Pending",
		},
		{
			name:       "running with stale Ready=True stays resuming",
			obj:        makeSandbox(OperatingModeRunning, false, map[string]any{"type": "Ready", "status": "True", "observedGeneration": int64(1)}),
			wantFound:  true,
			wantState:  v1alpha1.TaskState_TASK_STATE_RESUMING,
			wantReason: v1alpha1.ReasonResuming,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := StatusFromSandbox(tt.obj)
			if got.Found != tt.wantFound {
				t.Errorf("Found = %v, want %v", got.Found, tt.wantFound)
			}
			if got.State != tt.wantState {
				t.Errorf("State = %v, want %v", got.State, tt.wantState)
			}
			if got.ReadyReason != tt.wantReason {
				t.Errorf("ReadyReason = %q, want %q", got.ReadyReason, tt.wantReason)
			}
			if tt.wantMessage != "" && got.Message != tt.wantMessage {
				t.Errorf("Message = %q, want %q", got.Message, tt.wantMessage)
			}
			if got.State == v1alpha1.TaskState_TASK_STATE_REVERTING {
				t.Errorf("REVERTING must never be produced")
			}
			if tt.wantFound && (got.Name != "s1" || got.UID != "uid-123") {
				t.Errorf("Name/UID = %q/%q, want s1/uid-123", got.Name, got.UID)
			}
		})
	}
}
