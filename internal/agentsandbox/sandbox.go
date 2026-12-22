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
	"errors"
	"fmt"
	"path"

	"github.com/google/ax/internal/resources"
	"github.com/google/ax/internal/server"
	"github.com/google/ax/pkg/apis/v1alpha1"
	refname "github.com/google/go-containerregistry/pkg/name"
	"k8s.io/apimachinery/pkg/api/resource"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
)

const (
	// SandboxGroup is the API group of the core Sandbox CRD.
	SandboxGroup = "agents.x-k8s.io"
	// SandboxVersion is the API version of the core Sandbox CRD.
	SandboxVersion = "v1beta1"
	// SandboxAPIVersion is the group/version string for Sandbox manifests.
	SandboxAPIVersion = SandboxGroup + "/" + SandboxVersion
	// SandboxKind is the Kubernetes kind for a Sandbox.
	SandboxKind = "Sandbox"
	// SandboxResource is the plural REST resource name for Sandboxes.
	SandboxResource = "sandboxes"

	// ManagedByLabelKey and ManagedByLabelValue identify Sandboxes created by
	// this runtime.
	ManagedByLabelKey   = "app.kubernetes.io/managed-by"
	ManagedByLabelValue = "ax-server"
	// ManagedBySelector selects only Sandboxes created by this runtime.
	ManagedBySelector = ManagedByLabelKey + "=" + ManagedByLabelValue

	// OperatingModeRunning asks the controller to run a backing Pod.
	OperatingModeRunning = "Running"
	// OperatingModeSuspended asks the controller to terminate the backing Pod
	// while keeping the Sandbox and its volume claims.
	OperatingModeSuspended = "Suspended"

	// DefaultCPUMillicores and DefaultMemoryBytes match internal/substrate's
	// defaults without importing internal/substrate or ateapipb.
	// TestDefaultResourcesMatchSubstrate verifies equality.
	DefaultCPUMillicores int64 = 1000
	DefaultMemoryBytes   int64 = 512 << 20

	// DefaultWorkspaceSize is the default size of the /workspace claim.
	DefaultWorkspaceSize = "1Gi"

	runnerVolumeName    = "ax-runner"
	workspaceVolumeName = "workspace"
	guestContainerName  = "guest"
	runnerPort          = int64(80)

	conditionReady     = "Ready"
	conditionSuspended = "Suspended"

	reasonPodFailed            = "PodFailed"
	reasonPodSucceeded         = "PodSucceeded"
	reasonSandboxExpired       = "SandboxExpired"
	reasonInvalidConfiguration = "InvalidConfiguration"
)

// ValidateWorkspaceSize checks that size is a positive Kubernetes quantity.
func ValidateWorkspaceSize(size string) error {
	q, err := resource.ParseQuantity(size)
	if err != nil {
		return fmt.Errorf("invalid workspace size %q: %w", size, err)
	}
	if q.Sign() <= 0 {
		return fmt.Errorf("workspace size %q must be greater than zero", size)
	}
	return nil
}

// BuildSandbox constructs the unstructured agents.x-k8s.io/v1beta1 Sandbox
// object for task using effectiveProfile, runnerVolumeImage, and workspaceSize.
// The Sandbox starts in operatingMode Suspended.
func BuildSandbox(task *v1alpha1.Task, effectiveProfile *v1alpha1.Profile, runnerVolumeImage, workspaceSize string) (*unstructured.Unstructured, error) {
	name := task.GetMetadata().GetName()
	if name == "" {
		return nil, errors.New("task metadata.name is required")
	}
	ns := atespaceOrDefault(task.GetMetadata().GetAtespace())

	image := effectiveProfile.GetImage()
	if image == "" {
		return nil, errors.New("effective profile image is required")
	}
	if _, err := refname.NewDigest(image); err != nil {
		return nil, fmt.Errorf("%w: profile image %q must be pinned by digest (name@sha256:...): %w", server.ErrUnsupported, image, err)
	}
	if runnerVolumeImage == "" {
		return nil, errors.New("runner volume image is required")
	}
	if workspaceSize == "" {
		workspaceSize = DefaultWorkspaceSize
	}
	if err := ValidateWorkspaceSize(workspaceSize); err != nil {
		return nil, err
	}

	cpuMillicores := DefaultCPUMillicores
	if cpu := effectiveProfile.GetResources().GetLimits().GetCpu(); cpu != "" {
		parsed, err := resources.ParseCPUMillicores(cpu)
		if err != nil {
			return nil, fmt.Errorf("profile cpu limit: %w", err)
		}
		cpuMillicores = parsed
	}
	memoryBytes := DefaultMemoryBytes
	if mem := effectiveProfile.GetResources().GetLimits().GetMemory(); mem != "" {
		parsed, err := resources.ParseMemoryBytes(mem)
		if err != nil {
			return nil, fmt.Errorf("profile memory limit: %w", err)
		}
		memoryBytes = parsed
	}

	container := map[string]any{
		"name":    guestContainerName,
		"image":   image,
		"command": []any{path.Join(v1alpha1.RunnerMountPath, "ax-runner")},
		"readinessProbe": map[string]any{
			"httpGet": map[string]any{
				"path": "/readyz",
				"port": runnerPort,
			},
		},
		"resources": map[string]any{
			"limits": map[string]any{
				"cpu":    resource.NewMilliQuantity(cpuMillicores, resource.DecimalSI).String(),
				"memory": resource.NewQuantity(memoryBytes, resource.BinarySI).String(),
			},
		},
		"securityContext": map[string]any{
			"capabilities": map[string]any{
				"add": []any{"SETUID", "SETGID", "CHOWN"},
			},
		},
		"volumeMounts": []any{
			map[string]any{
				"name":      workspaceVolumeName,
				"mountPath": v1alpha1.DefaultWorkspacePath,
			},
			map[string]any{
				"name":      runnerVolumeName,
				"mountPath": v1alpha1.RunnerMountPath,
				"readOnly":  true,
			},
		},
	}

	if env := task.GetSpec().GetEnv(); len(env) > 0 {
		envList := make([]any, 0, len(env))
		for _, e := range env {
			envList = append(envList, map[string]any{
				"name":  e.GetName(),
				"value": e.GetValue(),
			})
		}
		container["env"] = envList
	}

	return &unstructured.Unstructured{
		Object: map[string]any{
			"apiVersion": SandboxAPIVersion,
			"kind":       SandboxKind,
			"metadata": map[string]any{
				"name":      name,
				"namespace": ns,
				"labels": map[string]any{
					ManagedByLabelKey: ManagedByLabelValue,
				},
			},
			"spec": map[string]any{
				"operatingMode": OperatingModeSuspended,
				"service":       false,
				"podTemplate": map[string]any{
					"spec": map[string]any{
						"automountServiceAccountToken": false,
						"containers":                   []any{container},
						"volumes": []any{
							map[string]any{
								"name": runnerVolumeName,
								"image": map[string]any{
									"reference": runnerVolumeImage,
								},
							},
						},
					},
				},
				"volumeClaimTemplates": []any{
					map[string]any{
						"metadata": map[string]any{
							"name": workspaceVolumeName,
						},
						"spec": map[string]any{
							"accessModes": []any{"ReadWriteOnce"},
							"resources": map[string]any{
								"requests": map[string]any{
									"storage": workspaceSize,
								},
							},
						},
					},
				},
			},
		},
	}, nil
}

type sandboxCondition struct {
	status             string
	reason             string
	message            string
	observedGeneration int64
	found              bool
}

func (c sandboxCondition) isStaleFor(generation int64) bool {
	return generation > 0 && c.observedGeneration > 0 && c.observedGeneration < generation
}

func findCondition(obj *unstructured.Unstructured, condType string) sandboxCondition {
	if obj == nil {
		return sandboxCondition{}
	}
	conds, found, err := unstructured.NestedSlice(obj.Object, "status", "conditions")
	if err != nil || !found {
		return sandboxCondition{}
	}
	for _, raw := range conds {
		m, ok := raw.(map[string]any)
		if !ok {
			continue
		}
		t, _, _ := unstructured.NestedString(m, "type")
		if t != condType {
			continue
		}
		st, _, _ := unstructured.NestedString(m, "status")
		reason, _, _ := unstructured.NestedString(m, "reason")
		msg, _, _ := unstructured.NestedString(m, "message")
		obsGen, _, _ := unstructured.NestedInt64(m, "observedGeneration")
		return sandboxCondition{
			status:             st,
			reason:             reason,
			message:            msg,
			observedGeneration: obsGen,
			found:              true,
		}
	}
	return sandboxCondition{}
}

func isTerminalReadyReason(reason string) bool {
	switch reason {
	case reasonPodFailed, reasonPodSucceeded, reasonSandboxExpired, reasonInvalidConfiguration:
		return true
	default:
		return false
	}
}

func isManagedByAX(obj *unstructured.Unstructured) bool {
	if obj == nil {
		return false
	}
	return obj.GetLabels()[ManagedByLabelKey] == ManagedByLabelValue
}

func firstPodIP(obj *unstructured.Unstructured) string {
	if obj == nil {
		return ""
	}
	ips, found, err := unstructured.NestedStringSlice(obj.Object, "status", "podIPs")
	if err != nil || !found || len(ips) == 0 {
		return ""
	}
	return ips[0]
}

// StatusFromSandbox translates an unstructured Sandbox into a backend-neutral
// server.RuntimeStatus. A nil obj maps to not found (UNSPECIFIED /
// ActorNotFound). REVERTING is never produced.
func StatusFromSandbox(obj *unstructured.Unstructured) server.RuntimeStatus {
	if obj == nil {
		return server.RuntimeStatus{
			State:       v1alpha1.TaskState_TASK_STATE_UNSPECIFIED,
			ReadyReason: v1alpha1.ReasonActorNotFound,
			Message:     "The task's sandbox no longer exists",
			Found:       false,
		}
	}

	rs := server.RuntimeStatus{
		Name:  obj.GetName(),
		UID:   string(obj.GetUID()),
		Found: true,
	}
	if !obj.GetDeletionTimestamp().IsZero() {
		rs.State = v1alpha1.TaskState_TASK_STATE_DELETING
		rs.ReadyReason = v1alpha1.ReasonTerminating
		rs.Message = "Sandbox is being deleted"
		return rs
	}

	gen := obj.GetGeneration()
	mode, _, _ := unstructured.NestedString(obj.Object, "spec", "operatingMode")
	if mode == OperatingModeSuspended {
		susp := findCondition(obj, conditionSuspended)
		if susp.found && !susp.isStaleFor(gen) && susp.status == "True" {
			rs.State = v1alpha1.TaskState_TASK_STATE_SUSPENDED
			rs.ReadyReason = v1alpha1.ReasonSuspended
			rs.Message = "Sandbox is suspended"
			return rs
		}
		rs.State = v1alpha1.TaskState_TASK_STATE_SUSPENDING
		rs.ReadyReason = v1alpha1.ReasonSuspending
		rs.Message = "Sandbox is suspending"
		return rs
	}

	ready := findCondition(obj, conditionReady)
	if ready.found && !ready.isStaleFor(gen) {
		switch {
		case ready.status == "True":
			rs.State = v1alpha1.TaskState_TASK_STATE_RUNNING
			rs.ReadyReason = v1alpha1.ReasonTaskRunning
			return rs
		case ready.status == "False" && isTerminalReadyReason(ready.reason):
			rs.State = v1alpha1.TaskState_TASK_STATE_CRASHED
			rs.ReadyReason = v1alpha1.ReasonSandboxCrashed
			if ready.message != "" {
				rs.Message = ready.message
			} else {
				rs.Message = "Sandbox crashed: " + ready.reason
			}
			return rs
		}
	}

	rs.State = v1alpha1.TaskState_TASK_STATE_RESUMING
	rs.ReadyReason = v1alpha1.ReasonResuming
	if ready.found && !ready.isStaleFor(gen) && ready.message != "" {
		rs.Message = ready.message
	} else {
		rs.Message = "Sandbox is starting"
	}
	return rs
}

func atespaceOrDefault(atespace string) string {
	if atespace == "" {
		return v1alpha1.DefaultAtespace
	}
	return atespace
}
