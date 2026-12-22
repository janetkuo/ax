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
	"log/slog"
	"net"
	"net/http"
	"slices"
	"strings"
	"time"

	"github.com/google/ax/internal/apivalidation"
	"github.com/google/ax/internal/controller"
	"github.com/google/ax/internal/server"
	"github.com/google/ax/pkg/apis/v1alpha1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/types"
)

const maxConflictRetries = 5

var (
	_ server.TaskRuntime      = (*Runtime)(nil)
	_ server.TaskStatusReader = (*Runtime)(nil)

	reservedNamespaces = []string{
		"kube-system",
		"kube-public",
		"kube-node-lease",
		"agent-sandbox-system",
	}
)

// RuntimeOptions configures a Runtime.
type RuntimeOptions struct {
	RunnerVolumeImage     string
	WorkspaceSize         string
	ServerNamespace       string
	WorkspaceReadyTimeout time.Duration
	PollInterval          time.Duration
	RunnerHTTPClient      *http.Client
}

// Runtime manages AX Tasks on agent-sandbox using core Sandbox objects.
type Runtime struct {
	client            *Client
	runnerVolumeImage string
	workspaceSize     string
	serverNamespace   string
	readyTimeout      time.Duration
	pollInterval      time.Duration
	runnerHTTP        *http.Client
}

// NewRuntime constructs a Runtime backed by client.
func NewRuntime(client *Client, opts RuntimeOptions) (*Runtime, error) {
	if client == nil {
		return nil, errors.New("kubernetes client is required")
	}
	if opts.RunnerVolumeImage == "" {
		return nil, errors.New("runner volume image is required")
	}
	wsSize := opts.WorkspaceSize
	if wsSize == "" {
		wsSize = DefaultWorkspaceSize
	}
	if err := ValidateWorkspaceSize(wsSize); err != nil {
		return nil, err
	}
	readyTimeout := opts.WorkspaceReadyTimeout
	if readyTimeout <= 0 {
		readyTimeout = controller.DefaultWorkspaceReadyTimeout
	}
	pollInterval := opts.PollInterval
	if pollInterval <= 0 {
		pollInterval = controller.WorkspaceReadyPollInterval
	}
	runnerHTTP := opts.RunnerHTTPClient
	if runnerHTTP == nil {
		// No fixed client Timeout: blocking push requests are bounded by the
		// caller's context (readyTimeout), while dial timeouts stay on the
		// cloned DefaultTransport.
		runnerHTTP = &http.Client{
			Transport: http.DefaultTransport.(*http.Transport).Clone(),
		}
	}
	return &Runtime{
		client:            client,
		runnerVolumeImage: opts.RunnerVolumeImage,
		workspaceSize:     wsSize,
		serverNamespace:   opts.ServerNamespace,
		readyTimeout:      readyTimeout,
		pollInterval:      pollInterval,
		runnerHTTP:        runnerHTTP,
	}, nil
}

func (r *Runtime) isReservedNamespace(ns string) bool {
	if slices.Contains(reservedNamespaces, ns) {
		return true
	}
	return r.serverNamespace != "" && ns == r.serverNamespace
}

func (r *Runtime) ensureNamespace(ctx context.Context, ns string) error {
	_, err := r.client.Get(ctx, namespacePath(ns))
	if err == nil {
		return nil
	}
	if !errors.Is(err, ErrNotFound) {
		return fmt.Errorf("checking namespace %q: %w", ns, err)
	}
	nsObj := &unstructured.Unstructured{
		Object: map[string]any{
			"apiVersion": "v1",
			"kind":       "Namespace",
			"metadata": map[string]any{
				"name": ns,
			},
		},
	}
	if _, err := r.client.Create(ctx, namespacesPath, nsObj); err != nil && !errors.Is(err, ErrAlreadyExists) {
		return fmt.Errorf("creating namespace %q: %w", ns, err)
	}
	return nil
}

// Create provisions a new Sandbox in operatingMode Suspended for task. It
// rejects reserved namespaces, Gateway bindings, spec.debug, and ateTemplate
// profiles with errors wrapping server.ErrUnsupported. An existing Sandbox
// (HTTP 409) is returned as an error and never adopted.
func (r *Runtime) Create(ctx context.Context, task *v1alpha1.Task, ws *v1alpha1.Workspace, gw *v1alpha1.Gateway) error {
	if task == nil {
		return errors.New("task is required")
	}
	if task.Metadata == nil {
		task.Metadata = &v1alpha1.ObjectMeta{}
	}
	if task.Status == nil {
		task.Status = &v1alpha1.TaskStatus{}
	}
	ns := atespaceOrDefault(task.Metadata.Atespace)
	task.Metadata.Atespace = ns
	name := task.Metadata.Name
	if name == "" {
		return errors.New("task metadata.name is required")
	}

	if r.isReservedNamespace(ns) {
		return fmt.Errorf("%w: atespace %q is a reserved namespace", server.ErrUnsupported, ns)
	}
	if gw != nil || task.GetSpec().GetGateway().GetName() != "" {
		return fmt.Errorf("%w: gateway bindings are not supported by agent-sandbox", server.ErrUnsupported)
	}
	if task.GetSpec().GetDebug() {
		return fmt.Errorf("%w: spec.debug is not supported by agent-sandbox", server.ErrUnsupported)
	}

	effective := controller.EffectiveProfile(ws.GetSpec().GetProfile(), task.GetSpec().GetProfile())
	if effective.GetAteTemplate().GetName() != "" {
		return fmt.Errorf("%w: profile.ateTemplate is not supported by agent-sandbox", server.ErrUnsupported)
	}
	if errs := apivalidation.ValidateResources(ctx, effective.GetResources()); len(errs) > 0 {
		return fmt.Errorf("validating resources: %w", errs.ToAggregate())
	}

	sbx, err := BuildSandbox(task, effective, r.runnerVolumeImage, r.workspaceSize)
	if err != nil {
		return err
	}

	if err := r.ensureNamespace(ctx, ns); err != nil {
		return err
	}
	created, err := r.client.Create(ctx, sandboxesPath(ns), sbx)
	if err != nil {
		return fmt.Errorf("creating sandbox %s/%s: %w", ns, name, err)
	}

	// Record the created Sandbox UID on the in-memory task so a rollback
	// DeleteTask (e.g. after saveNewTask fails) removes only the object this
	// request created. storedStatus strips actor_uid before saving.
	task.Status.ActorUid = string(created.GetUID())
	task.Status.AteTemplate = nil
	if len(task.GetSpec().GetCommands()) > 0 && len(task.Status.ResolvedArgv) == 0 {
		task.Status.ResolvedArgv = slices.Clone(task.GetSpec().GetCommands())
	}
	slog.Info("created sandbox for task", "namespace", ns, "sandbox", name)
	return nil
}

// Suspend patches the task's managed Sandbox to operatingMode Suspended and
// returns without waiting for the backing Pod to terminate.
func (r *Runtime) Suspend(ctx context.Context, task *v1alpha1.Task) error {
	ns := atespaceOrDefault(task.GetMetadata().GetAtespace())
	name := task.GetMetadata().GetName()
	if _, _, err := r.patchOperatingMode(ctx, ns, name, OperatingModeSuspended); err != nil {
		if errors.Is(err, controller.ErrActorNotFound) {
			return controller.ErrActorNotFound
		}
		return fmt.Errorf("suspending sandbox %s/%s: %w", ns, name, err)
	}
	slog.Info("requested sandbox suspend", "namespace", ns, "sandbox", name)
	return nil
}

// Resume patches the task's managed Sandbox to operatingMode Running, waits for
// Ready=True with a Pod IP, and pushes the task payload to the runner over
// plain HTTP on port 80. The entire wait is bounded by WorkspaceReadyTimeout.
func (r *Runtime) Resume(ctx context.Context, task *v1alpha1.Task, ws *v1alpha1.Workspace) error {
	ns := atespaceOrDefault(task.GetMetadata().GetAtespace())
	name := task.GetMetadata().GetName()
	patched, uid, err := r.patchOperatingMode(ctx, ns, name, OperatingModeRunning)
	if err != nil {
		if errors.Is(err, controller.ErrActorNotFound) {
			return controller.ErrActorNotFound
		}
		return fmt.Errorf("resuming sandbox %s/%s: %w", ns, name, err)
	}
	targetGen := patched.GetGeneration()

	waitCtx, cancel := context.WithTimeout(ctx, r.readyTimeout)
	defer cancel()

	podIP, err := r.waitForReady(waitCtx, ns, name, patched, uid, targetGen)
	if err != nil {
		return err
	}

	workspaceReady := conditionTrue(task, v1alpha1.ConditionWorkspaceReady)
	var notReadyMsg string
	body, err := controller.TaskPushBody(task, ws)
	if err == nil {
		baseURL := "http://" + net.JoinHostPort(podIP, "80")
		err = controller.PushToRunner(waitCtx, r.runnerHTTP, baseURL, ns, name, v1alpha1.RunnerTaskPath, body, r.pollInterval)
	}
	switch {
	case err == nil:
		workspaceReady = true
	case errors.Is(err, controller.ErrRunnerSetupFailed) && workspaceReady:
		reason := strings.TrimPrefix(err.Error(), controller.ErrRunnerSetupFailed.Error()+": ")
		return errors.New(reason)
	case errors.Is(err, controller.ErrRunnerSetupFailed):
		notReadyMsg = err.Error()
	case errors.Is(waitCtx.Err(), context.Canceled):
		return fmt.Errorf("pushing task to runner at %s canceled: %w", podIP, err)
	case waitCtx.Err() != nil:
		if errors.Is(err, waitCtx.Err()) {
			return fmt.Errorf("runner at %s did not finish task setup within %s: %w", podIP, r.readyTimeout, err)
		}
		return fmt.Errorf("runner at %s did not finish task setup within %s: %w (%v)", podIP, r.readyTimeout, waitCtx.Err(), err)
	default:
		return fmt.Errorf("pushing task to runner: %w", err)
	}

	switch {
	case conditionTrue(task, v1alpha1.ConditionWorkspaceReady):
	case workspaceReady:
		setCondition(task, v1alpha1.ConditionWorkspaceReady, "True", v1alpha1.ReasonSetupComplete, fmt.Sprintf("Workspace setup completed at %s", podIP), time.Now())
	case errors.Is(err, controller.ErrRunnerSetupFailed):
		setCondition(task, v1alpha1.ConditionWorkspaceReady, "False", v1alpha1.WorkspaceReasonSetupFailed, notReadyMsg, time.Now())
	default:
		setCondition(task, v1alpha1.ConditionWorkspaceReady, "False", v1alpha1.ReasonInitializing, notReadyMsg, time.Now())
	}

	slog.Info("resumed sandbox for task", "namespace", ns, "sandbox", name, "podIP", podIP, "workspaceReady", workspaceReady)
	return nil
}

func (r *Runtime) waitForReady(ctx context.Context, ns, name string, initial *unstructured.Unstructured, expectedUID types.UID, targetGen int64) (string, error) {
	if ip, ready, err := checkSandboxReady(initial, ns, name, expectedUID, targetGen); err != nil || ready {
		return ip, err
	}

	ticker := time.NewTicker(r.pollInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return "", r.waitContextError(ctx, ns, name)
		case <-ticker.C:
			sbx, err := r.client.Get(ctx, sandboxPath(ns, name))
			if err != nil {
				if errors.Is(err, ErrNotFound) {
					return "", controller.ErrActorNotFound
				}
				if ctx.Err() != nil {
					return "", r.waitContextError(ctx, ns, name)
				}
				if status.Code(err) == codes.Unavailable {
					continue
				}
				return "", fmt.Errorf("reading sandbox %s/%s: %w", ns, name, err)
			}
			if ip, ready, err := checkSandboxReady(sbx, ns, name, expectedUID, targetGen); err != nil || ready {
				return ip, err
			}
		}
	}
}

func (r *Runtime) waitContextError(ctx context.Context, ns, name string) error {
	if errors.Is(ctx.Err(), context.Canceled) {
		return fmt.Errorf("waiting for sandbox %s/%s readiness canceled: %w", ns, name, ctx.Err())
	}
	return fmt.Errorf("sandbox %s/%s did not become ready within %s: %w", ns, name, r.readyTimeout, ctx.Err())
}

func checkSandboxReady(sbx *unstructured.Unstructured, ns, name string, expectedUID types.UID, targetGen int64) (string, bool, error) {
	if sbx == nil {
		return "", false, nil
	}
	if !isManagedByAX(sbx) {
		return "", false, fmt.Errorf("sandbox %s/%s is no longer managed by %s", ns, name, ManagedByLabelValue)
	}
	if expectedUID != "" && sbx.GetUID() != expectedUID {
		return "", false, fmt.Errorf("sandbox %s/%s was replaced while resuming (uid %s -> %s)", ns, name, expectedUID, sbx.GetUID())
	}
	if !sbx.GetDeletionTimestamp().IsZero() {
		return "", false, fmt.Errorf("sandbox %s/%s is being deleted", ns, name)
	}
	gen := max(targetGen, sbx.GetGeneration())
	ready := findCondition(sbx, conditionReady)
	if !ready.found || ready.isStaleFor(gen) {
		return "", false, nil
	}
	if ready.status == "True" {
		if ip := firstPodIP(sbx); ip != "" {
			return ip, true, nil
		}
		return "", false, nil
	}
	if ready.status == "False" && isTerminalReadyReason(ready.reason) {
		return "", false, fmt.Errorf("sandbox %s/%s failed to start (%s): %s", ns, name, ready.reason, ready.message)
	}
	return "", false, nil
}

// DeleteTask deletes the task's Sandbox if it exists and carries
// app.kubernetes.io/managed-by=ax-server, guarding the DELETE with UID and
// resourceVersion preconditions, then waits until the original object is gone
// (HTTP 404 or replaced by a different UID). Non-404 errors during the wait
// are returned instead of polling indefinitely. A missing or unmanaged Sandbox
// is not an error, and namespaces are never deleted.
//
// When called during Server.CreateTask's rollback before Create recorded a
// Sandbox UID (no actor_uid, no stored metadata.uid, and no delete_time),
// DeleteTask returns nil without deleting any pre-existing Sandbox.
func (r *Runtime) DeleteTask(ctx context.Context, task *v1alpha1.Task) error {
	if task == nil {
		return nil
	}
	ns := atespaceOrDefault(task.GetMetadata().GetAtespace())
	name := task.GetMetadata().GetName()
	if name == "" || r.isReservedNamespace(ns) {
		return nil
	}
	expectedUID := task.GetStatus().GetActorUid()
	if expectedUID == "" && task.GetMetadata().GetUid() == "" && task.GetMetadata().GetDeleteTime() == nil {
		return nil
	}

	var targetUID string
	for attempt := range maxConflictRetries {
		sbx, err := r.client.Get(ctx, sandboxPath(ns, name))
		if errors.Is(err, ErrNotFound) {
			return nil
		}
		if err != nil {
			return fmt.Errorf("reading sandbox %s/%s: %w", ns, name, err)
		}
		if !isManagedByAX(sbx) {
			slog.Warn("skipping delete of sandbox not managed by ax-server", "namespace", ns, "sandbox", name)
			return nil
		}
		uid := string(sbx.GetUID())
		if expectedUID != "" && uid != expectedUID {
			slog.Warn("skipping delete of sandbox with mismatched UID", "namespace", ns, "sandbox", name, "wantUID", expectedUID, "gotUID", uid)
			return nil
		}
		if attempt == 0 {
			targetUID = uid
		} else if targetUID != "" && uid != targetUID {
			slog.Info("sandbox already replaced before delete retry", "namespace", ns, "sandbox", name, "oldUID", targetUID, "newUID", uid)
			return nil
		}

		rv := sbx.GetResourceVersion()
		var opts *DeleteOptions
		if uid != "" || rv != "" {
			opts = &DeleteOptions{
				Preconditions: &Preconditions{
					UID:             uid,
					ResourceVersion: rv,
				},
			}
		}
		slog.Info("deleting sandbox for task", "namespace", ns, "sandbox", name, "uid", uid)
		err = r.client.Delete(ctx, sandboxPath(ns, name), opts)
		if err == nil {
			break
		}
		if errors.Is(err, ErrNotFound) {
			return nil
		}
		if errors.Is(err, ErrAlreadyExists) && attempt+1 < maxConflictRetries {
			continue
		}
		return fmt.Errorf("deleting sandbox %s/%s: %w", ns, name, err)
	}

	checkDeleted := func() (bool, error) {
		cur, err := r.client.Get(ctx, sandboxPath(ns, name))
		if errors.Is(err, ErrNotFound) {
			return true, nil
		}
		if err != nil {
			return false, fmt.Errorf("waiting for sandbox %s/%s deletion: %w", ns, name, err)
		}
		if targetUID != "" && string(cur.GetUID()) != targetUID {
			return true, nil
		}
		return false, nil
	}

	if done, err := checkDeleted(); err != nil || done {
		return err
	}

	ticker := time.NewTicker(r.pollInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return fmt.Errorf("waiting for sandbox %s/%s deletion: %w", ns, name, ctx.Err())
		case <-ticker.C:
			if done, err := checkDeleted(); err != nil || done {
				return err
			}
		}
	}
}

// GetStatus returns the live status of the managed Sandbox for atespace/name.
// Missing or unmanaged Sandboxes return a not-found RuntimeStatus with a nil
// error.
func (r *Runtime) GetStatus(ctx context.Context, atespace, name string) (server.RuntimeStatus, error) {
	ns := atespaceOrDefault(atespace)
	sbx, err := r.client.Get(ctx, sandboxPath(ns, name))
	if errors.Is(err, ErrNotFound) {
		return StatusFromSandbox(nil), nil
	}
	if err != nil {
		return server.RuntimeStatus{}, err
	}
	if !isManagedByAX(sbx) {
		return StatusFromSandbox(nil), nil
	}
	return StatusFromSandbox(sbx), nil
}

// ListStatuses returns the live status of every managed Sandbox in atespace,
// keyed by Sandbox name.
func (r *Runtime) ListStatuses(ctx context.Context, atespace string) (map[string]server.RuntimeStatus, error) {
	ns := atespaceOrDefault(atespace)
	items, err := r.client.List(ctx, sandboxesPath(ns), ManagedBySelector)
	if err != nil {
		return nil, err
	}
	out := make(map[string]server.RuntimeStatus, len(items))
	for i := range items {
		out[items[i].GetName()] = StatusFromSandbox(&items[i])
	}
	return out, nil
}

func (r *Runtime) requireManagedSandbox(ctx context.Context, ns, name string) (*unstructured.Unstructured, error) {
	sbx, err := r.client.Get(ctx, sandboxPath(ns, name))
	if errors.Is(err, ErrNotFound) {
		return nil, controller.ErrActorNotFound
	}
	if err != nil {
		return nil, fmt.Errorf("reading sandbox %s/%s: %w", ns, name, err)
	}
	if !isManagedByAX(sbx) {
		return nil, fmt.Errorf("sandbox %s/%s is not managed by %s", ns, name, ManagedByLabelValue)
	}
	return sbx, nil
}

func (r *Runtime) patchOperatingMode(ctx context.Context, ns, name, mode string) (*unstructured.Unstructured, types.UID, error) {
	var initialUID types.UID
	for attempt := range maxConflictRetries {
		sbx, err := r.requireManagedSandbox(ctx, ns, name)
		if err != nil {
			return nil, "", err
		}
		uid := sbx.GetUID()
		if attempt == 0 {
			initialUID = uid
		} else if initialUID != "" && uid != initialUID {
			return nil, "", fmt.Errorf("sandbox %s/%s was replaced (uid %s -> %s)", ns, name, initialUID, uid)
		}
		patch, err := operatingModePatch(mode, sbx.GetResourceVersion())
		if err != nil {
			return nil, "", err
		}
		patched, err := r.client.Patch(ctx, sandboxPath(ns, name), patch)
		if err == nil {
			if !isManagedByAX(patched) {
				return nil, "", fmt.Errorf("sandbox %s/%s is no longer managed by %s", ns, name, ManagedByLabelValue)
			}
			if uid != "" && patched.GetUID() != uid {
				return nil, "", fmt.Errorf("sandbox %s/%s was replaced (uid %s -> %s)", ns, name, uid, patched.GetUID())
			}
			return patched, uid, nil
		}
		if errors.Is(err, ErrNotFound) {
			return nil, "", controller.ErrActorNotFound
		}
		if errors.Is(err, ErrAlreadyExists) && attempt+1 < maxConflictRetries {
			continue
		}
		return nil, "", err
	}
	return nil, "", fmt.Errorf("sandbox %s/%s conflicted after %d attempts", ns, name, maxConflictRetries)
}

func operatingModePatch(mode, resourceVersion string) ([]byte, error) {
	patch := map[string]any{
		"spec": map[string]any{
			"operatingMode": mode,
		},
	}
	if resourceVersion != "" {
		patch["metadata"] = map[string]any{
			"resourceVersion": resourceVersion,
		}
	}
	return json.Marshal(patch)
}

func conditionTrue(task *v1alpha1.Task, condType string) bool {
	for _, c := range task.GetStatus().GetConditions() {
		if c.GetType() == condType {
			return c.GetStatus() == "True"
		}
	}
	return false
}

func setCondition(task *v1alpha1.Task, condType, condStatus, reason, message string, t time.Time) {
	if task.Status == nil {
		task.Status = &v1alpha1.TaskStatus{}
	}
	ts := timestamppb.New(t)
	for i, c := range task.Status.Conditions {
		if c.Type == condType {
			task.Status.Conditions[i].Status = condStatus
			task.Status.Conditions[i].Reason = reason
			task.Status.Conditions[i].Message = message
			task.Status.Conditions[i].UpdateTime = ts
			return
		}
	}
	task.Status.Conditions = append(task.Status.Conditions, &v1alpha1.Condition{
		Type:       condType,
		Status:     condStatus,
		Reason:     reason,
		Message:    message,
		UpdateTime: ts,
	})
}
