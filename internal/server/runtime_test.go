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

package server

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/google/ax/internal/store/memory"
	"github.com/google/ax/pkg/apis/v1alpha1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"
)

type fakeRuntime struct {
	statuses   map[string]RuntimeStatus
	createErr  error
	suspendErr error
	resumeErr  error
	deleteErr  error
	getErr     error
	listErr    error
	listCalls  int
	markWS     bool
}

func newFakeRuntime() *fakeRuntime {
	return &fakeRuntime{statuses: make(map[string]RuntimeStatus)}
}

func fakeKey(atespace, name string) string {
	return atespace + "/" + name
}

func (f *fakeRuntime) Create(_ context.Context, task *v1alpha1.Task, _ *v1alpha1.Workspace, _ *v1alpha1.Gateway) error {
	if f.createErr != nil {
		return f.createErr
	}
	ns, name := task.GetMetadata().GetAtespace(), task.GetMetadata().GetName()
	f.statuses[fakeKey(ns, name)] = RuntimeStatus{
		Name:        name,
		UID:         "uid-" + name,
		State:       v1alpha1.TaskState_TASK_STATE_SUSPENDED,
		ReadyReason: v1alpha1.ReasonSuspended,
		Message:     "Sandbox is suspended",
		Found:       true,
	}
	return nil
}

func (f *fakeRuntime) Suspend(_ context.Context, task *v1alpha1.Task) error {
	if f.suspendErr != nil {
		return f.suspendErr
	}
	ns, name := task.GetMetadata().GetAtespace(), task.GetMetadata().GetName()
	f.statuses[fakeKey(ns, name)] = RuntimeStatus{
		Name:        name,
		UID:         "uid-" + name,
		State:       v1alpha1.TaskState_TASK_STATE_SUSPENDING,
		ReadyReason: v1alpha1.ReasonSuspending,
		Message:     "Sandbox is suspending",
		Found:       true,
	}
	return nil
}

func (f *fakeRuntime) Resume(_ context.Context, task *v1alpha1.Task, _ *v1alpha1.Workspace) error {
	if f.resumeErr != nil {
		return f.resumeErr
	}
	if f.markWS {
		if task.Status == nil {
			task.Status = &v1alpha1.TaskStatus{}
		}
		task.Status.Conditions = append(task.Status.Conditions, &v1alpha1.Condition{
			Type:   v1alpha1.ConditionWorkspaceReady,
			Status: "True",
			Reason: v1alpha1.ReasonSetupComplete,
		})
	}
	ns, name := task.GetMetadata().GetAtespace(), task.GetMetadata().GetName()
	f.statuses[fakeKey(ns, name)] = RuntimeStatus{
		Name:        name,
		UID:         "uid-" + name,
		State:       v1alpha1.TaskState_TASK_STATE_RUNNING,
		ReadyReason: v1alpha1.ReasonTaskRunning,
		Message:     "Sandbox is running",
		Found:       true,
	}
	return nil
}

func (f *fakeRuntime) DeleteTask(_ context.Context, task *v1alpha1.Task) error {
	if f.deleteErr != nil {
		return f.deleteErr
	}
	delete(f.statuses, fakeKey(task.GetMetadata().GetAtespace(), task.GetMetadata().GetName()))
	return nil
}

func (f *fakeRuntime) GetStatus(_ context.Context, atespace, name string) (RuntimeStatus, error) {
	if f.getErr != nil {
		return RuntimeStatus{}, f.getErr
	}
	return f.statuses[fakeKey(atespace, name)], nil
}

func (f *fakeRuntime) ListStatuses(_ context.Context, atespace string) (map[string]RuntimeStatus, error) {
	f.listCalls++
	if f.listErr != nil {
		return nil, f.listErr
	}
	out := make(map[string]RuntimeStatus)
	prefix := atespace + "/"
	for k, v := range f.statuses {
		if name, ok := strings.CutPrefix(k, prefix); ok {
			out[name] = v
		}
	}
	return out, nil
}

func TestServerWithRuntimeLifecycle(t *testing.T) {
	ctx := context.Background()
	st := memory.NewStore()
	rt := newFakeRuntime()
	srv := NewServerWithRuntime(st, rt)

	img := "ghcr.io/example/agent@sha256:" + strings.Repeat("a", 64)
	created, err := srv.CreateTask(ctx, &v1alpha1.CreateTaskRequest{
		Task: &v1alpha1.Task{
			Metadata: &v1alpha1.ObjectMeta{Atespace: "team-a", Name: "t1"},
			Spec:     &v1alpha1.TaskSpec{Profile: &v1alpha1.Profile{Image: img}},
		},
	})
	if err != nil {
		t.Fatalf("CreateTask: %v", err)
	}
	if created.GetStatus().GetState() != v1alpha1.TaskState_TASK_STATE_SUSPENDED {
		t.Fatalf("CreateTask state = %v, want SUSPENDED", created.GetStatus().GetState())
	}
	if created.GetStatus().GetActor() != "t1" || created.GetStatus().GetActorUid() != "uid-t1" {
		t.Fatalf("CreateTask actor = %q/%q, want t1/uid-t1", created.GetStatus().GetActor(), created.GetStatus().GetActorUid())
	}
	if c := readyCondition(created); c.GetStatus() != "False" || c.GetReason() != v1alpha1.ReasonSuspended {
		t.Fatalf("CreateTask Ready = %v, want False/Suspended", c)
	}

	got, err := srv.GetTask(ctx, &v1alpha1.GetTaskRequest{Atespace: "team-a", Name: "t1"})
	if err != nil {
		t.Fatalf("GetTask: %v", err)
	}
	if got.GetStatus().GetState() != v1alpha1.TaskState_TASK_STATE_SUSPENDED {
		t.Fatalf("GetTask state = %v, want SUSPENDED", got.GetStatus().GetState())
	}

	// Resume without WorkspaceReady -> Ready is False/WorkspaceInitializing.
	resumed, err := srv.ResumeTask(ctx, &v1alpha1.ResumeTaskRequest{Atespace: "team-a", Name: "t1"})
	if err != nil {
		t.Fatalf("ResumeTask (no WorkspaceReady): %v", err)
	}
	if resumed.GetStatus().GetState() != v1alpha1.TaskState_TASK_STATE_RUNNING {
		t.Fatalf("ResumeTask state = %v, want RUNNING", resumed.GetStatus().GetState())
	}
	if c := readyCondition(resumed); c.GetStatus() != "False" || c.GetReason() != v1alpha1.ReasonWorkspaceInitializing {
		t.Fatalf("ResumeTask Ready = %v, want False/WorkspaceInitializing", c)
	}

	// Resume with WorkspaceReady=True -> Ready is True/TaskRunning.
	rt.markWS = true
	resumed, err = srv.ResumeTask(ctx, &v1alpha1.ResumeTaskRequest{Atespace: "team-a", Name: "t1"})
	if err != nil {
		t.Fatalf("ResumeTask: %v", err)
	}
	if c := readyCondition(resumed); c.GetStatus() != "True" || c.GetReason() != v1alpha1.ReasonTaskRunning {
		t.Fatalf("ResumeTask Ready = %v, want True/TaskRunning", c)
	}

	// List overlays runtime status in one ListStatuses call per atespace.
	rt.listCalls = 0
	listed, err := srv.ListTasks(ctx, &v1alpha1.ListTasksRequest{Atespace: "team-a"})
	if err != nil {
		t.Fatalf("ListTasks: %v", err)
	}
	if len(listed.Tasks) != 1 || listed.Tasks[0].GetStatus().GetState() != v1alpha1.TaskState_TASK_STATE_RUNNING {
		t.Fatalf("ListTasks = %v, want 1 RUNNING task", listed.Tasks)
	}
	if rt.listCalls != 1 {
		t.Fatalf("ListStatuses calls = %d, want 1", rt.listCalls)
	}

	// Suspend reports SUSPENDING from the runtime.
	suspended, err := srv.SuspendTask(ctx, &v1alpha1.SuspendTaskRequest{Atespace: "team-a", Name: "t1"})
	if err != nil {
		t.Fatalf("SuspendTask: %v", err)
	}
	if suspended.GetStatus().GetState() != v1alpha1.TaskState_TASK_STATE_SUSPENDING {
		t.Fatalf("SuspendTask state = %v, want SUSPENDING", suspended.GetStatus().GetState())
	}

	// Workspace CRUD works with nil WorkspaceManager (no pre-warming, no Substrate calls).
	ws, err := srv.CreateWorkspace(ctx, &v1alpha1.CreateWorkspaceRequest{
		Workspace: &v1alpha1.Workspace{
			Metadata: &v1alpha1.ObjectMeta{Atespace: "team-a", Name: "ws1"},
		},
	})
	if err != nil {
		t.Fatalf("CreateWorkspace: %v", err)
	}
	if ws.GetStatus().GetPhase() != "" {
		t.Fatalf("CreateWorkspace phase = %q, want empty", ws.GetStatus().GetPhase())
	}
	if _, err := srv.DeleteWorkspace(ctx, &v1alpha1.DeleteWorkspaceRequest{Atespace: "team-a", Name: "ws1"}); err != nil {
		t.Fatalf("DeleteWorkspace: %v", err)
	}
}

func TestServerWithRuntimeUnsupportedMapsToFailedPrecondition(t *testing.T) {
	ctx := context.Background()
	rt := newFakeRuntime()
	rt.createErr = fmt.Errorf("%w: gateway binding", ErrUnsupported)
	srv := NewServerWithRuntime(memory.NewStore(), rt)

	img := "ghcr.io/example/agent@sha256:" + strings.Repeat("b", 64)
	_, err := srv.CreateTask(ctx, &v1alpha1.CreateTaskRequest{
		Task: &v1alpha1.Task{
			Metadata: &v1alpha1.ObjectMeta{Name: "t-unsupported"},
			Spec:     &v1alpha1.TaskSpec{Profile: &v1alpha1.Profile{Image: img}},
		},
	})
	if status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("CreateTask err = %v (code %v), want FailedPrecondition", err, status.Code(err))
	}
}

func TestSetRuntimeStatusEdgeCases(t *testing.T) {
	t.Run("not found", func(t *testing.T) {
		task := storedTask("gone", v1alpha1.TaskState_TASK_STATE_RUNNING)
		setRuntimeStatus(task, RuntimeStatus{}, nil)
		if task.GetStatus().GetState() != v1alpha1.TaskState_TASK_STATE_UNSPECIFIED {
			t.Fatalf("state = %v, want UNSPECIFIED", task.GetStatus().GetState())
		}
		if c := readyCondition(task); c.GetStatus() != "False" || c.GetReason() != v1alpha1.ReasonActorNotFound {
			t.Fatalf("Ready = %v, want False/ActorNotFound", c)
		}
	})

	t.Run("terminating overrides running and error", func(t *testing.T) {
		task := storedTask("del", v1alpha1.TaskState_TASK_STATE_UNSPECIFIED)
		task.Metadata.DeleteTime = timestamppb.Now()
		setRuntimeStatus(task, RuntimeStatus{}, errors.New("boom"))
		if c := readyCondition(task); c.GetStatus() != "False" || c.GetReason() != v1alpha1.ReasonTerminating {
			t.Fatalf("Ready = %v, want False/Terminating", c)
		}

		setRuntimeStatus(task, RuntimeStatus{
			Name:        "del",
			UID:         "u1",
			State:       v1alpha1.TaskState_TASK_STATE_RUNNING,
			ReadyReason: v1alpha1.ReasonTaskRunning,
			Found:       true,
		}, nil)
		if c := readyCondition(task); c.GetStatus() != "False" || c.GetReason() != v1alpha1.ReasonTerminating {
			t.Fatalf("Ready = %v, want False/Terminating", c)
		}
	})
}
