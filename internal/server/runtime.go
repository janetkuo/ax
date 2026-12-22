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
	"log/slog"
	"strings"

	"github.com/google/ax/internal/lock"
	"github.com/google/ax/internal/store"
	"github.com/google/ax/internal/telemetry"
	"github.com/google/ax/pkg/apis/v1alpha1"
	"google.golang.org/grpc"
)

// ErrUnsupported is wrapped by a TaskRuntime when a Task requests a feature the
// runtime does not support. The server maps it to codes.FailedPrecondition.
var ErrUnsupported = errors.New("unsupported by task runtime")

// TaskRuntime manages the lifecycle of a Task's backing sandbox.
// *controller.TaskManager satisfies this interface for Agent Substrate.
type TaskRuntime interface {
	Create(ctx context.Context, task *v1alpha1.Task, ws *v1alpha1.Workspace, gw *v1alpha1.Gateway) error
	Suspend(ctx context.Context, task *v1alpha1.Task) error
	Resume(ctx context.Context, task *v1alpha1.Task, ws *v1alpha1.Workspace) error
	DeleteTask(ctx context.Context, task *v1alpha1.Task) error
}

// RuntimeStatus is a backend-neutral snapshot of a Task's backing sandbox.
type RuntimeStatus struct {
	Name        string
	UID         string
	State       v1alpha1.TaskState
	ReadyReason string
	Message     string
	Found       bool
}

// TaskStatusReader reads live sandbox status for non-Substrate task runtimes.
type TaskStatusReader interface {
	GetStatus(ctx context.Context, atespace, name string) (RuntimeStatus, error)
	ListStatuses(ctx context.Context, atespace string) (map[string]RuntimeStatus, error)
}

// NewServerWithRuntime creates an AX API server backed by a non-Substrate
// TaskRuntime. runtime must also implement TaskStatusReader.
//
// Workspace pre-warming is disabled in this mode: s.workspaces stays nil, so
// CreateWorkspace stores Workspaces without pre-warming and DeleteWorkspace
// performs no Substrate call.
func NewServerWithRuntime(s store.Store, runtime TaskRuntime, opts ...Options) *Server {
	if runtime == nil {
		panic("server: NewServerWithRuntime requires a non-nil TaskRuntime")
	}
	statusReader, ok := runtime.(TaskStatusReader)
	if !ok {
		panic("server: NewServerWithRuntime requires a TaskRuntime that implements TaskStatusReader")
	}
	var opt Options
	if len(opts) > 0 {
		opt = opts[0]
	}
	locker := opt.Locker
	if locker == nil {
		locker = lock.NewMemoryLocker()
	}

	srv := &Server{
		store:        s,
		locker:       locker,
		taskManager:  runtime,
		statusReader: statusReader,
	}
	srv.grpcServer = grpc.NewServer(grpc.StatsHandler(telemetry.ServerStatsHandler(func() map[string]grpc.ServiceInfo {
		return srv.grpcServer.GetServiceInfo()
	})))
	v1alpha1.RegisterAXServer(srv.grpcServer, srv)
	return srv
}

func (s *Server) applyRuntimeStatuses(ctx context.Context, tasks []*v1alpha1.Task) {
	byAtespace := make(map[string][]*v1alpha1.Task)
	for _, t := range tasks {
		ns := t.GetMetadata().GetAtespace()
		byAtespace[ns] = append(byAtespace[ns], t)
	}
	for ns, group := range byAtespace {
		statuses, err := s.statusReader.ListStatuses(ctx, ns)
		for _, t := range group {
			setRuntimeStatus(t, statuses[t.GetMetadata().GetName()], err)
		}
	}
}

// setRuntimeStatus overlays a non-Substrate runtime's live observation onto
// task.Status using the same termination and WorkspaceReady gating rules as
// setActorStatus.
func setRuntimeStatus(task *v1alpha1.Task, rs RuntimeStatus, err error) {
	if task.Status == nil {
		task.Status = &v1alpha1.TaskStatus{}
	}
	st := task.Status
	st.Actor = ""
	st.ActorUid = ""
	terminating := task.GetMetadata().GetDeleteTime() != nil

	switch {
	case err != nil:
		slog.Warn("could not read task sandbox status", "atespace", task.GetMetadata().GetAtespace(), "task", task.GetMetadata().GetName(), "error", err)
		if terminating {
			setReady(task, "False", v1alpha1.ReasonTerminating, "Task is being deleted")
			return
		}
		st.State = v1alpha1.TaskState_TASK_STATE_UNSPECIFIED
	case !rs.Found:
		if terminating {
			setReady(task, "False", v1alpha1.ReasonTerminating, "Task is being deleted")
			return
		}
		st.State = v1alpha1.TaskState_TASK_STATE_UNSPECIFIED
		reason := rs.ReadyReason
		if reason == "" {
			reason = v1alpha1.ReasonActorNotFound
		}
		msg := rs.Message
		if msg == "" {
			msg = "The task's sandbox no longer exists"
		}
		setReady(task, "False", reason, msg)
	default:
		st.Actor = rs.Name
		st.ActorUid = rs.UID
		st.State = rs.State
		if terminating {
			setReady(task, "False", v1alpha1.ReasonTerminating, "Task is being deleted")
			return
		}
		switch rs.ReadyReason {
		case v1alpha1.ReasonTaskRunning:
			if conditionTrue(task, v1alpha1.ConditionWorkspaceReady) {
				setReady(task, "True", v1alpha1.ReasonTaskRunning, "Task is running and its workspace is ready")
			} else {
				setReady(task, "False", v1alpha1.ReasonWorkspaceInitializing, "Waiting for workspace setup to complete")
			}
		case v1alpha1.ReasonUnknown, "":
			msg := rs.Message
			if msg == "" {
				msg = "Sandbox is in state " + rs.State.String()
			}
			setReady(task, "Unknown", v1alpha1.ReasonUnknown, msg)
		default:
			msg := rs.Message
			if msg == "" {
				msg = "Sandbox is " + strings.ToLower(strings.TrimPrefix(rs.State.String(), "TASK_STATE_"))
			}
			setReady(task, "False", rs.ReadyReason, msg)
		}
	}
}
