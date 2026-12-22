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

package controller

import (
	"context"
	"net/http"
	"time"

	"github.com/google/ax/pkg/apis/v1alpha1"
)

const (
	// DefaultWorkspaceReadyTimeout is the default deadline for Resume to wait
	// for a sandbox and its runner to finish workspace setup and start the task.
	DefaultWorkspaceReadyTimeout = defaultWorkspaceReadyTimeout
	// WorkspaceReadyPollInterval is the polling cadence used while waiting for
	// sandbox readiness or retrying transient runner push failures.
	WorkspaceReadyPollInterval = workspaceReadyPollInterval
)

// ErrRunnerSetupFailed reports that the runner returned HTTP 500 because
// workspace setup or task startup failed.
var ErrRunnerSetupFailed = errSetupFailed

// TaskPushBody encodes task (and ws when non-nil) as the multi-document YAML
// payload accepted by v1alpha1.RunnerTaskPath.
func TaskPushBody(task *v1alpha1.Task, ws *v1alpha1.Workspace) ([]byte, error) {
	return taskPushBody(task, ws)
}

// PushToRunner posts body to path under baseURL for atespace/actor, retrying
// transient failures every interval until the runner replies or ctx is done.
// A runner-reported setup or start failure wraps ErrRunnerSetupFailed.
func PushToRunner(ctx context.Context, client *http.Client, baseURL, atespace, actor, path string, body []byte, interval time.Duration) error {
	return pushToRunner(ctx, client, baseURL, atespace, actor, path, body, interval)
}
