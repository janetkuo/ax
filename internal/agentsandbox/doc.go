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

// Package agentsandbox implements the AX task runtime on [agent-sandbox].
//
// # Supported operations
//
// The runtime manages the core Task lifecycle (create, get, list, suspend,
// resume, and delete) using core agents.x-k8s.io/v1beta1 Sandbox objects. Each
// atespace maps 1:1 to a Kubernetes namespace of the same name, created when
// missing and never deleted. Each Sandbox is named after its Task, starts with
// operatingMode Suspended, mounts the runner image volume read-only at /opt/ax,
// and requests a ReadWriteOnce workspace claim mounted at /workspace.
//
// Every Sandbox created by this runtime carries the label
// app.kubernetes.io/managed-by=ax-server. Existing objects with the same name
// are never adopted on create, and objects lacking that label are never
// modified, reported, or deleted.
//
// # Rejected requests
//
// Create rejects Tasks that target a reserved namespace (kube-system,
// kube-public, kube-node-lease, agent-sandbox-system, or the namespace
// ax-server runs in), bind a Gateway, set spec.debug, or resolve to a profile
// referencing ateTemplate. These errors wrap server.ErrUnsupported and map to
// gRPC FailedPrecondition.
//
// # Differences from the Substrate runtime
//
//   - Suspend and resume are disk-only: the /workspace claim persists across
//     suspend and resume, while process memory does not.
//   - Gateway bindings are unsupported, and no NetworkPolicy is created; Tasks
//     receive whatever egress the cluster allows rather than default-deny.
//   - Interactive guest access (ax ssh) is unsupported and spec.debug is
//     rejected at create.
//   - Workspace pre-warming is disabled; workspace setup runs inside the
//     Task's own sandbox on resume via the runner push, and
//     Workspace.spec.setup.gateway has no effect.
//   - AgentService is not registered when running in this mode, so its RPCs
//     return Unimplemented.
//   - Task payloads are pushed directly to the Pod IP via
//     POST /runner/v1alpha1/task on port 80 over plain HTTP (no mTLS). That
//     endpoint is unauthenticated and reachable from any Pod that cluster
//     networking allows, and the first push wins: because the runner enables
//     guest services when the pushed Task sets spec.debug, a Pod that pushes
//     first controls the sandbox, including guest services. This window reopens
//     on every resume because each resume creates a new Pod. Restrict ingress
//     to Sandbox Pods (for example with a NetworkPolicy) before running
//     untrusted workloads in the cluster.
//   - status.actor and status.actor_uid report the Sandbox name and UID;
//     status.ate_template stays unset; REVERTING is never reported.
//
// # Required RBAC
//
// The ax-server ServiceAccount requires cluster-scoped permission to get and
// create namespaces (core API group) and to get, list, create, patch, and
// delete sandboxes in the agents.x-k8s.io API group.
//
// [agent-sandbox]: https://github.com/kubernetes-sigs/agent-sandbox
package agentsandbox
