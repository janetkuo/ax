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

package main

import (
	"testing"

	"github.com/google/ax/internal/agentsandbox"
)

func TestValidateRuntime(t *testing.T) {
	for _, tt := range []struct {
		name    string
		wantErr bool
	}{
		{name: "substrate"},
		{name: "agent-sandbox"},
		{name: "", wantErr: true},
		{name: "unknown", wantErr: true},
		{name: "SUBSTRATE", wantErr: true},
	} {
		if err := validateRuntime(tt.name); (err != nil) != tt.wantErr {
			t.Errorf("validateRuntime(%q) = %v, wantErr=%v", tt.name, err, tt.wantErr)
		}
	}
}

func TestValidateWorkspaceSize(t *testing.T) {
	for _, tt := range []struct {
		size    string
		wantErr bool
	}{
		{size: "1Gi"},
		{size: "512Mi"},
		{size: "10G"},
		{size: "", wantErr: true},
		{size: "0", wantErr: true},
		{size: "-1Gi", wantErr: true},
		{size: "not-a-size", wantErr: true},
	} {
		if err := agentsandbox.ValidateWorkspaceSize(tt.size); (err != nil) != tt.wantErr {
			t.Errorf("ValidateWorkspaceSize(%q) = %v, wantErr=%v", tt.size, err, tt.wantErr)
		}
	}
}
