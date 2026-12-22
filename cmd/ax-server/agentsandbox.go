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
	"context"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/google/ax/internal/agentsandbox"
	"github.com/google/ax/internal/server"
	"github.com/google/ax/internal/store/postgres"
	"github.com/google/ax/internal/telemetry"
)

const (
	runtimeSubstrate    = "substrate"
	runtimeAgentSandbox = "agent-sandbox"
)

type agentSandboxConfig struct {
	listenAddr        string
	metricsAddr       string
	runnerVolumeImage string
	workspaceSize     string
	kubeAPIServerURL  string
	kubeTokenFile     string
	kubeCAFile        string
}

func validateRuntime(name string) error {
	switch name {
	case runtimeSubstrate, runtimeAgentSandbox:
		return nil
	default:
		return fmt.Errorf("unknown runtime %q: must be %q or %q", name, runtimeSubstrate, runtimeAgentSandbox)
	}
}

func detectServerNamespace() string {
	if data, err := os.ReadFile(agentsandbox.InClusterNamespaceFile); err == nil {
		if ns := strings.TrimSpace(string(data)); ns != "" {
			return ns
		}
	}
	return strings.TrimSpace(os.Getenv("POD_NAMESPACE"))
}

func runAgentSandboxServer(backend *postgres.Store, tel *telemetry.Providers, cfg agentSandboxConfig) error {
	kubeClient, err := agentsandbox.NewClient(agentsandbox.ClientOptions{
		BaseURL:   cfg.kubeAPIServerURL,
		TokenFile: cfg.kubeTokenFile,
		CAFile:    cfg.kubeCAFile,
	})
	if err != nil {
		return fmt.Errorf("creating kubernetes client: %w", err)
	}
	rt, err := agentsandbox.NewRuntime(kubeClient, agentsandbox.RuntimeOptions{
		RunnerVolumeImage: cfg.runnerVolumeImage,
		WorkspaceSize:     cfg.workspaceSize,
		ServerNamespace:   detectServerNamespace(),
	})
	if err != nil {
		return fmt.Errorf("creating agent-sandbox runtime: %w", err)
	}

	// AgentService is intentionally not registered in agent-sandbox mode so its
	// RPCs return Unimplemented.
	srv := server.NewServerWithRuntime(backend, rt, server.Options{
		Locker: backend,
	})

	httpServer := &http.Server{
		Addr:    cfg.listenAddr,
		Handler: srv.Handler(),
	}
	httpServer.Protocols = new(http.Protocols)
	httpServer.Protocols.SetHTTP1(true)
	httpServer.Protocols.SetUnencryptedHTTP2(true)

	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()

	go func() {
		if err := httpServer.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			slog.Error("HTTP server failed", "error", err)
			os.Exit(1)
		}
	}()

	var metricsServer *http.Server
	if cfg.metricsAddr != "" {
		mux := http.NewServeMux()
		mux.Handle("GET /metrics", tel.MetricsHandler())
		metricsServer = &http.Server{Addr: cfg.metricsAddr, Handler: mux, ReadHeaderTimeout: 10 * time.Second}
		go func() {
			if err := metricsServer.ListenAndServe(); err != nil && err != http.ErrServerClosed {
				slog.Error("metrics server failed", "error", err)
				os.Exit(1)
			}
		}()
	}

	<-ctx.Done()
	slog.Info("shutting down ax-server")

	shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer shutdownCancel()
	_ = httpServer.Shutdown(shutdownCtx)
	if metricsServer != nil {
		_ = metricsServer.Shutdown(shutdownCtx)
	}
	return nil
}
