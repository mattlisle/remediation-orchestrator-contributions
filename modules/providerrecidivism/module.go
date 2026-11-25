// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package providerrecidivism

import (
	"log/slog"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/worker"
)

// ModuleConfig is an optional config for enabling the provider recidivism UI.
// It intentionally has no fields and always validates. Its form lets the
// wizard turn the page on.
//
//moduleforms:title Provider Recidivism
//moduleforms:summary Shows nodes repeatedly assigned to the provider, grouped by hostname
type ModuleConfig struct{}

func (mc ModuleConfig) Validate() error { return nil }

// Module provides the Provider Recidivism UI without touching the existing recidivism module.
type Module struct {
	logger *slog.Logger
	worker worker.Worker
	pool   *pgxpool.Pool
}

func NewModule(w worker.Worker, logger *slog.Logger, pool *pgxpool.Pool) *Module {
	return &Module{logger: logger, worker: w, pool: pool}
}

// Doc implements scriptrt.Module.
func (m *Module) Doc() string {
	return "Provider Recidivism UI module"
}

// ToStarDict implements scriptrt.Module. No starlark API exposed for now.
func (m *Module) ToStarDict() scriptrt.StarDict {
	return scriptrt.StarDict{}
}
