// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package lakehouse

// module.go — the lakehouse module: near-real-time PostgreSQL → Databricks-Delta
// CDC. This is a thin wrapper that owns the module contract (Doc / ToStarDict /
// RegisterAuthorizedRoutes) and delegates all CDC logic to the self-contained
// cdc subpackage. Leaves room for a future lakehouse/ui/ (Delta table browser).

import (
	"fmt"
	"log/slog"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/lakehouse/cdc"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/auth/authz"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/worker"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/workflowexec"
)

// ModuleConfig is the [modules.lakehouse] TOML config (CDC + Databricks fields).
type ModuleConfig = cdc.ModuleConfig

// Module is the lakehouse module.
type Module struct {
	svc *cdc.Service
}

// NewModule creates the lakehouse module.
func NewModule(mc *ModuleConfig, w worker.Worker, pool *pgxpool.Pool, logger *slog.Logger, tenantWorkflowExecutor *workflowexec.TenantExecutor) (*Module, error) {
	mc.InitDefaults()
	if err := mc.Validate(); err != nil {
		return nil, fmt.Errorf("invalid config in lakehouse module: %w", err)
	}
	if tenantWorkflowExecutor == nil {
		return nil, fmt.Errorf("tenant workflow executor is required")
	}
	svc := cdc.NewService(mc, w, pool, logger, tenantWorkflowExecutor)
	logger.Info("lakehouse module initialized successfully")
	return &Module{svc: svc}, nil
}

// Doc describes the module.
func (mod *Module) Doc() string {
	return "The lakehouse module replicates Maestro's PostgreSQL tables into Databricks Delta in near real time (CDC) and exposes deduplicated current-state views."
}

// ToStarDict exposes module functions to Starlark scripts (none today).
func (mod *Module) ToStarDict() scriptrt.StarDict {
	return scriptrt.StarDict{}
}

// RegisterAuthorizedRoutes wires the CDC HTTP control surface under
// /lakehouse/cdc/* with scope authorization. This is the contract BOTH module
// loaders discover routes through (moduleloader's scopedRouteProvider); a
// module exposing only a bare RegisterRoutes is silently skipped and its
// routes 404.
func (mod *Module) RegisterAuthorizedRoutes(mux *authz.AuthorizedMux) {
	mod.svc.RegisterAuthorizedRoutes(mux)
}
