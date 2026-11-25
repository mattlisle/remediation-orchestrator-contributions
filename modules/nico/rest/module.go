// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package nicorest

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"maps"

	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/nico/common"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/nico/rest/bindings"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/temporalutil"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/worker"
	"github.com/dsx-ai-factory/remediation-orchestrator/third_party/starlark-go/starlark"
)

type (
	activityRequest struct {
		DataHall string          `json:"data_hall"`
		Request  json.RawMessage `json:"request"`
	}

	activityResponse struct {
		Data       json.RawMessage     `json:"data"`
		StatusCode int                 `json:"status_code"`
		Pagination *PaginationMetadata `json:"pagination,omitempty"`
	}

	binding struct {
		operation bindings.Operation
		execute   temporalutil.ExecuteActivityFunc[activityRequest, activityResponse]
	}
)

// Module exposes the generated REST catalog through configured NICo connections.
type Module struct {
	catalog       *bindings.Catalog
	resolveClient func(string) (RESTClient, error)
	routeDataHall common.DataHallRouter
	bindings      []binding
}

// NewModule registers one activity per REST operation. Construction does not
// contact NICo or the OAuth token endpoint.
func NewModule(w worker.Worker, resolveClient func(string) (RESTClient, error), routeDataHall common.DataHallRouter) (*Module, error) {
	if w == nil {
		return nil, fmt.Errorf("nico.rest: nil worker")
	}
	if resolveClient == nil {
		return nil, fmt.Errorf("nico.rest: nil client resolver")
	}
	if routeDataHall == nil {
		return nil, fmt.Errorf("nico.rest: nil data-hall router")
	}

	catalog, err := bindings.NewCatalog()
	if err != nil {
		return nil, err
	}

	m := &Module{
		catalog:       catalog,
		resolveClient: resolveClient,
		routeDataHall: routeDataHall,
	}
	for _, op := range catalog.Operations {
		handler := func(ctx context.Context, args activityRequest) (*activityResponse, error) {
			client, err := m.resolveClient(args.DataHall)
			if err != nil {
				return nil, err
			}

			return invoke(ctx, client, op, args)
		}
		m.bindings = append(m.bindings, binding{
			operation: op,
			execute: temporalutil.RegisterActivity(
				w, "nico", "rest/"+op.Name, handler, temporalutil.DefaultFastTimeout,
				temporalutil.WithActivityRetryPolicy(&temporal.RetryPolicy{MaximumAttempts: 1}),
			),
		})
	}

	return m, nil
}

// Doc implements scriptrt.Module.
func (m *Module) Doc() string {
	return fmt.Sprintf("Generated NICo REST API %s bindings for %d operations. Uses the selected data-hall connection and its organization and credentials. Parameters and model fields retain OpenAPI names. List calls return one page of typed data with pagination metadata. Schema SHA-256: %s.", m.catalog.Version, len(m.bindings), m.catalog.SourceSHA256)
}

// StarTypes implements scriptrt.Module.
func (m *Module) StarTypes() []scriptrt.StarType {
	return m.catalog.StarTypes()
}

// Attrs exposes the nico.rest namespace.
func (m *Module) Attrs() scriptrt.StarDict { return m.ToStarDict() }

// ToStarDict implements scriptrt.Module.
func (m *Module) ToStarDict() scriptrt.StarDict {
	dict := m.catalog.Constructors()
	maps.Copy(dict, common.StarlarkRetryPolicyBindings())

	for _, binding := range m.bindings {
		op := binding.operation
		params := []scriptrt.Param{
			{
				Name: "request",
				Doc:  "Generated " + op.RequestType + "; construct an empty object when no fields are needed.",
			},
			common.StarlarkDataHallParam(),
			common.StarlarkRetryPolicyParam(),
		}
		returns := []scriptrt.Return{{
			Name: "response",
			Doc:  "Typed response with data and HTTP status; paginated operations also expose pagination metadata.",
		}}

		dict[op.Name] = scriptrt.MakeStarFn(op.Description, params, returns, m.methodFunction(binding))
	}

	return dict
}

func (m *Module) methodFunction(b binding) any {
	return common.NewActivityFunctionForStarlark(
		"nico.rest."+b.operation.Name,
		m.catalog.Wrap(b.operation.RequestType, nil),
		m.catalog.Wrap(b.operation.ResponseType, nil),
		func(ctx workflow.Context, request bindings.Record, dataHall string, retry starlark.Value) (bindings.Record, error) {
			return m.execute(ctx, b, request, dataHall, retry)
		},
	)
}

func (m *Module) execute(ctx workflow.Context, b binding, request bindings.Record, dataHall string, retry starlark.Value) (bindings.Record, error) {
	if err := m.catalog.ValidateRequest(b.operation, request); err != nil {
		return nil, err
	}

	executionOptions, err := common.ActivityOptionsFromStarlark(retry)
	if err != nil {
		return nil, err
	}

	fields := request.RESTFields()

	ctx, err = common.ProvideRequestSecrets(ctx, fields)
	if err != nil {
		return nil, err
	}

	encoded, err := json.Marshal(fields)
	if err != nil {
		return nil, fmt.Errorf("nico.rest: encode request: %w", err)
	}

	// Record the connection before scheduling so queued writes cannot change destinations.
	dataHall, err = m.routeDataHall(ctx, dataHall)
	if err != nil {
		return nil, err
	}

	response, err := b.execute(ctx, activityRequest{DataHall: dataHall, Request: encoded}, executionOptions...).Get(ctx)
	if err != nil {
		return nil, err
	}

	return m.wrapResponse(b.operation, response)
}

func (m *Module) wrapResponse(op bindings.Operation, response *activityResponse) (bindings.Record, error) {
	// Temporal's default JSON converter decodes interface fields as float64.
	// Re-decode the raw body to preserve integer precision across the boundary.
	var data any
	decoder := json.NewDecoder(bytes.NewReader(response.Data))
	decoder.UseNumber()
	if err := decoder.Decode(&data); err != nil {
		return nil, fmt.Errorf("nico.rest: decode activity data: %w", err)
	}

	values := map[string]any{"data": data, "status_code": response.StatusCode}
	if op.Paginated {
		values["pagination"] = response.Pagination.AsRecordFields()
	}

	return m.catalog.Wrap(op.ResponseType, values), nil
}
