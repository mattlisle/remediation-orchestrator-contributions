// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package nicogrpc

import (
	"context"
	"encoding/json"
	"fmt"
	"maps"
	"time"

	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/workflow"
	"google.golang.org/protobuf/encoding/protojson"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/nico/common"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/nico/grpc/bindings"
	gen "github.com/dsx-ai-factory/remediation-orchestrator/modules/nico/grpc/gen"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/temporalutil"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/worker"
	"github.com/dsx-ai-factory/remediation-orchestrator/third_party/starlark-go/starlark"
)

const (
	activityModuleName    = "nico"
	activityNamePrefix    = "grpc/"
	defaultRequestTimeout = 30 * time.Second
)

type methodBinding struct {
	spec    gen.MethodSpec
	execute temporalutil.ExecuteActivityFunc[activityRequest, activityResponse]
}

// Module exposes generated Core gRPC methods to workflows.
type Module struct {
	methodSpecs             []gen.MethodSpec
	catalog                 *bindings.Catalog
	serviceName             string
	sourceRevision          string
	skippedStreamingMethods []string
	bindings                []methodBinding
	resolveClient           func(string) (RPCClient, error)
	routeDataHall           common.DataHallRouter
	requestTimeout          time.Duration
}

// NewModule registers every one-request, one-response RPC from the schema used
// to generate the method catalog.
func NewModule(w worker.Worker, resolveClient func(string) (RPCClient, error), routeDataHall common.DataHallRouter, opts ...ModuleOption) (*Module, error) {
	if w == nil {
		return nil, fmt.Errorf("nico.grpc: nil worker")
	}
	if resolveClient == nil {
		return nil, fmt.Errorf("nico.grpc: nil client resolver")
	}
	if routeDataHall == nil {
		return nil, fmt.Errorf("nico.grpc: nil data-hall router")
	}

	m := &Module{
		methodSpecs:             gen.MethodSpecs(),
		serviceName:             gen.ServiceName,
		sourceRevision:          gen.SourceRevision,
		skippedStreamingMethods: gen.SkippedStreamingMethods(),
		resolveClient:           resolveClient,
		routeDataHall:           routeDataHall,
		requestTimeout:          defaultRequestTimeout,
	}

	for _, option := range opts {
		option(m)
	}

	if m.requestTimeout <= 0 || m.requestTimeout >= temporalutil.DefaultFastTimeout.StartToClose {
		return nil, fmt.Errorf("nico.grpc: request timeout must be positive and less than %s", temporalutil.DefaultFastTimeout.StartToClose)
	}

	m.catalog = bindings.NewCatalog(m.methodSpecs)
	m.bindings = make([]methodBinding, 0, len(m.methodSpecs))
	for _, spec := range m.methodSpecs {
		handler := func(ctx context.Context, args activityRequest) (*activityResponse, error) {
			client, err := m.resolveClient(args.DataHall)
			if err != nil {
				return nil, err
			}

			return invoke(ctx, client, spec, m.requestTimeout, args)
		}
		m.bindings = append(m.bindings, methodBinding{
			spec: spec,
			execute: temporalutil.RegisterActivity(
				w,
				activityModuleName,
				activityNamePrefix+spec.Name,
				handler,
				temporalutil.DefaultFastTimeout,
				temporalutil.WithActivityRetryPolicy(&temporal.RetryPolicy{MaximumAttempts: 1}),
			),
		})
	}

	return m, nil
}

// Doc implements scriptrt.Module.
func (m *Module) Doc() string {
	return fmt.Sprintf(
		"Generated binding for all %d one-request, one-response RPCs in %s at revision %s. Each RPC requires its generated request type and returns its generated response type. Message fields use protobuf names. All fields are optional. None leaves a field unset; supply at most one alternative in each oneof. Request strings may contain `{secret:NAME}` placeholders, which are resolved only inside the activity. The target server may return Unimplemented for unsupported RPCs; %d streaming RPCs are not exposed as activities. API documentation: https://docs.nvidia.com/infra-controller/documentation/overview/what-is-nico",
		len(m.bindings), m.serviceName, m.sourceRevision, len(m.skippedStreamingMethods),
	)
}

// StarTypes implements scriptrt.Module.
func (m *Module) StarTypes() []scriptrt.StarType {
	return m.catalog.StarTypes()
}

// Attrs exposes the generated bindings as the nico.grpc namespace.
func (m *Module) Attrs() scriptrt.StarDict {
	return m.ToStarDict()
}

// ToStarDict implements scriptrt.Module.
func (m *Module) ToStarDict() scriptrt.StarDict {
	dict := m.catalog.Constructors()
	maps.Copy(dict, common.StarlarkRetryPolicyBindings())

	for _, binding := range m.bindings {
		documentation := binding.spec.Documentation
		if documentation == "" {
			documentation = fmt.Sprintf("Invoke %s.", binding.spec.FullMethod)
		}
		dict[binding.spec.Name] = scriptrt.MakeStarFn(
			documentation,
			[]scriptrt.Param{
				{
					Name: "request",
					Doc:  fmt.Sprintf("Generated %s request. Pass an empty message when no fields are needed.", binding.spec.InputType),
				},
				common.StarlarkDataHallParam(),
				common.StarlarkRetryPolicyParam(),
			},
			[]scriptrt.Return{{
				Name: "response",
				Doc:  fmt.Sprintf("Generated %s response with typed protobuf field attributes.", binding.spec.OutputType),
			}},
			m.methodFunction(binding),
		)
	}

	return dict
}

func (m *Module) methodFunction(binding methodBinding) any {
	return common.NewActivityFunctionForStarlark(
		"nico.grpc."+binding.spec.Name,
		m.catalog.Wrap(binding.spec.NewRequest()),
		m.catalog.Wrap(binding.spec.NewResponse()),
		func(ctx workflow.Context, request gen.Message, dataHall string, retry starlark.Value) (gen.Message, error) {
			// Go permits conversion between wrappers with identical layouts, so
			// the protobuf descriptor must still match this RPC's request.
			actual := request.ProtobufMessage().ProtoReflect().Descriptor().FullName()
			if string(actual) != binding.spec.InputType {
				return nil, fmt.Errorf("nico.grpc.%s: request must be %s, got %s", binding.spec.Name, binding.spec.InputType, actual)
			}

			return m.execute(ctx, binding, request, dataHall, retry)
		},
	)
}

// execute crosses the activity boundary using serialized fields rather
// than wrapper objects, preserving activity-side secret resolution.
func (m *Module) execute(ctx workflow.Context, binding methodBinding, request gen.Message, dataHall string, retry starlark.Value) (gen.Message, error) {
	executionOptions, err := common.ActivityOptionsFromStarlark(retry)
	if err != nil {
		return nil, err
	}

	encoded, err := json.Marshal(request)
	if err != nil {
		return nil, fmt.Errorf("encode %s request: %w", binding.spec.InputType, err)
	}

	var requestFields map[string]any
	if decodeErr := json.Unmarshal(encoded, &requestFields); decodeErr != nil {
		return nil, fmt.Errorf("decode %s request fields: %w", binding.spec.InputType, decodeErr)
	}

	ctx, err = common.ProvideRequestSecrets(ctx, requestFields)
	if err != nil {
		return nil, err
	}

	// Existing histories scheduled directly, without a route SideEffect.
	if workflow.GetVersion(ctx, "nico-grpc-record-data-hall", workflow.DefaultVersion, 1) != workflow.DefaultVersion {
		dataHall, err = m.routeDataHall(ctx, dataHall)
		if err != nil {
			return nil, err
		}
	}

	result, err := binding.execute(ctx, activityRequest{DataHall: dataHall, Request: requestFields}, executionOptions...).Get(ctx)
	if err != nil {
		return nil, err
	}

	response := binding.spec.NewResponse()
	if err := protojson.Unmarshal(result.Response, response); err != nil {
		return nil, fmt.Errorf("decode %s response: %w", binding.spec.OutputType, err)
	}

	return m.catalog.Wrap(response), nil
}
