// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

// Package nexus lets a script call a Temporal Nexus operation served by a
// process outside Remediation Orchestrator.
//
// Tenant configuration controls which services a script may call. Tenant
// maintenance starts and repairs one shared discovery workflow on the main worker.
// It retains registrations and successful descriptions across worker replacement.
// A flush clears descriptions and restarts each service's four-hour retry budget.
//
// Business workflows read the shared cache through an activity on every call.
// An undiscovered service fails only its call; a later call can observe recovery.
// Replay uses recorded observations without consulting live discovery.
//
// # Design boundary
//
// The deployment catalog owns available services and their retirement generations.
// Tenant TOML is the sole source of tenant authorization. Keep tenant allowlists
// out of catalog revisions and lifecycle tables: publishing tenant configuration
// changes access for later calls, including calls in existing runs, without
// publishing deployment inventory. Lookup activities use ordinary module
// configuration and record each result for replay. Tenant config edits do not
// retire deployment services.
// Dependency admission checks current deployment availability and records the
// exact caller run. It must never become a second tenant authorization registry.
// TestNexusTenantConfigUpdatesDoNotPublishOrRetireDeploymentServices in the
// integration suite protects this boundary using a live Nexus stub.
package nexus

import (
	"context"
	"encoding/json/jsontext"
	"errors"
	"fmt"
	"slices"
	"time"

	"go.temporal.io/api/operatorservice/v1"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/workflow"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/dsx-ai-factory/remediation-orchestrator/internal/nexusidentity"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/nexusdiscovery"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/nexuslifecycle"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/temporalutil"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenantcontext"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/worker"
)

// Module calls the services enabled in a tenant configuration.
type Module struct {
	dependencies  *moduleDependencies
	acquire       temporalutil.ExecuteActivityFunc[nexuslifecycle.AcquireArgs, nexuslifecycle.AcquireResult]
	lookup        temporalutil.ExecuteActivityFunc[nexusdiscovery.LookupRequest, lookupResult]
	policy        *nexuslifecycle.TenantConfig
	checkEndpoint temporalutil.ExecuteActivityFunc[checkEndpointArgs, checkEndpointResult]
}

// Construction registers bindings and activities without starting background work.
// The module's scheduled maintenance starts and repairs shared discovery.
func newModule(w worker.Worker, cfg nexuslifecycle.TenantConfig) *Module {
	cfg.Services = slices.Clone(cfg.Services)
	policy := &cfg
	return &Module{
		policy:        policy,
		checkEndpoint: temporalutil.RegisterActivity(w, "nexus", "check_endpoint", checkEndpoint, checkEndpointTimeout),
	}
}

// Doc describes the script-facing call contract and concurrency limits.
func (m *Module) Doc() string {
	return "Call Temporal Nexus operations served by a process outside " +
		"Remediation Orchestrator. " +
		"Tenant configuration enables services; the runtime discovers their operations in the background. Each call records its observed interface; a discovery flush invalidates metadata for subsequent lookups. " +
		"A run can have at most 30 calls in flight, the Temporal server's default limit; " +
		"a call beyond that fails, so a script fanning out wider must bound its own concurrency. " +
		"Canceled calls keep their slot until the operation closes. " +
		"Cancellation allows up to one second for the operation to close before returning."
}

// ToStarDict exposes nexus.call with automatic caller identity and JSON results.
func (m *Module) ToStarDict() scriptrt.StarDict {
	return scriptrt.StarDict{
		"call": scriptrt.MakeStarFn(
			"Execute a Nexus operation and block for its result. The calling workflow's tenant "+
				"identity is attached automatically and cannot be set by the script. Unlike an activity, "+
				"Temporal retries transient delivery failures within the operation timeouts. The handling service owns retries of its work, and "+
				"a failure that reaches here is final for this call.",
			[]scriptrt.Param{
				{Name: "endpoint", Doc: "Nexus endpoint name, which the Temporal cluster maps to a namespace and task queue."},
				{Name: "service", Doc: "Nexus service name, which selects a handler within the process serving the endpoint. Maximum 1000 bytes."},
				{Name: "operation", Doc: "Operation name in the service interface observed by this call. Maximum 1000 bytes."},
				{Name: "args", Doc: "Arguments dict for the operation. Must be JSON-encodable.", Optional: true, Default: map[string]any{}},
				{
					Name:     "timeout_seconds",
					Doc:      "End-to-end budget for the operation, including time spent waiting to start. 0 uses the server maximum.",
					Optional: true,
					Default:  0,
				},
				{
					Name:     "start_timeout_seconds",
					Doc:      "How long the service has to start the operation, or finish it if it is synchronous, before the call fails. 0 waits as long as timeout_seconds allows.",
					Optional: true,
					Default:  0,
				},
				{Name: "summary", Doc: "Single-line description shown against the operation in the Temporal UI.", Optional: true, Default: ""},
			},
			[]scriptrt.Return{
				{Name: "result", Doc: "The operation's result as a JSON string. Decode it with json.decode; decoding in Starlark keeps an integer an int rather than a float."},
			},
			func(
				ctx workflow.Context,
				endpoint string,
				service string,
				operation string,
				args map[string]any,
				timeoutSeconds int,
				startTimeoutSeconds int,
				summary string,
			) (string, error) {
				return m.call(ctx, callArgs{
					Endpoint:            endpoint,
					Service:             service,
					Operation:           operation,
					Args:                args,
					TimeoutSeconds:      timeoutSeconds,
					StartTimeoutSeconds: startTimeoutSeconds,
					Summary:             summary,
				})
			},
		),
	}
}

type callArgs struct {
	Endpoint            string
	Service             string
	Operation           string
	Args                map[string]any
	TimeoutSeconds      int
	StartTimeoutSeconds int
	Summary             string
}

// maxConcurrentCalls is the Temporal server's default limit on Nexus operations
// in flight per workflow run (component.nexusoperations.limit.operation.concurrency).
// The server enforces it by rejecting the workflow task rather than the call,
// and the task then retries forever with the script stuck in nexus.call, so a
// call over the limit fails here instead. Running more at once is a script
// that needs to bound its own fan-out, not something to queue behind its back.
const maxConcurrentCalls = 30

// Temporal's default service and operation name limits are measured in bytes.
// Oversized names fail the workflow task rather than the operation, so reject
// them before scheduling to let the script handle the error.
const maxNexusNameBytes = 1000

// runState is shared by all Nexus calls and coroutines in one script run via
// thread-local storage. Replay rebuilds it from the run's recorded results.
type runState struct {
	services  map[nexuslifecycle.Service]bool
	pending   []workflow.Future
	endpoints map[string]struct{} // seen to exist earlier in this run
}

const runStateKey = "nexus"

func stateOf(ctx workflow.Context) *runState {
	tls, ok := scriptrt.GetThreadLocalStorageFromContext(ctx)
	if !ok {
		// Outside a script run there is no run-wide storage to share.
		return &runState{endpoints: map[string]struct{}{}}
	}
	if st, ok := tls.GetAny(runStateKey).(*runState); ok {
		return st
	}
	st := &runState{endpoints: map[string]struct{}{}}
	tls.SetAny(runStateKey, st)
	return st
}

func (m *Module) call(ctx workflow.Context, in callArgs) (result string, retErr error) {
	if in.Endpoint == "" {
		return "", fmt.Errorf("endpoint is required")
	}
	if in.Service == "" {
		return "", fmt.Errorf("service is required")
	}
	if in.Operation == "" {
		return "", fmt.Errorf("operation is required")
	}
	if len(in.Service) > maxNexusNameBytes {
		return "", fmt.Errorf("service is %d bytes; maximum is %d bytes", len(in.Service), maxNexusNameBytes)
	}
	if len(in.Operation) > maxNexusNameBytes {
		return "", fmt.Errorf("operation is %d bytes; maximum is %d bytes", len(in.Operation), maxNexusNameBytes)
	}

	if in.TimeoutSeconds < 0 {
		return "", fmt.Errorf("timeout_seconds is %d; it must be positive, or 0 for the server maximum", in.TimeoutSeconds)
	}
	if in.StartTimeoutSeconds < 0 {
		return "", fmt.Errorf("start_timeout_seconds is %d; it must be positive, or 0 for no separate limit", in.StartTimeoutSeconds)
	}

	const maxTimeoutSeconds = int64((1<<63 - 1) / time.Second)
	if int64(in.TimeoutSeconds) > maxTimeoutSeconds {
		return "", fmt.Errorf("timeout_seconds exceeds maximum of %d seconds", maxTimeoutSeconds)
	}
	if int64(in.StartTimeoutSeconds) > maxTimeoutSeconds {
		return "", fmt.Errorf("start_timeout_seconds exceeds maximum of %d seconds", maxTimeoutSeconds)
	}

	// Fail closed rather than calling a module service anonymously: a handler
	// that cannot tell which tenant is asking has no safe way to scope its work.
	caller := nexusidentity.FromWorkflow(ctx)
	if caller.TenantUUID == "" {
		return "", fmt.Errorf("no tenant identity in workflow context; refusing to call %s/%s anonymously", in.Service, in.Operation)
	}

	// Count every tenant-attributed attempt, including failures before dispatch.
	// Names become metric labels only after configuration/interface validation.
	metricArgs := callArgs{Endpoint: "unknown_endpoint", Service: "unknown_service"}
	metricOperation := nexusdiscovery.UnknownOperation
	started := workflow.Now(ctx)
	defer func() {
		recordCall(ctx, metricArgs, metricOperation, retErr, workflow.Now(ctx).Sub(started))
	}()

	st := stateOf(ctx)
	svc := nexuslifecycle.Service{Endpoint: in.Endpoint, Name: in.Service}
	observation, err := m.lookupService(ctx, svc)
	if err != nil {
		return "", err
	}
	if !observation.Allowed {
		return "", fmt.Errorf("Nexus service %q is not enabled for this tenant", svc.String())
	}
	metricArgs = in
	if !st.services[svc] {
		if _, err = m.acquire(ctx, nexuslifecycle.AcquireArgs{Tenant: tenantcontext.ExecutionTenantIdentityFromWorkflowContext(ctx).TenantUUID, Service: svc}).Get(ctx); err != nil {
			return "", fmt.Errorf("acquire Nexus dependency %q: %w", svc.String(), err)
		}
		if st.services == nil {
			st.services = map[nexuslifecycle.Service]bool{}
		}
		st.services[svc] = true
	}
	description, err := m.description(svc, observation.LookupResult)
	if err != nil {
		return "", fmt.Errorf("load Nexus module %s/%s: %w", in.Endpoint, in.Service, err)
	}
	metricArgs = in
	metricOperation = description.OperationLabel(in.Operation)
	if err = m.ensureEndpoint(ctx, st, in.Endpoint); err != nil {
		return "", err
	}
	if !slices.Contains(description.Methods, in.Operation) {
		err = fmt.Errorf("operation %q is not exposed by loaded Nexus module %s/%s", in.Operation, in.Endpoint, in.Service)
		return "", err
	}
	if err = checkCapacity(st); err != nil {
		return "", err
	}

	options := workflow.NexusOperationOptions{
		// Keep the future pending until the server closes the operation, even
		// after cancellation. Await below lets the caller stop waiting promptly.
		CancellationType: workflow.NexusOperationCancellationTypeWaitCompleted,
		Summary:          in.Summary,
	}
	if in.TimeoutSeconds > 0 {
		options.ScheduleToCloseTimeout = time.Duration(in.TimeoutSeconds) * time.Second
	}
	if in.StartTimeoutSeconds > 0 {
		// Bound the start timeout by the caller's end-to-end budget when set.
		options.ScheduleToStartTimeout = time.Duration(in.StartTimeoutSeconds) * time.Second
		if options.ScheduleToCloseTimeout > 0 {
			options.ScheduleToStartTimeout = min(options.ScheduleToStartTimeout, options.ScheduleToCloseTimeout)
		}
	}

	client := workflow.NewNexusClient(in.Endpoint, in.Service)
	future := client.ExecuteOperation(ctx, in.Operation, in.Args, options)
	st.pending = append(st.pending, future)

	// The payload is handed back as JSON text for json.decode, which keeps an
	// integer an int. Decoding into `any` here would turn every number into a
	// float, so a count of 4 would reach the script as 4.0.
	var raw jsontext.Value
	err = workflow.Await(ctx, future.IsReady)
	if err == nil {
		err = future.Get(ctx, &raw)
	} else {
		// Give the operation up to one second to close after cancellation using
		// a context that remains live. An unavailable service must not keep
		// the caller waiting indefinitely.
		cleanupCtx, cancel := workflow.NewDisconnectedContext(ctx)
		defer cancel()
		_, _ = workflow.AwaitWithTimeout(cleanupCtx, time.Second, future.IsReady)
	}
	if err != nil {
		// Preserve the underlying failure without the SDK wrapper's duplicate
		// endpoint and operation details; the error below adds that context.
		cause := err
		if opErr, ok := errors.AsType[*temporal.NexusOperationError](err); ok && opErr.Cause != nil {
			cause = opErr.Cause
		}
		return "", fmt.Errorf("nexus %s/%s on endpoint %q: %w", in.Service, in.Operation, in.Endpoint, cause)
	}
	// An operation that returns nothing hands back no payload at all, which
	// json.decode would refuse; null decodes to None.
	if len(raw) == 0 {
		return "null", nil
	}
	return string(raw), nil
}

// lookupService records the configured access decision and discovery observation
// for each call. Activity dispatch supplies configuration just as for other modules.
func (m *Module) lookupService(ctx workflow.Context, svc nexuslifecycle.Service) (lookupResult, error) {
	out, err := m.lookup(ctx, nexusdiscovery.LookupRequest{Endpoint: svc.Endpoint, Service: svc.Name}).Get(ctx)
	if err != nil {
		return lookupResult{}, fmt.Errorf("load Nexus service %q: %w", svc.String(), err)
	}
	return *out, nil
}

// ensureEndpoint rejects an initially missing endpoint before it can fail a
// workflow task, caching successful lookups for the run. A cached lookup cannot
// prevent later deletion; retirement reconciliation handles that race.
func (m *Module) ensureEndpoint(ctx workflow.Context, st *runState, endpoint string) error {
	if _, ok := st.endpoints[endpoint]; ok {
		return nil
	}
	result, err := m.checkEndpoint(ctx, checkEndpointArgs{Endpoint: endpoint}).Get(ctx)
	if err != nil {
		return fmt.Errorf("check nexus endpoint %q: %w", endpoint, err)
	}
	if result.Missing {
		return fmt.Errorf("nexus endpoint %q does not exist on this Temporal cluster", endpoint)
	}
	st.endpoints[endpoint] = struct{}{}
	return nil
}

var checkEndpointTimeout = temporalutil.Timeout{
	StartToClose:    10 * time.Second,
	ScheduleToClose: time.Minute,
}

type checkEndpointArgs struct {
	Endpoint string
}

type checkEndpointResult struct {
	// Missing is set only when the cluster says the endpoint does not exist.
	Missing bool
}

// Endpoint validation must succeed before scheduling: a missing endpoint can
// otherwise leave the workflow task retrying indefinitely.
func checkEndpoint(ctx context.Context, in checkEndpointArgs) (*checkEndpointResult, error) {
	return lookupEndpoint(ctx, activity.GetClient(ctx).OperatorService(), in)
}

func lookupEndpoint(ctx context.Context, operator operatorservice.OperatorServiceClient, in checkEndpointArgs) (*checkEndpointResult, error) {
	resp, err := operator.ListNexusEndpoints(ctx, &operatorservice.ListNexusEndpointsRequest{
		Name:     in.Endpoint,
		PageSize: 1,
	})
	switch status.Code(err) {
	case codes.OK:
		return &checkEndpointResult{Missing: len(resp.GetEndpoints()) == 0}, nil
	case codes.PermissionDenied, codes.Unimplemented:
		return nil, temporal.NewNonRetryableApplicationError("cannot validate Nexus endpoint", "NexusEndpointCheckFailed", err)
	default:
		return nil, err
	}
}

const (
	metricCallTotal    = "maestro_nexus_call_total"
	metricCallDuration = "maestro_nexus_call_duration_seconds"
)

// recordCall records a call's count and duration under its tenant. The SDK's
// own Nexus metrics know the endpoint and operation but not the tenant; tenant
// attribution distinguishes one tenant's misconfiguration from a shared outage.
func recordCall(ctx workflow.Context, in callArgs, operation string, err error, elapsed time.Duration) {
	outcome := "ok"
	switch {
	case err == nil:
	case temporal.IsCanceledError(err):
		outcome = "canceled"
	case temporal.IsTimeoutError(err):
		outcome = "timeout"
	default:
		outcome = "error"
	}
	metrics := workflow.GetMetricsHandler(ctx).WithTags(map[string]string{
		"nexus_endpoint":  in.Endpoint,
		"nexus_service":   in.Service,
		"nexus_operation": operation,
		"tenant":          tenantcontext.ResolveMetricTenant(tenantcontext.ExecutionTenantIdentityFromWorkflowContext(ctx)),
		"outcome":         outcome,
	})
	metrics.Counter(metricCallTotal).Inc(1)
	metrics.Timer(metricCallDuration).Record(elapsed)
}
