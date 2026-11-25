// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package signalstore

import (
	"context"
	"errors"
	"fmt"
	"time"

	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/metrics"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/auth/authz"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/pgxutil"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/signalstore"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/temporalutil"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/worker"
)

const (
	ActivityNameCreateSignal      = "create_signal"
	ActivityNameQuerySignals      = "query_signals"
	ActivityNameRemoveSignal      = "remove_signal"
	ActivityNameRemoveSignals     = "remove_signals"
	ActivityNameMarkSignal        = "mark_signal"
	ModuleName                    = "signalstore"
	MetricSignalstoreRemoveErrors = "maestro_signalstore_remove_errors_total"
)

type SignalFilterFunc func(ctx workflow.Context, args SignalFilterArgs) (*SignalFilterResult, error)

// Signal exposes the internal Signal type, since we now need to let modules see it.
type Signal = signalstore.Signal

type Module struct {
	disableCleanup     bool
	temporalUIBasePath string
	Client             signalstore.Client

	createSignalFn  temporalutil.ExecuteActivityFunc[createSignalArgs, CreateSignalResult]
	querySignalsFn  temporalutil.ExecuteActivityFunc[querySignalsArgs, querySignalsResult]
	removeSignalFn  temporalutil.ExecuteActivityFunc[RemoveSignalArgs, RemoveSignalResult]
	removeSignalsFn temporalutil.ExecuteActivityFunc[RemoveSignalsArgs, RemoveSignalResult]
	markSignalFn    temporalutil.ExecuteActivityFunc[MarkSignalArgs, MarkSignalResult]
}

func New(cfg *ModuleConfig, w worker.Worker, sc signalstore.Client, mm *metrics.Module, temporalUIBasePath string) *Module {
	return (&Module{
		Client:             sc,
		disableCleanup:     cfg.DisableCleanup,
		temporalUIBasePath: temporalUIBasePath,
	}).
		registerCreateSignalActivity(w).
		registerQuerySignalsActivity(w).
		registerRemoveSignalActivity(w, mm).
		registerRemoveSignalsActivity(w).
		registerMarkSignalActivity(w)
}

func (m *Module) Doc() string {
	return "Provides access to durable storage of workflow signals"
}

// StarTypes implements scriptrt.Module.
func (m *Module) StarTypes() []scriptrt.StarType {
	return []scriptrt.StarType{
		scriptrt.MakeStarType("A tenant-scoped durable workflow waiter.", &WorkflowSignal{}),
	}
}

// ToStarDict implements scriptrt.Module.
func (m *Module) ToStarDict() scriptrt.StarDict {
	return scriptrt.StarDict{
		"register": scriptrt.MakeStarFn(
			"Register a durable waiter for the current workflow run without creating a schedule, polling workflow, request, or timer.",
			[]scriptrt.Param{
				{Name: "kind", Doc: "Waiter kind."},
				{Name: "metadata", Doc: "Private matching metadata.", Optional: true, Default: map[string]any{}},
			},
			[]scriptrt.Return{{Name: "signal_name", Doc: "The durable waiter ID and Temporal signal name."}},
			m.register,
		),
		"wait": scriptrt.MakeStarFn(
			"Wait for a registered signal without a payload, then remove its durable row. An optional positive timeout and cancellation also remove the row.",
			[]scriptrt.Param{
				{Name: "signal_name", Doc: "Signal name returned by register."},
				{Name: "timeout", Doc: "Optional positive duration; an empty value waits indefinitely.", Optional: true, Default: ""},
			},
			[]scriptrt.Return{},
			m.wait,
		),
		"query": scriptrt.MakeStarFn(
			"Query one ordered waiter set. The operation fails explicitly when more than 50 waiters exist for the kind.",
			[]scriptrt.Param{{Name: "kind", Doc: "Waiter kind."}},
			[]scriptrt.Return{{Name: "signals", Doc: "At most 50 durable waiters, oldest first."}},
			m.query,
		),
		"deliver": scriptrt.MakeStarFn(
			"Send a payload-free Temporal signal to one waiter. Returns false when its workflow no longer exists.",
			[]scriptrt.Param{{Name: "signal", Doc: "A waiter returned by query."}},
			[]scriptrt.Return{{Name: "delivered", Doc: "Whether Temporal accepted the signal for a live workflow."}},
			m.deliver,
		),
		"cleanup": scriptrt.MakeStarFn(
			"Remove up to 50 queried waiters in one signalstore activity.",
			[]scriptrt.Param{{Name: "signals", Doc: "Waiters returned by query."}},
			[]scriptrt.Return{},
			m.cleanup,
		),
	}
}

type (
	CreatePollerSignalArgs struct {
		Metadata map[string]any
	}

	CreatePollerSignalFunc temporalutil.ExecuteActivityFunc[CreatePollerSignalArgs, CreateSignalResult]

	createSignalArgs struct {
		CreatePollerSignalArgs
		SignalName string
		WorkflowID string
		RunID      string
		Kind       string
	}
	CreateSignalResult struct {
		SignalName string
	}
)

func (m *Module) registerCreateSignalActivity(w worker.Worker) *Module {
	m.createSignalFn = temporalutil.RegisterActivity[createSignalArgs, CreateSignalResult](w, ModuleName, ActivityNameCreateSignal, func(ctx context.Context, args createSignalArgs) (*CreateSignalResult, error) {
		var signal string
		var err error
		if args.SignalName == "" {
			signal, err = m.Client.Create(ctx, args.Kind, args.WorkflowID, args.RunID, args.Metadata)
		} else {
			client, ok := m.Client.(interface {
				CreateNamed(context.Context, string, string, string, string, map[string]any) (string, error)
			})
			if !ok {
				return nil, fmt.Errorf("signalstore client does not support named registration")
			}
			signal, err = client.CreateNamed(ctx, args.SignalName, args.Kind, args.WorkflowID, args.RunID, args.Metadata)
		}
		if err != nil {
			return nil, err
		}
		return &CreateSignalResult{
			SignalName: signal,
		}, nil
	}, temporalutil.DefaultFastTimeout)
	return m
}

type (
	querySignalsArgs struct {
		SignalNames    []string
		Kinds          []string
		WorkflowIDs    []string
		RunIDs         []string
		AttemptLimit   int  `json:"AttemptLimit,omitempty"`
		PageSize       int  `json:"page_size,omitempty"`
		NoAttemptLimit bool `json:"no_attempt_limit,omitempty"`
	}
	querySignalsResult struct {
		Signals []signalstore.Signal
	}
)

func (m *Module) registerQuerySignalsActivity(w worker.Worker) *Module {
	m.querySignalsFn = temporalutil.RegisterActivity(w, string(ModuleName), ActivityNameQuerySignals, func(ctx context.Context, args querySignalsArgs) (*querySignalsResult, error) {
		var opts []signalstore.GetOption
		for _, name := range args.SignalNames {
			opts = append(opts, signalstore.WithName(name))
		}
		for _, kind := range args.Kinds {
			opts = append(opts, signalstore.WithKind(kind))
		}
		if len(args.WorkflowIDs) > 0 {
			opts = append(opts, signalstore.WithWorkflowIDFilter(pgxutil.MatchAnyExact(args.WorkflowIDs...)))
		}
		for _, runID := range args.RunIDs {
			opts = append(opts, signalstore.WithRunID(runID))
		}
		if !args.NoAttemptLimit {
			if args.AttemptLimit <= 0 {
				// default to 5 signaling attempts
				opts = append(opts, signalstore.WithAttemptLimit(5))
			} else {
				opts = append(opts, signalstore.WithAttemptLimit(args.AttemptLimit))
			}
		}
		if args.PageSize > 0 {
			opts = append(opts, signalstore.Paginated(1, args.PageSize))
		}
		signals, err := m.Client.Get(ctx, opts...)
		if err != nil {
			return nil, err
		}
		return &querySignalsResult{
			Signals: signals,
		}, nil
	}, temporalutil.DefaultFastTimeout)
	return m
}

type (
	RemoveSignalArgs struct {
		SignalName string
	}
	RemovePollerSignalFunc temporalutil.ExecuteActivityFunc[RemoveSignalArgs, RemoveSignalResult]
	RemoveSignalResult     struct{}
)

func (m *Module) registerRemoveSignalActivity(w worker.Worker, mm *metrics.Module) *Module {
	if mm != nil {
		mm.DefineIntCounter(MetricSignalstoreRemoveErrors, "Number of signals that could not be removed")
	}
	m.removeSignalFn = temporalutil.RegisterActivity(w, ModuleName, ActivityNameRemoveSignal, func(ctx context.Context, args RemoveSignalArgs) (*RemoveSignalResult, error) {
		err := m.Client.Remove(ctx, args.SignalName)
		// If we fail to remove the signal, then update a metric
		// tracking the failure and log the failure.
		// we don't expect consumers to handle the error since that
		// could result in unexpected behavior, like unhandlable errors
		// being raised to operators.
		if err != nil {
			if mm != nil {
				mm.IncrementIntCounter(ctx, metrics.IncrementIntCounterArgs{
					CounterName:    MetricSignalstoreRemoveErrors,
					IncrementValue: 1,
					AttributeValues: map[string]string{
						"error": "true",
					},
				})
			}
			if logger := activity.GetLogger(ctx); logger != nil {
				logger.Warn("failed to remove signal", "signal", args.SignalName, "error", err)
			}
			return nil, err
		}
		return &RemoveSignalResult{}, nil
	}, temporalutil.DefaultFastTimeout)
	return m
}

type RemoveSignalsArgs struct {
	SignalNames []string
}

func (m *Module) registerRemoveSignalsActivity(w worker.Worker) *Module {
	m.removeSignalsFn = temporalutil.RegisterActivity(w, ModuleName, ActivityNameRemoveSignals, func(ctx context.Context, args RemoveSignalsArgs) (*RemoveSignalResult, error) {
		client, ok := m.Client.(interface {
			RemoveMany(context.Context, []string) error
		})
		if !ok {
			return nil, fmt.Errorf("signalstore client does not support batch cleanup")
		}
		if err := client.RemoveMany(ctx, args.SignalNames); err != nil {
			return nil, fmt.Errorf("failed to remove signals: %w", err)
		}
		return &RemoveSignalResult{}, nil
	}, temporalutil.DefaultFastTimeout)
	return m
}

type (
	MarkSignalArgs struct {
		SignalName string
	}
	MarkSignalResult struct{}
)

func (m *Module) registerMarkSignalActivity(w worker.Worker) *Module {
	m.markSignalFn = temporalutil.RegisterActivity(w, ModuleName, ActivityNameMarkSignal, func(ctx context.Context, args MarkSignalArgs) (*MarkSignalResult, error) {
		if err := m.Client.Mark(ctx, args.SignalName); err != nil {
			return nil, fmt.Errorf("failed to mark signal attempt: %w", err)
		}
		return &MarkSignalResult{}, nil
	}, temporalutil.DefaultFastTimeout)
	return m
}

type (
	SignalFilterArgs struct {
		Signals []signalstore.Signal
	}
	SignalFilterResult struct {
		Filtered []signalstore.Signal
		Args     []any
	}
)

type PollerOptions struct {
	AttemptLimit int
	// FilterBatchSize bounds each filter call so matches can be delivered before
	// the rest of a large snapshot is evaluated. Nonpositive values disable batching.
	FilterBatchSize int
}

// PollerRegistration holds the result of registering a poller workflow.
// The caller uses ScheduleOptions to build schedule specs in their
// ScheduleSpecs() method.
type PollerRegistration struct {
	CreateSignalFn  CreatePollerSignalFunc
	RemoveSignalFn  RemovePollerSignalFunc
	WorkflowName    string
	ScheduleID      string
	PollingInterval time.Duration
}

// ScheduleOptions returns a client.ScheduleOptions for this poller, ready
// for use in a module's ScheduleSpecs.
func (r *PollerRegistration) ScheduleOptions(taskQueue string) client.ScheduleOptions {
	return client.ScheduleOptions{
		ID: r.ScheduleID,
		Spec: client.ScheduleSpec{
			Intervals: []client.ScheduleIntervalSpec{{Every: r.PollingInterval}},
		},
		Action: &client.ScheduleWorkflowAction{
			ID:        r.ScheduleID,
			Workflow:  r.WorkflowName,
			TaskQueue: taskQueue,
		},
	}
}

// RegisterPollerWorkflow registers a poller workflow on the worker without
// creating a Temporal schedule. The caller declares the schedule via
// ScheduleProvider instead.
func (m *Module) RegisterPollerWorkflow(w worker.Worker, module, kind string, filterFn SignalFilterFunc, pollingInterval time.Duration, options *PollerOptions) *PollerRegistration {
	attemptLimit := 0
	filterBatchSize := 0
	if options != nil {
		attemptLimit = options.AttemptLimit
		filterBatchSize = options.FilterBatchSize
	}
	signalKind := fmt.Sprintf("%s/%s", module, kind)
	workflowName := fmt.Sprintf("%s/%s_poller", module, kind)

	w.RegisterWorkflow(workflowName, func(ctx workflow.Context) error {
		result, err := m.querySignalsFn(ctx, querySignalsArgs{Kinds: []string{signalKind, kind}, AttemptLimit: attemptLimit}).Get(ctx)
		if err != nil {
			return fmt.Errorf("failed to query signals: %w", err)
		}

		batched := filterBatchSize > 0 && workflow.GetVersion(ctx, "signalstore-poller-filter-batches", workflow.DefaultVersion, 1) != workflow.DefaultVersion
		if !batched {
			raise, err := filterFn(ctx, SignalFilterArgs{Signals: result.Signals})
			if err != nil {
				return fmt.Errorf("failed to filter signals: %w", err)
			}
			return m.deliverPollerSignals(ctx, raise)
		}

		var errs []error
		for offset := 0; offset < len(result.Signals); offset += filterBatchSize {
			if err := ctx.Err(); err != nil {
				return errors.Join(append(errs, err)...)
			}
			batch := result.Signals[offset:min(offset+filterBatchSize, len(result.Signals))]
			raise, err := filterFn(ctx, SignalFilterArgs{Signals: batch})
			if err != nil {
				errs = append(errs, fmt.Errorf("failed to filter signal batch at offset %d with %d signals: %w", offset, len(batch), err))
				continue
			}
			errs = append(errs, m.deliverPollerSignals(ctx, raise))
		}
		return errors.Join(errs...)
	})

	scheduleID := "schedule_" + workflowName
	return &PollerRegistration{
		CreateSignalFn: func(ctx workflow.Context, args CreatePollerSignalArgs, options ...temporalutil.ActivityOption) temporalutil.Future[CreateSignalResult] {
			info := workflow.GetInfo(ctx)
			return m.createSignalFn(ctx, createSignalArgs{
				Kind:                   signalKind,
				WorkflowID:             info.WorkflowExecution.ID,
				RunID:                  info.WorkflowExecution.RunID,
				CreatePollerSignalArgs: args,
			}, options...)
		},
		RemoveSignalFn:  RemovePollerSignalFunc(m.removeSignalFn),
		WorkflowName:    workflowName,
		ScheduleID:      scheduleID,
		PollingInterval: pollingInterval,
	}
}

func (m *Module) deliverPollerSignals(ctx workflow.Context, raise *SignalFilterResult) error {
	var errs []error
	for i, signal := range raise.Filtered {
		var arg any
		if i < len(raise.Args) {
			arg = raise.Args[i]
		}
		if err := workflow.SignalExternalWorkflow(ctx, signal.WorkflowID, signal.RunID, signal.ID.String(), arg).Get(ctx, nil); err != nil {
			if errors.Is(err, &temporal.UnknownExternalWorkflowExecutionError{}) {
				logger := workflow.GetLogger(ctx)
				logger.Info("attempt to signal defunct workflow", "signal", signal.ID.String(), "error", err, "workflowId", signal.WorkflowID, "runId", signal.RunID)
				if _, rmerr := m.removeSignalFn(ctx, RemoveSignalArgs{SignalName: signal.ID.String()}).Get(ctx); rmerr != nil {
					logger.Warn("failed to remove signal for defunct workflow execution", "signal", signal.ID.String(), "error", rmerr, "orig_err", err, "workflowId", signal.WorkflowID, "runId", signal.RunID)
					errs = append(errs, fmt.Errorf("failed to remove signal for defunct workflow execution: %w", rmerr))
				}
				continue
			}
			errs = append(errs, fmt.Errorf("failed to signal workflow %q: %w", signal.ID, err))
		}
		if _, err := m.markSignalFn(ctx, MarkSignalArgs{SignalName: signal.ID.String()}).Get(ctx); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

func (m *Module) RegisterAuthorizedRoutes(mux *authz.AuthorizedMux) {
	(&ui{
		temporalUIBasePath: m.temporalUIBasePath,
		client:             m.Client,
	}).registerAuthorizedRoutes(mux)
}

func (m *Module) CleanupWorkflow(ctx workflow.Context) error {
	if m.disableCleanup {
		return nil
	}
	if ctx == nil {
		return nil
	}

	v := workflow.GetVersion(ctx, "signalstore_cleanup", workflow.DefaultVersion, 1)
	if v == 1 {
		info := workflow.GetInfo(ctx)
		result, err := m.querySignalsFn(ctx, querySignalsArgs{
			WorkflowIDs: []string{info.WorkflowExecution.ID},
			RunIDs:      []string{info.WorkflowExecution.RunID},
		},
		).Get(ctx)
		if err != nil {
			return err
		}
		var errs []error
		for _, signal := range result.Signals {
			_, err := m.removeSignalFn(ctx, RemoveSignalArgs{SignalName: signal.ID.String()}).Get(ctx)
			errs = append(errs, err)
		}
		return errors.Join(errs...)

	}

	return nil
}

func NewCreateSignalActivityFunc(module, kind string) CreatePollerSignalFunc {
	signalKind := fmt.Sprintf("%s/%s", module, kind)
	fn := temporalutil.NewExecuteActivityFunc[createSignalArgs, CreateSignalResult](
		ModuleName, ActivityNameCreateSignal, nil, temporalutil.DefaultFastTimeout)
	return CreatePollerSignalFunc(func(ctx workflow.Context, args CreatePollerSignalArgs, options ...temporalutil.ActivityOption) temporalutil.Future[CreateSignalResult] {
		info := workflow.GetInfo(ctx)
		return fn(ctx, createSignalArgs{
			CreatePollerSignalArgs: args,
			Kind:                   signalKind,
			WorkflowID:             info.WorkflowExecution.ID,
			RunID:                  info.WorkflowExecution.RunID,
		}, options...)
	})
}
