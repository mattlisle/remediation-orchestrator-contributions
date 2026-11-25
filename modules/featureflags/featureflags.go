// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package featureflags

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"time"

	"go.temporal.io/api/serviceerror"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/metrics"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptworkflow"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/store"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/temporalutil"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/worker"
	"github.com/dsx-ai-factory/remediation-orchestrator/third_party/starlark-go/starlark"
)

const (
	MaintenanceModeFlag = "maintenance_mode"
	NoPowerOpsFlag      = "no_power_ops"
)

var (
	ErrNoAmbientHandlers          = errors.New("workflow does not expose ambient flag query handlers")
	ErrWorkflowNotFound           = errors.New("workflow not found")
	ErrQueryAllAmbientFlagsFailed = errors.New("query all ambient flags failed")
	ErrDecodeAmbientFlagsFailed   = errors.New("decode ambient flags failed")
	ErrTemporalClientNotFound     = errors.New("temporal client not found")
	ErrDescribeWorkflowFailed     = errors.New("describe workflow failed")
	ErrGetAllFeatureFlagsFailed   = errors.New("get all feature flags from store failed")
	ErrGetRunningWorkflowsFailed  = errors.New("get running workflow runs from store failed")
	ErrGetWorkflowRunFailed       = errors.New("get workflow run from store failed")
)

type FeatureFlagGetter interface {
	IsEnabled(ctx workflow.Context, flagName string) (bool, error)
	IsEnabledGlobally(ctx context.Context, flagName string) (bool, error)
	PollUntilFlagDisabled(ctx workflow.Context, flagName string) error
}

type Module struct {
	store                          store.Store
	config                         *ModuleConfig
	metrics                        *metrics.Module
	logger                         *slog.Logger
	isEnabledInStoreFn             temporalutil.ExecuteActivityFunc[isEnabledInStoreArgs, isEnabledInStoreResult]
	setFlagInStoreFn               temporalutil.ExecuteActivityFunc[setFlagInStoreArgs, setFlagInStoreResult]
	pollUntilFlagDisabledInStoreFn temporalutil.ExecuteActivityFunc[pollUntilFlagDisabledInStoreArgs, pollUntilFlagDisabledInStoreResult]
	startBatchSignalFn             temporalutil.ExecuteActivityFunc[scriptworkflow.StartBatchSignalArgs, scriptworkflow.StartBatchSignalResult]
	listFlagsInStoreFn             temporalutil.ExecuteActivityFunc[listFlagsInStoreArgs, listFlagsInStoreResult]
	consistencyChecker
}

func NewModule(featureFlagsCfg *ModuleConfig, w worker.Worker, s store.Store, metricsModule *metrics.Module, logger *slog.Logger) (*Module, error) {
	if metricsModule == nil {
		return nil, fmt.Errorf("metrics module is required")
	}
	module := &Module{
		store:   s,
		config:  featureFlagsCfg,
		metrics: metricsModule,
		logger:  logger.With("module", "featureflags"),
	}

	module.isEnabledInStoreFn = temporalutil.RegisterActivity(w, "featureflags", "is_enabled", module.isEnabledInStore, temporalutil.Timeout{
		StartToClose:    1 * time.Minute,
		ScheduleToClose: 5 * time.Minute,
	})
	module.setFlagInStoreFn = temporalutil.RegisterActivity(w, "featureflags", "set_flag", module.setFlagInStore, temporalutil.Timeout{
		StartToClose:    1 * time.Minute,
		ScheduleToClose: 5 * time.Minute,
	})
	module.pollUntilFlagDisabledInStoreFn = temporalutil.RegisterActivity(w, "featureflags", "poll_until_flag_disabled", module.pollUntilFlagDisabledInStore, temporalutil.Timeout{
		StartToClose:    1 * time.Minute,
		ScheduleToClose: 365 * 24 * time.Hour,
	})

	// Register activity that triggers ambient batch signal using Remediation Orchestrator's Temporal client
	module.startBatchSignalFn = temporalutil.RegisterActivity(w, "featureflags", "start_batch_signal", module.startBatchSignal, temporalutil.Timeout{
		StartToClose:    1 * time.Minute,
		ScheduleToClose: 5 * time.Minute,
	})
	module.listFlagsInStoreFn = temporalutil.RegisterActivity(w, "featureflags", "list_flags_in_store", module.listFlagsInStore, temporalutil.Timeout{
		StartToClose:    1 * time.Minute,
		ScheduleToClose: 5 * time.Minute,
	})

	if err := module.initConsistencyChecker(w); err != nil {
		return nil, err
	}

	return module, nil
}

func (fm *Module) Doc() string {
	return "This module provides functionality for managing feature flags."
}

func (fm *Module) StarTypes() []scriptrt.StarType {
	return []scriptrt.StarType{}
}

func (fm *Module) ToStarDict() scriptrt.StarDict {
	return scriptrt.StarDict{
		"is_enabled": scriptrt.MakeStarFn(
			"Check if a feature flag is enabled.",
			[]scriptrt.Param{
				{Name: "flag_name", Doc: "The name of the feature flag to check."},
			},
			[]scriptrt.Return{
				{Name: "enabled", Doc: "Whether the feature flag is enabled."},
			},
			func(t *starlark.Thread, flagName string) (bool, error) {
				ctx, ok := scriptrt.TemporalWorkflowContextFromThread(t)
				if !ok {
					return false, errors.New("cannot use feature flags outside of a temporal workflow (for now)")
				}
				return fm.IsEnabled(ctx, flagName)
			},
		),
		"set_flag": scriptrt.MakeStarFn(
			"Set a feature flag value. By default, when the new value matches the existing stored value, the call short-circuits and no batch signal is broadcast. Pass force_signal=True to broadcast the signal even on a no-op write (useful for drift correction).",
			[]scriptrt.Param{
				{Name: "flag_name", Doc: "The name of the feature flag to set."},
				{Name: "enabled", Doc: "Whether the feature flag should be enabled."},
				{Name: "force_signal", Doc: "If True, fire the batch signal even when the value did not change. Default False.", Optional: true, Default: false},
			},
			[]scriptrt.Return{},
			func(t *starlark.Thread, flagName string, enabled bool, forceSignal bool) error {
				ctx, ok := scriptrt.TemporalWorkflowContextFromThread(t)
				if !ok {
					return errors.New("cannot use feature flags outside of a temporal workflow (for now)")
				}

				return fm.SetFlag(ctx, flagName, enabled, forceSignal)
			},
		),
		"poll_until_flag_disabled": scriptrt.MakeStarFn(
			"Poll until a feature flag is disabled.",
			[]scriptrt.Param{
				{Name: "flag_name", Doc: "The name of the feature flag to poll until disabled."},
			},
			[]scriptrt.Return{},
			func(ctx workflow.Context, flagName string) error {
				return fm.PollUntilFlagDisabled(ctx, flagName)
			},
		),
		"set_and_lock_workflow_flag": scriptrt.MakeStarFn(
			"Set a feature flag value for the calling workflow only, without changing the store or signalling other workflows. The flag is locked so batch signals will not overwrite it. Use set_flag to unlock, or restore_workflow_flags to unlock all flags.",
			[]scriptrt.Param{
				{Name: "flag_name", Doc: "The name of the feature flag to set."},
				{Name: "enabled", Doc: "Whether the feature flag should be enabled."},
			},
			[]scriptrt.Return{},
			func(t *starlark.Thread, flagName string, enabled bool) error {
				ctx, ok := scriptrt.TemporalWorkflowContextFromThread(t)
				if !ok {
					return errors.New("cannot use feature flags outside of a temporal workflow (for now)")
				}
				return fm.SetAndLockWorkflowFlag(ctx, flagName, enabled)
			},
		),
		"restore_workflow_flags": scriptrt.MakeStarFn(
			"Restore all feature flags in the calling workflow to their current store values, removing any local overrides and unlocking all flags. Flags not present in the store are set to false. Note: the store is read via a Temporal activity, so on replay the recorded result is used rather than re-reading the store.",
			[]scriptrt.Param{},
			[]scriptrt.Return{},
			func(t *starlark.Thread) error {
				ctx, ok := scriptrt.TemporalWorkflowContextFromThread(t)
				if !ok {
					return errors.New("cannot use feature flags outside of a temporal workflow (for now)")
				}
				return fm.RestoreWorkflowFlags(ctx)
			},
		),
		"list_flags_in_store": scriptrt.MakeStarFn(
			"List all feature flags and their values in the store.",
			[]scriptrt.Param{},
			[]scriptrt.Return{
				{Name: "flags", Doc: "A string representation of feature flag names and their boolean values."},
			},
			func(t *starlark.Thread) (string, error) {
				ctx, ok := scriptrt.TemporalWorkflowContextFromThread(t)
				if !ok {
					return "", errors.New("cannot use feature flags outside of a temporal workflow (for now)")
				}
				flags, err := fm.ListFlagsInStore(ctx)
				if err != nil {
					return "", err
				}
				return fmt.Sprintf("%v", flags), nil
			},
		),
	}
}

type (
	pollUntilFlagDisabledInStoreArgs struct {
		FlagName string
	}
	pollUntilFlagDisabledInStoreResult struct{}
)

func (fm *Module) pollUntilFlagDisabledInStore(ctx context.Context, args pollUntilFlagDisabledInStoreArgs) (*pollUntilFlagDisabledInStoreResult, error) {
	result, err := fm.isEnabledInStore(ctx, isEnabledInStoreArgs(args))
	if err != nil {
		return nil, err
	}
	if result.Enabled {
		return nil, fmt.Errorf("Feature flag %s is enabled. Polling until it is disabled.", args.FlagName)
	}
	return &pollUntilFlagDisabledInStoreResult{}, nil
}

type (
	isEnabledInStoreArgs struct {
		FlagName string
	}
	isEnabledInStoreResult struct {
		Enabled bool
	}
)

func (fm *Module) isEnabledInStore(ctx context.Context, args isEnabledInStoreArgs) (*isEnabledInStoreResult, error) {
	enabled, err := fm.store.GetFeatureFlag(ctx, args.FlagName)
	if err != nil {
		return nil, fmt.Errorf("failed to check feature flag %s: %w", args.FlagName, err)
	}
	return &isEnabledInStoreResult{Enabled: enabled}, nil
}

// IsEnabledInStore checks if a feature flag is enabled directly from the store (non-workflow context).
func (fm *Module) IsEnabledGlobally(ctx context.Context, flagName string) (bool, error) {
	result, err := fm.isEnabledInStore(ctx, isEnabledInStoreArgs{FlagName: flagName})
	if err != nil {
		return false, err
	}
	return result.Enabled, nil
}

func (fm *Module) IsEnabled(ctx workflow.Context, flagName string) (bool, error) {
	version := workflow.GetVersion(ctx, "ambient-feature-flags", workflow.DefaultVersion, 3)
	switch version {
	case workflow.DefaultVersion, 1, 2:
		result, err := fm.isEnabledInStoreFn(ctx, isEnabledInStoreArgs{FlagName: flagName}).Get(ctx)
		if err != nil {
			return false, err
		}
		return result.Enabled, nil
	case 3:
		useAmbient, err := fm.config.GetUseAmbientFeatureFlags(ctx)
		if err != nil {
			return false, err
		}
		if useAmbient && scriptworkflow.HasAmbientFeatureFlags(ctx) {
			enabled, getErr := scriptworkflow.GetAmbientFeatureFlag(ctx, flagName)
			return enabled, getErr
		}
		result, err := fm.isEnabledInStoreFn(ctx, isEnabledInStoreArgs{FlagName: flagName}).Get(ctx)
		if err != nil {
			return false, err
		}
		return result.Enabled, nil
	default:
		return false, errors.New("featureflags: unsupported workflow version")
	}
}

func (fm *Module) PollUntilFlagDisabled(ctx workflow.Context, flagName string) error {
	version := workflow.GetVersion(ctx, "ambient-feature-flags", workflow.DefaultVersion, 3)
	switch version {
	case workflow.DefaultVersion, 1, 2:
		_, err := fm.pollUntilFlagDisabledInStoreFn(ctx, pollUntilFlagDisabledInStoreArgs{FlagName: flagName}).Get(ctx)
		return err
	case 3:
		useAmbient, err := fm.config.GetUseAmbientFeatureFlags(ctx)
		if err != nil {
			return err
		}
		if !useAmbient || !scriptworkflow.HasAmbientFeatureFlags(ctx) {
			_, pollErr := fm.pollUntilFlagDisabledInStoreFn(ctx, pollUntilFlagDisabledInStoreArgs{FlagName: flagName}).Get(ctx)
			return pollErr
		}

		err = workflow.Await(ctx, func() bool {
			enabled, _ := scriptworkflow.GetAmbientFeatureFlag(ctx, flagName)
			return !enabled
		})
		if err != nil {
			return fmt.Errorf("failed waiting for feature flag %s to be disabled: %w", flagName, err)
		}
		return nil
	default:
		return errors.New("featureflags: unsupported workflow version")
	}
}

type (
	startBatchSignalArgs struct {
		FlagName           string
		Enabled            bool
		ExcludeWorkflowIDs []string
	}
	startBatchSignalResult struct{}
)

func (fm *Module) startBatchSignal(ctx context.Context, args scriptworkflow.StartBatchSignalArgs) (*scriptworkflow.StartBatchSignalResult, error) {
	res, err := scriptworkflow.StartBatchAmbientFeatureFlagSignal(ctx, activity.GetClient(ctx), args)
	if err != nil {
		return nil, err
	}
	return res, nil
}

type (
	setFlagInStoreArgs struct {
		FlagName  string
		Enabled   bool
		UpdatedBy string
	}
	setFlagInStoreResult struct {
		flag    *store.FeatureFlag
		Changed bool
	}
)

func (fm *Module) setFlagInStore(ctx context.Context, args setFlagInStoreArgs) (*setFlagInStoreResult, error) {
	flag, changed, err := fm.store.SetFeatureFlagWithUser(ctx, args.FlagName, args.Enabled, args.UpdatedBy)
	if err != nil {
		return nil, fmt.Errorf("failed to set feature flag %s: %w", args.FlagName, err)
	}
	return &setFlagInStoreResult{flag: flag, Changed: changed}, nil
}

// getWorkflowCreator extracts the CreatedBy search attribute from the workflow context
func getWorkflowCreator(ctx workflow.Context) string {
	createdByKey := temporal.NewSearchAttributeKeyKeyword("CreatedBy")
	attrs := workflow.GetTypedSearchAttributes(ctx)
	if createdBy, ok := attrs.GetKeyword(createdByKey); ok {
		return createdBy
	}
	return "unknown"
}

func (fm *Module) SetFlag(ctx workflow.Context, flagName string, enabled bool, forceSignal bool) error {
	version := workflow.GetVersion(ctx, "ambient-feature-flags", workflow.DefaultVersion, 3)
	skipNoopVersion := workflow.GetVersion(ctx, "ambient-ff-skip-noop-set", workflow.DefaultVersion, 1)
	updatedBy := getWorkflowCreator(ctx)

	switch version {
	case workflow.DefaultVersion, 1, 2:
		_, err := fm.setFlagInStoreFn(ctx, setFlagInStoreArgs{FlagName: flagName, Enabled: enabled, UpdatedBy: updatedBy}).Get(ctx)
		return err
	case 3:
		useAmbient, err := fm.config.GetUseAmbientFeatureFlags(ctx)
		if err != nil {
			return err
		}

		// Local TLS update + unlock run unconditionally to preserve
		// set_flag's documented role as the canonical lock-release
		// mechanism (see set_and_lock_workflow_flag doc string).
		exclude := []string{}
		if useAmbient && scriptworkflow.HasAmbientFeatureFlags(ctx) {
			_ = scriptworkflow.SetAmbientFeatureFlag(ctx, flagName, enabled)
			_ = scriptworkflow.UnlockAmbientFeatureFlag(ctx, flagName)
			exclude = append(exclude, workflow.GetInfo(ctx).WorkflowExecution.ID)
		}

		res, err := fm.setFlagInStoreFn(ctx, setFlagInStoreArgs{FlagName: flagName, Enabled: enabled, UpdatedBy: updatedBy}).Get(ctx)
		if err != nil {
			return err
		}

		if !useAmbient {
			return nil
		}

		// On the new workflow version, skip the batch signal when the store
		// reports the write was a no-op — unless forceSignal is set, which
		// is the deliberate drift-correction broadcast path. In-flight
		// workflows running the old version always fire the signal so
		// replay history matches.
		shouldSignal := true
		if skipNoopVersion >= 1 {
			shouldSignal = res.Changed || forceSignal
		}
		if !shouldSignal {
			return nil
		}

		if _, err := fm.startBatchSignalFn(ctx, scriptworkflow.StartBatchSignalArgs{FlagName: flagName, Enabled: enabled, ExcludeWorkflowIDs: exclude}).Get(ctx); err != nil {
			return err
		}
		return nil
	default:
		return errors.New("featureflags: unsupported workflow version")
	}
}

// SetAndLockWorkflowFlag sets a flag for the calling workflow only, without touching the store
// or signalling other workflows. The flag is locked to prevent batch signals from overwriting it.
func (fm *Module) SetAndLockWorkflowFlag(ctx workflow.Context, flagName string, enabled bool) error {
	useAmbient, err := fm.config.GetUseAmbientFeatureFlags(ctx)
	if err != nil {
		return err
	}
	if !useAmbient || !scriptworkflow.HasAmbientFeatureFlags(ctx) {
		return errors.New("ambient feature flags not available in this workflow")
	}
	if err := scriptworkflow.LockAmbientFeatureFlag(ctx, flagName); err != nil {
		return err
	}
	return scriptworkflow.SetAmbientFeatureFlag(ctx, flagName, enabled)
}

// RestoreWorkflowFlags resets the calling workflow's flag state to match the store,
// removing local overrides and unlocking all flags. Only flags already present in the calling
// workflow are updated; store-only flags are not injected.
// Flags not found in the store are set to false.
// Flags are unlocked before the store read so that batch signals arriving during the
// activity are accepted rather than silently dropped.
// The store is read via a Temporal activity; on replay the recorded result is used
// rather than re-reading the store.
func (fm *Module) RestoreWorkflowFlags(ctx workflow.Context) error {
	useAmbient, err := fm.config.GetUseAmbientFeatureFlags(ctx)
	if err != nil {
		return err
	}
	if !useAmbient || !scriptworkflow.HasAmbientFeatureFlags(ctx) {
		return errors.New("ambient feature flags not available in this workflow")
	}
	if err = scriptworkflow.UnlockAllAmbientFeatureFlags(ctx); err != nil {
		return err
	}
	ambientFlags := scriptworkflow.GetAllAmbientFeatureFlags(ctx)
	storeFlags, err := fm.listFlagsInStoreFn(ctx, listFlagsInStoreArgs{}).Get(ctx)
	if err != nil {
		return err
	}
	for _, flagName := range workflow.DeterministicKeys(ambientFlags) {
		if err = scriptworkflow.SetAmbientFeatureFlag(ctx, flagName, storeFlags.Flags[flagName]); err != nil {
			return err
		}
	}
	return nil
}

// SetMaintenanceMode sets the maintenance_mode feature flag. It uses only standard
// library types in its signature so it can be called across Bazel package boundaries
// via a structural interface check without running into duplicate-package type-identity issues.
func (fm *Module) SetMaintenanceMode(ctx context.Context, enabled bool, updatedBy string) error {
	_, err := fm.SetFlagOutsideWorkflow(ctx, MaintenanceModeFlag, enabled, updatedBy, "", true)
	return err
}

// SetFlagOutsideWorkflow persists a feature flag outside a workflow and optionally
// fans out an ambient batch signal. forceSignal is for retry-safe callers such as
// maintenance_mode: after a store write succeeds but the batch signal fails, a
// same-value retry must still broadcast so workflows are not left stale.
func (fm *Module) SetFlagOutsideWorkflow(ctx context.Context, flagName string, enabled bool, updatedBy string, namespace string, forceSignal bool) (*store.FeatureFlag, error) {
	res, err := fm.setFlagInStore(ctx, setFlagInStoreArgs{FlagName: flagName, Enabled: enabled, UpdatedBy: updatedBy})
	if err != nil {
		return nil, fmt.Errorf("failed to set feature flag %s: %w", flagName, err)
	}

	if !res.Changed && !forceSignal {
		return res.flag, nil
	}

	useAmbient := fm.config.UseAmbientFeatureFlags
	if useAmbient {
		tc := temporalutil.ClientFromContext(ctx)
		if tc == nil {
			return nil, fmt.Errorf("no temporal client in context for batch signal")
		}
		_, err := scriptworkflow.StartBatchAmbientFeatureFlagSignal(ctx, tc, scriptworkflow.StartBatchSignalArgs{
			FlagName:           flagName,
			Enabled:            enabled,
			ExcludeWorkflowIDs: []string{},
			Namespace:          namespace,
		})
		if err != nil {
			return nil, err
		}
	}
	return res.flag, nil
}

type (
	listFlagsInStoreArgs   struct{}
	listFlagsInStoreResult struct {
		Flags map[string]bool
	}
)

func (fm *Module) listFlagsInStore(ctx context.Context, args listFlagsInStoreArgs) (*listFlagsInStoreResult, error) {
	flags, err := fm.store.GetAllFeatureFlags(ctx)
	if err != nil {
		return nil, fmt.Errorf("failed to list feature flags: %w", err)
	}
	return &listFlagsInStoreResult{Flags: flags}, nil
}

func (fm *Module) ListFlagsInStore(ctx workflow.Context) (map[string]bool, error) {
	result, err := fm.listFlagsInStoreFn(ctx, listFlagsInStoreArgs{}).Get(ctx)
	if err != nil {
		return nil, err
	}

	return result.Flags, nil
}

// AmbientFlag is a single flag in an ambient state response.
type AmbientFlag struct {
	FlagName string `json:"flag_name"`
	Enabled  bool   `json:"enabled"`
}

// AmbientStateResult is the result of querying a workflow's ambient feature flag state.
// It is used as the GET /api/v1/feature-flags/ambient-state/{workflow_id} response body.
type AmbientStateResult struct {
	WorkflowID string        `json:"workflow_id"`
	RunID      string        `json:"run_id"`
	Flags      []AmbientFlag `json:"flags"`
	QueriedAt  time.Time     `json:"queried_at"`
}

// GetAmbientState queries a workflow's ambient feature flag state via Temporal queries.
func (fm *Module) GetAmbientState(ctx context.Context, workflowID string) (*AmbientStateResult, error) {
	tc := temporalutil.ClientFromContext(ctx)
	if tc == nil {
		return nil, fmt.Errorf("%w: no temporal client in context", ErrTemporalClientNotFound)
	}
	desc, err := tc.DescribeWorkflowExecution(ctx, workflowID, "")
	if err != nil {
		var notFound *serviceerror.NotFound
		if errors.As(err, &notFound) {
			return nil, fmt.Errorf("%w: %v", ErrWorkflowNotFound, err)
		}
		if errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled) {
			return nil, err
		}
		return nil, fmt.Errorf("%w: %v", ErrDescribeWorkflowFailed, err)
	}

	runID := desc.WorkflowExecutionInfo.Execution.RunId
	// Hide other tenants' workflows as "not found".
	if _, getErr := fm.store.GetWorkflowRun(ctx, workflowID, runID); getErr != nil {
		if errors.Is(getErr, store.ErrRowNotFound) {
			return nil, fmt.Errorf("%w: %v", ErrWorkflowNotFound, getErr)
		}
		if errors.Is(getErr, context.DeadlineExceeded) || errors.Is(getErr, context.Canceled) {
			return nil, getErr
		}
		return nil, fmt.Errorf("%w: %v", ErrGetWorkflowRunFailed, getErr)
	}

	flagsMap, err := fm.queryAllAmbientFlags(ctx, tc, workflowID, runID)
	if err != nil {
		return nil, err
	}

	flags := make([]AmbientFlag, 0, len(flagsMap))
	for _, k := range workflow.DeterministicKeys(flagsMap) {
		flags = append(flags, AmbientFlag{FlagName: k, Enabled: flagsMap[k]})
	}

	return &AmbientStateResult{
		WorkflowID: workflowID,
		RunID:      runID,
		Flags:      flags,
		QueriedAt:  time.Now(),
	}, nil
}

func (fm *Module) queryAllAmbientFlags(ctx context.Context, tc client.Client, workflowID, runID string) (map[string]bool, error) {
	flagsQuery, err := tc.QueryWorkflow(ctx, workflowID, runID, "all_ambient_flags")
	if err != nil {
		if isUnknownQueryTypeError(err) {
			return nil, fmt.Errorf("%w: %v", ErrNoAmbientHandlers, err)
		}
		if errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled) {
			return nil, err
		}
		return nil, fmt.Errorf("%w: %v", ErrQueryAllAmbientFlagsFailed, err)
	}
	var flagsMap map[string]bool
	if getErr := flagsQuery.Get(&flagsMap); getErr != nil {
		return nil, fmt.Errorf("%w: %v", ErrDecodeAmbientFlagsFailed, getErr)
	}
	return flagsMap, nil
}

func isUnknownQueryTypeError(err error) bool {
	if err == nil {
		return false
	}
	var queryFailed *serviceerror.QueryFailed
	if errors.As(err, &queryFailed) && strings.Contains(queryFailed.Message, "unknown queryType") {
		return true
	}
	return false
}
