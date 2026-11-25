// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package builtins

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"time"

	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/third_party/starlark-go/starlark"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/temporalutil"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenantcontext"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/worker"
)

type clusterIdGetter func() string

const replPrintCaptureVersion = "builtins-repl-print-capture-only"

type BuiltinModuleConfig struct {
	ClusterIdGetter clusterIdGetter // a function that returns the configured ClusterID for this deployment
}

func (conf BuiltinModuleConfig) Validate() error {
	return nil
}

type Module struct {
	printFn      temporalutil.ExecuteActivityFunc[printArgs, printResult]
	GetClusterID clusterIdGetter
}

type activities struct{}

func NewModule(config BuiltinModuleConfig, w worker.Worker) (*Module, error) {
	a := &activities{}
	m := &Module{
		GetClusterID: config.ClusterIdGetter,
	}
	m.printFn = temporalutil.RegisterActivity(w, "builtins", "print", a.print, temporalutil.Timeout{
		StartToClose: 5 * time.Second,
	})
	return m, nil
}

type (
	printArgs struct {
		Message string
	}
	printResult struct {
		Message string
	}
)

func (m *Module) Doc() string {
	return "Built-in functions and constants"
}

// print is an activity used to "print" messages to the Temporal UI.
// It just passes the input message through so that it appears in
// the UI as an activity result.
func (a *activities) print(ctx context.Context, in printArgs) (*printResult, error) {
	l := activity.GetLogger(ctx)
	l.Info(in.Message)
	return &printResult{Message: in.Message}, nil
}

func (m *Module) ToStarDict() scriptrt.StarDict {
	return scriptrt.StarDict{
		"cluster_id": scriptrt.MakeStarFn(
			"Get the cluster ID.",
			[]scriptrt.Param{},
			[]scriptrt.Return{
				{Name: "id", Doc: "The cluster ID."},
			},
			func(t *starlark.Thread) (string, error) {
				clusterID := scriptrt.ClusterID(t)
				if clusterID == "" {
					wctx, ok := scriptrt.TemporalWorkflowContextFromThread(t)
					if !ok {
						return m.GetClusterID(), nil
					}
					encoded := workflow.SideEffect(wctx, func(ctx workflow.Context) any {
						return m.GetClusterID()
					})
					if err := encoded.Get(&clusterID); err != nil {
						return "", err
					}
				}
				return clusterID, nil
			},
		),
		"datacenter_id": scriptrt.MakeStarFn(
			"Get the datacenter ID.",
			[]scriptrt.Param{},
			[]scriptrt.Return{
				{Name: "id", Doc: "The datacenter ID."},
			},
			func(t *starlark.Thread) (string, error) {
				return scriptrt.DatacenterID(t), nil
			},
		),
		"tenant_id": scriptrt.MakeStarFn(
			"Get the current workflow's human-readable tenant ID.",
			[]scriptrt.Param{},
			[]scriptrt.Return{
				{Name: "id", Doc: "The human-readable tenant ID."},
			},
			func(ctx workflow.Context) (string, error) {
				tenantID := tenantcontext.TenantIDFromWorkflowContext(ctx)
				if tenantID == "" {
					return "", errors.New("tenant ID is unavailable in workflow context")
				}
				return tenantID, nil
			},
		),
		"tenant_uuid": scriptrt.MakeStarFn(
			"Get the current workflow's canonical tenant UUID.",
			[]scriptrt.Param{},
			[]scriptrt.Return{
				{Name: "uuid", Doc: "The canonical tenant UUID."},
			},
			func(ctx workflow.Context) (string, error) {
				tenantUUID := tenantcontext.FromWorkflowContext(ctx)
				if tenantUUID == "" {
					return "", errors.New("tenant UUID is unavailable in workflow context")
				}
				return tenantUUID, nil
			},
		),
		"print": scriptrt.MakeStarFn(
			"Print a message to the Temporal UI.",
			[]scriptrt.Param{
				{Name: "message", Doc: "The message to print."},
			},
			[]scriptrt.Return{},
			func(t *starlark.Thread, message any) error {
				s, err := scriptrt.SessionFromThread(t)
				if err != nil {
					return err
				}
				l := s.Logger()
				str := fmt.Sprintf("%+v", message)

				if scriptrt.IsREPLPrintCaptureEnabled(t) {
					if ctx, ok := scriptrt.TemporalWorkflowContextFromThread(t); ok &&
						workflow.GetVersion(ctx, replPrintCaptureVersion, workflow.DefaultVersion, 1) == workflow.DefaultVersion {
						// Preserve activity scheduling in REPL workflow histories created before capture-only routing.
						if _, err := m.printFn(ctx, printArgs{Message: str}).Get(ctx); err != nil {
							return err
						}
					}
					t.Print(t, str)
					return nil
				}

				if ctx, ok := scriptrt.TemporalWorkflowContextFromThread(t); ok {
					if _, err := m.printFn(ctx, printArgs{Message: str}).Get(ctx); err != nil {
						return err
					}
				} else if t.Print != nil {
					t.Print(t, str)
				} else {
					l.Info(str)
				}

				return nil
			},
			scriptrt.AllowDuringValidation(),
		),
		"sleep": scriptrt.MakeStarFn(
			"Sleep for a given duration.",
			[]scriptrt.Param{
				{Name: "duration", Doc: "The duration to sleep."},
			},
			[]scriptrt.Return{},
			func(t *starlark.Thread, duration string) error {
				dur, err := time.ParseDuration(duration)
				if err != nil {
					return err
				}

				if ctx, ok := scriptrt.TemporalWorkflowContextFromThread(t); ok {
					if err := workflow.Sleep(ctx, dur); err != nil {
						return fmt.Errorf("builtins.sleep interrupted: %w", err)
					}
				} else {
					// this is only called if we're not in a workflow.
					//workflowcheck:ignore
					time.Sleep(dur)
				}

				return nil
			},
		),
		"sha256": scriptrt.MakeStarFn(
			"Compute SHA256 hash of a string.",
			[]scriptrt.Param{
				{Name: "s", Doc: "The string to hash."},
			},
			[]scriptrt.Return{
				{Name: "hash", Doc: "The SHA256 hash."},
			},
			func(t *starlark.Thread, s string) (string, error) {
				return SHA256(s), nil
			},
		),
	}
}

func SHA256(s string) string {
	// Create a new SHA-256 hash and sum the input string
	h := sha256.New()
	h.Write([]byte(s))
	hash := h.Sum(nil)

	// Encode the hash to a hex string
	hexHash := hex.EncodeToString(hash)

	// Prepend a version prefix (e.g., v1-) to the hex-encoded hash
	versionedHash := fmt.Sprintf("v1_sha256-%s", hexHash)

	return versionedHash
}
