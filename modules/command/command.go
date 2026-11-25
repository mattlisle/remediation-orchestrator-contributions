// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package command

import (
	"fmt"
	"net/netip"
	"time"

	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/featureflags"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/execartifacts"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/shellquote"
)

type CommandExecutor interface {
	ExecuteCommand(ctx workflow.Context, args ExecuteCommandArgs) (*ExecuteCommandResult, error)
	WaitForResponse(ctx workflow.Context, args WaitForResponseArgs) (*WaitForResponseResult, error)
}

type waitForSuccessExecutor interface {
	WaitForSuccess(ctx workflow.Context, args WaitForSuccessArgs) (*WaitForSuccessResult, error)
}

// ShellQuote is for values interpolated into a remote shell command, Args included, since the SSH module joins Args into one shell line.
func ShellQuote(value string) string {
	return shellquote.Quote(value)
}

type Module struct {
	config       ModuleConfig
	executors    map[string]CommandExecutor
	featureFlags featureflags.FeatureFlagGetter
}

func NewModule(mc *ModuleConfig, executors map[string]CommandExecutor, featureFlags featureflags.FeatureFlagGetter) (*Module, error) {
	if mc == nil {
		return nil, fmt.Errorf("module config cannot be nil")
	}

	if _, ok := executors[mc.ExecutionMethod]; !ok {
		return nil, fmt.Errorf("executor '%s' not found in provided executors map", mc.ExecutionMethod)
	}

	module := &Module{
		config:       *mc,
		featureFlags: featureFlags,
		executors:    executors,
	}

	return module, nil
}

func (m *Module) Doc() string {
	return "This module provides utilities for executing remote commands."
}

func (m *Module) ToStarDict() scriptrt.StarDict {
	defaultTimeout := ""
	if m != nil {
		defaultTimeout = m.config.DefaultTimeout
	}
	return scriptrt.StarDict{
		"execute": scriptrt.MakeStarFn(
			"Execute a system command and return its output.",
			[]scriptrt.Param{
				{Name: "node_id", Doc: "Node ID to execute the command on. ID format is specific to the data center, and is presumed to be unique within that data center. Can be empty if hostname or ip is provided."},
				{Name: "cmd", Doc: "The command to execute."},
				{Name: "args", Doc: "The arguments to pass to the command as a list of strings.", Optional: true, Default: []string{}},
				{Name: "env", Doc: "Environment variables to set for the command as a dict of string keys and values.", Optional: true, Default: map[string]string{}},
				{Name: "timeout", Doc: "Timeout duration as a string (e.g. '2m', '30s', '1h'). If not provided, the default timeout will be used.", Optional: true, Default: defaultTimeout},
				{Name: "hostname", Doc: "Hostname to execute the command on. Used as fallback when node_id is empty.", Optional: true, Default: ""},
				{Name: "ip", Doc: "IP address to execute the command on. Used as fallback when node_id is empty.", Optional: true, Default: ""},
			},
			[]scriptrt.Return{
				{Name: "result", Doc: "The result of the command execution."},
			},
			func(ctx workflow.Context, nodeID string, cmd string, args []string, env map[string]string, timeout string, hostname string, ip string) (*ExecuteCommandResult, error) {
				if nodeID == "" && hostname == "" && ip == "" {
					return nil, fmt.Errorf("at least one of node_id, hostname, or ip must be provided")
				}

				timeoutDuration, err := time.ParseDuration(timeout)
				if err != nil {
					return nil, fmt.Errorf("invalid timeout format: %w", err)
				}

				var parsedIP netip.Addr
				if ip != "" {
					parsedIP, err = netip.ParseAddr(ip)
					if err != nil {
						return nil, fmt.Errorf("invalid IP address '%s': %w", ip, err)
					}
				}

				commandArgs := ExecuteCommandArgs{
					Command:     cmd,
					Args:        args,
					Environment: env,
					Timeout:     timeoutDuration,
					NodeID:      nodeID,
					Hostname:    hostname,
					IP:          parsedIP,
				}

				result, err := m.ExecuteCommand(ctx, commandArgs)
				if err != nil {
					return nil, err
				}

				return result, nil
			},
		),
		"wait_for_response": scriptrt.MakeStarFn(
			"Wait until a node becomes reachable by polling with a simple command.",
			[]scriptrt.Param{
				{Name: "node_id", Doc: "Node ID to wait for. ID format is specific to the data center. Can be empty if hostname or ip is provided."},
				{Name: "poll_interval", Doc: "How long to wait between attempts as a string (e.g. '30s', '1m').", Optional: true, Default: "1m"},
				{Name: "max_duration", Doc: "Maximum total time to wait as a string (e.g. '15m', '1h').", Optional: true, Default: "15m"},
				{Name: "hostname", Doc: "Hostname to wait for. Used as fallback when node_id is empty.", Optional: true, Default: ""},
				{Name: "ip", Doc: "IP address to wait for. Used as fallback when node_id is empty.", Optional: true, Default: ""},
			},
			[]scriptrt.Return{
				{Name: "result", Doc: "The result indicating whether the node became reachable."},
			},
			func(ctx workflow.Context, nodeID string, pollInterval string, maxDuration string, hostname string, ip string) (*WaitForResponseResult, error) {
				if nodeID == "" && hostname == "" && ip == "" {
					return nil, fmt.Errorf("at least one of node_id, hostname, or ip must be provided")
				}

				pollIntervalDuration, err := time.ParseDuration(pollInterval)
				if err != nil {
					return nil, fmt.Errorf("invalid poll_interval format: %w", err)
				}

				maxDurationDuration, err := time.ParseDuration(maxDuration)
				if err != nil {
					return nil, fmt.Errorf("invalid max_duration format: %w", err)
				}

				var parsedIP netip.Addr
				if ip != "" {
					parsedIP, err = netip.ParseAddr(ip)
					if err != nil {
						return nil, fmt.Errorf("invalid IP address '%s': %w", ip, err)
					}
				}

				return m.WaitForResponse(ctx, WaitForResponseArgs{
					NodeID:       nodeID,
					Hostname:     hostname,
					IP:           parsedIP,
					PollInterval: pollIntervalDuration,
					MaxDuration:  maxDurationDuration,
				})
			},
		),
		"wait_for_success": scriptrt.MakeStarFn(
			"Wait until a bash command exits successfully.",
			[]scriptrt.Param{
				{Name: "node_id", Doc: "Node ID to run the command on. ID format is specific to the data center. Can be empty if hostname or ip is provided."},
				{Name: "cmd", Doc: "The bash command to execute until it succeeds."},
				{Name: "poll_interval", Doc: "How long to wait between attempts as a string (e.g. '30s', '1m').", Optional: true, Default: "1m"},
				{Name: "max_duration", Doc: "Maximum total time to wait as a string (e.g. '15m', '1h').", Optional: true, Default: "15m"},
				{Name: "hostname", Doc: "Hostname to run the command on. Used as fallback when node_id is empty.", Optional: true, Default: ""},
				{Name: "ip", Doc: "IP address to run the command on. Used as fallback when node_id is empty.", Optional: true, Default: ""},
			},
			[]scriptrt.Return{
				{Name: "result", Doc: "The result indicating whether the command succeeded, including the successful command output."},
			},
			func(ctx workflow.Context, nodeID string, cmd string, pollInterval string, maxDuration string, hostname string, ip string) (*WaitForSuccessResult, error) {
				if nodeID == "" && hostname == "" && ip == "" {
					return nil, fmt.Errorf("at least one of node_id, hostname, or ip must be provided")
				}
				if cmd == "" {
					return nil, fmt.Errorf("cmd is required")
				}

				pollIntervalDuration, err := time.ParseDuration(pollInterval)
				if err != nil {
					return nil, fmt.Errorf("invalid poll_interval format: %w", err)
				}

				maxDurationDuration, err := time.ParseDuration(maxDuration)
				if err != nil {
					return nil, fmt.Errorf("invalid max_duration format: %w", err)
				}

				var parsedIP netip.Addr
				if ip != "" {
					parsedIP, err = netip.ParseAddr(ip)
					if err != nil {
						return nil, fmt.Errorf("invalid IP address '%s': %w", ip, err)
					}
				}

				return m.WaitForSuccess(ctx, WaitForSuccessArgs{
					Command:      cmd,
					NodeID:       nodeID,
					Hostname:     hostname,
					IP:           parsedIP,
					PollInterval: pollIntervalDuration,
					MaxDuration:  maxDurationDuration,
				})
			},
		),
	}
}

func (m *Module) StarTypes() []scriptrt.StarType {
	return []scriptrt.StarType{
		scriptrt.MakeStarType("Command execution result.", &ExecuteCommandResult{}),
		scriptrt.MakeStarType("Wait for response result.", &WaitForResponseResult{}),
		scriptrt.MakeStarType("Wait for success result.", &WaitForSuccessResult{}),
	}
}

// activities is a struct to hold the module's activities.
type activities struct{}

type (
	ExecuteCommandArgs struct {
		Command     string
		Environment map[string]string
		Args        []string
		Timeout     time.Duration
		// DisableUserTimeout leaves long-running commands governed by their activity
		// lifecycle and workflow cancellation instead of the module default timeout.
		DisableUserTimeout bool
		// CancellationGracePeriod controls how long SSH waits after SIGTERM before
		// escalating to SIGKILL. Zero uses the SSH module default.
		CancellationGracePeriod time.Duration
		// Whether descendant processes will be kept alive when command times out or is cancelled.
		// Default is false; all processes and descendants will be killed.
		// If set to true, only the wrapper processes (sg, sh, bash) will be killed, and descendants will be kept alive.
		KeepDescendantsAlive bool
		NodeID               string
		Hostname             string
		IP                   netip.Addr
	}
	ExecuteCommandResult struct {
		ExitCode  int
		Stdout    string
		Stderr    string
		Artifacts *ExecuteCommandArtifacts
	}
	// ExecuteCommandArtifacts identifies executor-owned node-local files that
	// callers can inspect without copying their contents into workflow history.
	// An alias so every executor and this module share one shape without the
	// executors importing this module.
	ExecuteCommandArtifacts = execartifacts.Artifacts
)

func (m *Module) ExecuteCommand(ctx workflow.Context, args ExecuteCommandArgs) (*ExecuteCommandResult, error) {
	err := m.pollIfCommandModuleDisabled(ctx)
	if err != nil {
		return nil, fmt.Errorf("failed to check if command module is disabled: %w", err)
	}
	// If timeout is not specified, use the module default unless the caller needs
	// cancellation to wait for remote cleanup without a competing user timeout.
	if args.Timeout == 0 && !args.DisableUserTimeout {
		defaultTimeout, err := time.ParseDuration(m.config.DefaultTimeout)
		if err != nil {
			return nil, fmt.Errorf("invalid default timeout format: %w", err)
		}
		args.Timeout = defaultTimeout
	}

	executionMethod := "ssh"
	// Version 2 histories recorded the execution method in a SideEffect. Keep
	// consuming that marker during replay while new workflows route directly.
	if workflow.GetVersion(ctx, "execute_command", workflow.DefaultVersion, 3) == 2 {
		encoded := workflow.SideEffect(ctx, func(ctx workflow.Context) interface{} {
			return executionMethod
		})
		if err := encoded.Get(&executionMethod); err != nil {
			return nil, fmt.Errorf("failed to get execution method from SideEffect: %w", err)
		}
	}

	if executor, ok := m.executors[executionMethod]; ok {
		return executor.ExecuteCommand(ctx, args)
	}
	return nil, fmt.Errorf("unsupported execution method: %s", executionMethod)
}

func (c *ExecuteCommandResult) Attrs() scriptrt.StarDict {
	return scriptrt.StarDict{
		"exit_code": scriptrt.MakeStarValue("The exit code of the command.", c.ExitCode),
		"stdout":    scriptrt.MakeStarValue("Standard output from the command.", c.Stdout),
		"stderr":    scriptrt.MakeStarValue("Standard error from the command.", c.Stderr),
	}
}

func (m *Module) pollIfCommandModuleDisabled(ctx workflow.Context) error {
	return m.featureFlags.PollUntilFlagDisabled(ctx, featureflags.MaintenanceModeFlag)
}

type (
	WaitForResponseArgs struct {
		NodeID       string
		Hostname     string
		IP           netip.Addr
		PollInterval time.Duration // How often to check (e.g., 1 minute)
		MaxDuration  time.Duration // Total time to wait before giving up (e.g., 15 minutes)
	}

	WaitForResponseResult struct {
		Reachable bool   // Whether the node became reachable
		Attempts  int    // How many attempts were made
		LastError string // If not reachable, what was the last error
	}

	WaitForSuccessArgs struct {
		Command      string
		NodeID       string
		Hostname     string
		IP           netip.Addr
		PollInterval time.Duration
		MaxDuration  time.Duration
	}

	WaitForSuccessResult struct {
		Success   bool
		Attempts  int
		LastError string
		Result    *ExecuteCommandResult
	}
)

// WaitForResponse polls a node until it becomes reachable or the max duration is exceeded.
func (m *Module) WaitForResponse(ctx workflow.Context, args WaitForResponseArgs) (*WaitForResponseResult, error) {
	err := m.pollIfCommandModuleDisabled(ctx)
	if err != nil {
		return nil, fmt.Errorf("failed to check if command module is disabled: %w", err)
	}

	// Determine appropriate execution method
	var executionMethod string
	encoded := workflow.SideEffect(ctx, func(ctx workflow.Context) interface{} {
		return m.config.ExecutionMethod
	})
	err = encoded.Get(&executionMethod)
	if err != nil {
		return nil, fmt.Errorf("failed to get execution method from SideEffect: %w", err)
	}

	if executor, ok := m.executors[executionMethod]; ok {
		return executor.WaitForResponse(ctx, args)
	}
	return nil, fmt.Errorf("unsupported execution method: %s", executionMethod)
}

func (r *WaitForResponseResult) Attrs() scriptrt.StarDict {
	return scriptrt.StarDict{
		"reachable":  scriptrt.MakeStarValue("Whether the node became reachable.", r.Reachable),
		"attempts":   scriptrt.MakeStarValue("How many attempts were made.", r.Attempts),
		"last_error": scriptrt.MakeStarValue("If not reachable, the last error encountered.", r.LastError),
	}
}

// WaitForSuccess polls a node until the command exits successfully or the max duration is exceeded.
func (m *Module) WaitForSuccess(ctx workflow.Context, args WaitForSuccessArgs) (*WaitForSuccessResult, error) {
	err := m.pollIfCommandModuleDisabled(ctx)
	if err != nil {
		return nil, fmt.Errorf("failed to check if command module is disabled: %w", err)
	}

	var executionMethod string
	encoded := workflow.SideEffect(ctx, func(ctx workflow.Context) interface{} {
		return m.config.ExecutionMethod
	})
	err = encoded.Get(&executionMethod)
	if err != nil {
		return nil, fmt.Errorf("failed to get execution method from SideEffect: %w", err)
	}

	if executor, ok := m.executors[executionMethod]; ok {
		successExecutor, ok := executor.(waitForSuccessExecutor)
		if !ok {
			return nil, fmt.Errorf("execution method %s does not support wait_for_success", executionMethod)
		}
		return successExecutor.WaitForSuccess(ctx, args)
	}
	return nil, fmt.Errorf("unsupported execution method: %s", executionMethod)
}

func (r *WaitForSuccessResult) Attrs() scriptrt.StarDict {
	return scriptrt.StarDict{
		"success":    scriptrt.MakeStarValue("Whether the command succeeded.", r.Success),
		"attempts":   scriptrt.MakeStarValue("How many attempts were made.", r.Attempts),
		"last_error": scriptrt.MakeStarValue("If not successful, the last error encountered.", r.LastError),
		"result":     scriptrt.MakeStarValue("The successful command result, or None if the command did not succeed.", r.Result),
	}
}
