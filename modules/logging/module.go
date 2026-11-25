// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package logging

import (
	"log/slog"
	"maps"
	"slices"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/third_party/starlark-go/starlark"
)

// Module exposes the session logger without adding workflow history events.
type Module struct{}

// NewModule creates a logging module that inherits the session's log settings.
func NewModule() *Module { return &Module{} }

// Doc describes the logging behavior for the Starlark reference.
func (*Module) Doc() string {
	return "Emit structured script logs through the session logger. Custom fields are emitted as top-level slog attributes. Workflow logs use Temporal's replay-aware logger without scheduling activities."
}

// ToStarDict binds logging to the session of the caller at call time, so workflow context and replay handling are retained.
func (*Module) ToStarDict() scriptrt.StarDict {
	bindings := scriptrt.StarDict{}
	for _, level := range []struct {
		name string
		log  func(*slog.Logger, string, ...any)
	}{
		{"debug", (*slog.Logger).Debug},
		{"info", (*slog.Logger).Info},
		{"warn", (*slog.Logger).Warn},
		{"error", (*slog.Logger).Error},
	} {
		bindings[level.name] = scriptrt.MakeStarFn(
			"Log a message at "+level.name+" level. "+
				"Examples: logging."+level.name+`("message") or logging.`+level.name+`("message", fields={"items": 42}).`,
			[]scriptrt.Param{
				{Name: "message", Doc: "The message to log."},
				{Name: "fields", Doc: "Structured log fields.", Optional: true, Default: map[string]any{}},
			},
			nil,
			// Script loading and validation have no workflow.Context. The session
			// logger already provides Temporal's replay handling inside workflows.
			func(t *starlark.Thread, message string, fields map[string]any) error {
				session, err := scriptrt.SessionFromThread(t)
				if err != nil {
					return err
				}
				logger := session.Logger()
				if session.IsValidationSession() {
					return nil
				}

				attrs := []any{"component", "script"}
				for _, key := range slices.Sorted(maps.Keys(fields)) {
					attrs = append(attrs, key, fields[key])
				}
				level.log(logger, message, attrs...)
				return nil
			},
			scriptrt.AllowDuringValidation(),
		)
	}
	return bindings
}
