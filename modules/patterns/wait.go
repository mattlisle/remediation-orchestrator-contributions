// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package patterns

import (
	"errors"
	"fmt"
	"time"

	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/third_party/starlark-go/starlark"
)

// Wait blocks until the event source fires, with an optional timeout.
// Returns the resolved value on success, nil on timeout.
func Wait(ctx workflow.Context, scenario string, eventSource EventSourceProvider, timeout ...time.Duration) Expression {
	conditionals := []*Conditional{
		{When: NewConstant(eventSource), Then: ExpressionFunc(func(_ workflow.Context, p *Precursor) (any, error) {
			return p.Value, nil
		})},
	}

	if len(timeout) > 0 && timeout[0] > 0 {
		conditionals = append(conditionals, &Conditional{
			When: NewConstant(Timeout(timeout[0])),
			Then: NewConstant(nil),
		})
	}

	return Select(ctx, conditionals, &Options{Scenario: scenario})
}

func (m *Module) waitAttrs() scriptrt.StarDict {
	return scriptrt.StarDict{
		"wait": scriptrt.MakeStarFn(
			"Wait for a single event source to fire, with an optional timeout. Returns the resolved value on success, None on timeout. Sugar over patterns.select().",
			[]scriptrt.Param{
				{Name: "scenario", Doc: "A title for the wait scenario, used for identification in logs and traces."},
				{Name: "event_source", Doc: "An event source to wait on (e.g. from patterns.spawn(), interact.form(), wi.case_jql())."},
				{Name: "timeout", Doc: "Optional timeout duration (e.g. \"30s\", \"5m\"). Returns None if the timeout fires before the event source.", Optional: true, Default: ""},
			},
			[]scriptrt.Return{
				{Name: "value", Doc: "The resolved value from the event source, or None on timeout."},
			},
			func(t *starlark.Thread, scenario string, eventSource any, timeout string) (any, error) {
				s, err := scriptrt.SessionFromThread(t)
				if err != nil {
					return nil, err
				}
				ctx, ok := scriptrt.TemporalWorkflowContextFromThread(t)
				if !ok {
					return nil, errors.New("cannot call wait from outside temporal workflow")
				}

				source, ok := eventSource.(EventSourceProvider)
				if !ok {
					expr, err := StarExpression(t, s.Runtime(), eventSource)
					if err != nil {
						return nil, fmt.Errorf("wait requires an event source: %w", err)
					}
					resolved, err := expr.Value(ctx, PrecursorFromThread(t))
					if err != nil {
						return nil, err
					}
					source, ok = resolved.(EventSourceProvider)
					if !ok {
						return nil, fmt.Errorf("wait requires an event source, got %T", resolved)
					}
				}

				var d []time.Duration
				if timeout != "" {
					parsed, err := time.ParseDuration(timeout)
					if err != nil {
						return nil, fmt.Errorf("invalid timeout duration %q: %w", timeout, err)
					}
					d = append(d, parsed)
				}

				return Wait(ctx, scenario, source, d...).Value(ctx, PrecursorFromThread(t))
			}),
	}
}
