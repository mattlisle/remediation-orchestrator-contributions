// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package patterns

import (
	"errors"
	"fmt"

	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/third_party/starlark-go/starlark"
)

func (m *Module) switchAttrs() scriptrt.StarDict {
	return scriptrt.StarDict{
		"switch": scriptrt.MakeStarFn(
			`Utilize a switch-like pattern where multiple conditions are evaluated. An operand value is provided and compared against the keys of the provided dict. The first match with trigger the corresponding handler. Because both the operand and the keys may be functions, complex logic can be presented in a compact form.
			
			patterns.switch("example", True, {
				False: "this won't be matched",
				lambda p: True: "this will be matched",
			})`,
			[]scriptrt.Param{
				{Name: "scenario", Doc: "A title for the scenario. This is used to disambiguate and identify scenarios in a script."},
				{Name: "operand", Doc: "A value or function that provides the value to choose from."},
				{Name: "cases", Doc: "A mapping of states that make up the sequence. Each value is either a value that is a key in the map, a function that will compute a key or value that will be returned."},
				{Name: "id", Doc: "An identifier for the pattern. May be used by downstream consumers to differentiate scenarios.", Optional: true, Default: ""},
				{Name: "otherwise", Doc: "The starting step.", Optional: true, Default: starlark.None},
			},
			[]scriptrt.Return{
				{Name: "value", Doc: "The final value."},
			},
			func(t *starlark.Thread, scenario string, starOperand any, starmap starlark.IterableMapping, id string, starOtherwise any) (any, error) {
				s, err := scriptrt.SessionFromThread(t)
				if err != nil {
					return nil, err
				}
				ctx, ok := scriptrt.TemporalWorkflowContextFromThread(t)
				if !ok {
					return nil, errors.New("cannot call switch from outside temporal workflow")
				}

				conditionals, err := StarConditionals(t, s.Runtime(), starmap)
				if err != nil {
					return nil, err
				}

				operand, err := StarExpression(t, s.Runtime(), starOperand)
				if err != nil {
					return nil, err
				}

				otherwise, err := StarExpression(t, s.Runtime(), starOtherwise)
				if err != nil {
					return nil, err
				}

				scenario, err = StarScenario(t, scenario)
				if err != nil {
					return nil, err
				}

				return Switch(ctx, conditionals, operand, otherwise, &Options{Scenario: scenario, ID: id}).Value(ctx, PrecursorFromThread(t))
			}),
	}
}

func Switch(ctx workflow.Context, conditionals []*Conditional, operand, otherwise Expression, options *Options) Expression {
	id := options.id()
	scenario := options.Scenario

	return ExpressionFunc(func(ctx workflow.Context, precursor *Precursor) (any, error) {
		// set up metadata.
		var metadata *Metadata
		if precursor != nil {
			metadata = precursor.Metadata.Clone()
		} else {
			metadata = &Metadata{}
		}

		p := &Precursor{
			Scenario: scenario,
			ID:       id,
			Value:    nil,
			Metadata: metadata,
		}

		// and see if it matches any conditions
		c, err := MatchConditionals(ctx, conditionals, operand, p)
		if err != nil {
			return nil, err
		}
		var then Expression
		switch {
		case c != nil:
			then = c.Then
		case otherwise != nil:
			then = otherwise
		default:
			return nil, fmt.Errorf("value didn't match any case")
		}

		return SafeExpressionValue(ctx, then, p)
	})
}
