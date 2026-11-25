// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package patterns

import (
	"encoding/json"
	"errors"
	"fmt"

	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/third_party/starlark-go/starlark"
)

func (m *Module) expressionAttrs() scriptrt.StarDict {
	return scriptrt.StarDict{
		"halt": scriptrt.MakeStarValue("A value compelling patterns to halt iterating through cases.", Halt{}),
	}
}

func (m *Module) expressionStarTypes() []scriptrt.StarType {
	return []scriptrt.StarType{
		scriptrt.MakeStarType("A value that preceeded the current expression, resulting in the need for it to be computed.", &Precursor{}),
		scriptrt.MakeStarType("A value indicating that a pattern can stop iterating.", Halt{}),
	}
}

type Expression interface {
	Value(ctx workflow.Context, choice *Precursor) (any, error)
}

type ExpressionFunc func(ctx workflow.Context, choice *Precursor) (any, error)

func (fn ExpressionFunc) Value(ctx workflow.Context, choice *Precursor) (any, error) {
	return fn(ctx, choice)
}

type Constant struct {
	value any
}

func (ev *Constant) Value(ctx workflow.Context, choice *Precursor) (any, error) {
	return ev.value, nil
}

func NewConstant(value any) *Constant {
	return &Constant{
		value: value,
	}
}

// SafeExpressionValue gets the value of an expression, even if the expression is nil.
func SafeExpressionValue(ctx workflow.Context, e Expression, p *Precursor) (any, error) {
	if e == nil {
		return nil, nil
	}
	v, err := e.Value(ctx, p)
	if err != nil {
		return nil, err
	}
	return v, nil
}

type Conditional struct {
	When Expression
	Then Expression
}

func StarExpression(t *starlark.Thread, rt *scriptrt.Runtime, value any) (Expression, error) {
	if callable, ok := value.(starlark.Callable); ok {
		return ExpressionFunc(func(ctx workflow.Context, precursor *Precursor) (any, error) {
			args, err := scriptrt.MakeTuple(rt, []any{precursor})
			if err != nil {
				return nil, fmt.Errorf("failed to make args: %w", err)
			}

			// Shove the precursor into thread local storage so we
			// can retrieve it later, to get metadata and other info.
			// This lets us avoid having to manually propagate
			// the precursor in Starlark, which would be unwieldy
			// and error prone.
			// Other alternatives:
			//   - store precursor in workflow.Context. Since this
			//     feature is designed for use in starlark, this
			//     seems like the wrong place to store it.
			//   - use fluent style in the script, e.g.,
			//     { "value": lambda d: d.sequence(...) }. This
			//     can pretty easily break scoping and gets kinda
			//     confusing.
			//   - always pass in the precursor as optional, e.g.,
			//     { "value": lambda d: patterns.sequence(..., precursor=d)}.
			//     Again, feels pretty brittle.

			tls, ok := scriptrt.GetThreadLocalStorage(t)
			if ok {
				starPrecursor, err2 := scriptrt.MakeStarValue("the value that got us here", precursor).ToStarValue(rt, "precursor")
				if err2 != nil {
					return nil, fmt.Errorf("failed to make starlark choice value: %w", err2)
				}
				prev := tls.Get(precursorKey)
				tls.Set(precursorKey, starPrecursor)
				// reset to maintain scope.
				defer func() {
					tls.Set(precursorKey, prev)
				}()
			}
			v, err := starlark.Call(t, callable, args, nil)
			if err != nil {
				return nil, err
			}
			return scriptrt.FromStarValue(v)
		}), nil
	}
	if v, ok := value.(starlark.Value); ok {
		var err error
		value, err = scriptrt.FromStarValue(v)
		if err != nil {
			return nil, fmt.Errorf("couldn't convert starlark value to go type: %w", err)
		}
	}
	if value == nil {
		return nil, nil
	}

	return NewConstant(value), nil
}

func StarConditional(t *starlark.Thread, rt *scriptrt.Runtime, when, then any) (*Conditional, error) {
	c := new(Conditional)
	var err error
	c.When, err = StarExpression(t, rt, when)
	if err != nil {
		return nil, err
	}
	c.Then, err = StarExpression(t, rt, then)
	if err != nil {
		return nil, err
	}
	return c, nil
}

func StarConditionals(t *starlark.Thread, rt *scriptrt.Runtime, starmap starlark.IterableMapping) ([]*Conditional, error) {
	var conditionals []*Conditional
	for _, p := range starmap.Items() {
		conditional, err := StarConditional(t, rt, p[0], p[1])
		if err != nil {
			return nil, err
		}
		conditionals = append(conditionals, conditional)
	}
	return conditionals, nil
}

func StarScenario(t *starlark.Thread, s string) (string, error) {
	if s != "" {
		return s, nil
	}
	// look to see if we're nested in another expression.
	// If we are, then we'll find the most recent precursor
	// in thread local storage. We'll use that to populate
	// metadata so that it flows from the parent.
	decision := PrecursorFromThread(t)
	if decision != nil && s == "" {
		// carry forward scenario name if empty
		return decision.Scenario, nil
	}
	return "", errors.New("a non-empty scenario title must be specified")
}

func MatchConditionals(ctx workflow.Context, conditionals []*Conditional, value any, precursor *Precursor) (*Conditional, error) {
	for _, conditional := range conditionals {
		p := *precursor
		// since we don't yet know if the conditional will be chosen,
		// provide a copy of metadata to it.
		// if we select this conditional, then we'll merge any metadata changes
		// back in.
		p.Metadata = precursor.Metadata.Clone()
		antecedent, err := SafeExpressionValue(ctx, conditional.When, &p)
		if err != nil {
			return nil, err
		}

		v := value
		if expr, ok := v.(Expression); ok {
			p.Value = antecedent

			v, err = SafeExpressionValue(ctx, expr, &p)
			if err != nil {
				return nil, err
			}
		}
		if v == antecedent {
			// merge in any changes that were done above
			precursor.Metadata.Merge(p.Metadata)
			precursor.Value = antecedent
			return conditional, nil
		}
	}
	return nil, nil
}

type Halt struct{}

func (b Halt) Attrs() scriptrt.StarDict {
	return nil
}

type Precursor struct {
	Scenario string
	ID       string
	Value    any
	Metadata *Metadata
}

func (d *Precursor) Attrs() scriptrt.StarDict {
	return scriptrt.StarDict{
		"scenario": scriptrt.MakeStarValue("The scenario under which the choice was made.", d.Scenario),
		"id":       scriptrt.MakeStarValue("The identifer for the scenario.", d.ID),
		"value":    scriptrt.MakeStarValue("The chosen value.", d.Value),
		"metadata": scriptrt.MakeStarValue("Metadata about the selection process.", d.Metadata),
	}
}

func (d *Precursor) MarshalJSON() ([]byte, error) {
	type precursorJSON struct {
		Scenario string                 `json:"scenario"`
		ID       string                 `json:"id"`
		Value    *scriptrt.DurableValue `json:"value"`
		Metadata *Metadata              `json:"metadata"`
	}

	return json.Marshal(precursorJSON{
		Scenario: d.Scenario,
		ID:       d.ID,
		Value:    &scriptrt.DurableValue{Value: d.Value},
		Metadata: d.Metadata,
	})
}

func (d *Precursor) UnmarshalJSON(data []byte) error {
	type precursorJSON struct {
		Scenario string                 `json:"scenario"`
		ID       string                 `json:"id"`
		Value    *scriptrt.DurableValue `json:"value"`
		Metadata *Metadata              `json:"metadata"`
	}

	var p precursorJSON
	if err := json.Unmarshal(data, &p); err != nil {
		return err
	}

	d.Scenario = p.Scenario
	d.ID = p.ID
	if p.Value != nil {
		d.Value = p.Value.Value
	}
	d.Metadata = p.Metadata

	return nil
}

const (
	precursorKey = "patterns-precursor"
)

func PrecursorFromThread(t *starlark.Thread) *Precursor {
	tls, ok := scriptrt.GetThreadLocalStorage(t)
	if !ok || tls == nil {
		return nil
	}
	starChoice := tls.Get(precursorKey)
	if starChoice != nil {
		v, err := scriptrt.FromStarValue(starChoice)
		if err != nil {
			return nil
		}
		return v.(*Precursor)
	}
	return nil
}
