// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package patterns

import (
	"errors"
	"fmt"
	"reflect"

	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/third_party/starlark-go/starlark"
)

func (m *Module) selectAttrs() scriptrt.StarDict {
	return scriptrt.StarDict{
		"select": scriptrt.MakeStarFn(
			`Use an event driven architecture to invoke handlers based on workflow signals. A dict provides mapping from events to event handlers. Each key is an event source, provided by other modules, to represent events within their lifecycles. The handler may return any value, which will be returned by the select() call. When until is set, select loops until any handler returns that value.`,
			[]scriptrt.Param{
				{Name: "scenario", Doc: "A title for the scenario. This is used to disambiguate and identify scenarios in a script."},
				{Name: "cases", Doc: "Mapping from events to a handler for the event."},
				{Name: "id", Doc: "An identifier for the pattern. May be used by downstream consumers to differentiate scenarios.", Optional: true, Default: ""},
				{Name: "until", Doc: "Loop until any handler returns this value. Defaults to None (single-shot).", Optional: true, Default: starlark.None},
			},
			[]scriptrt.Return{
				{Name: "value", Doc: "The final value."},
			},
			func(t *starlark.Thread, scenario string, starmap starlark.IterableMapping, id string, starUntil starlark.Value) (any, error) {
				s, err := scriptrt.SessionFromThread(t)
				if err != nil {
					return nil, err
				}
				ctx, ok := scriptrt.TemporalWorkflowContextFromThread(t)
				if !ok {
					return nil, errors.New("cannot call select from outside temporal workflow")
				}

				conditionals, err := StarConditionals(t, s.Runtime(), starmap)
				if err != nil {
					return nil, err
				}

				scenario, err = StarScenario(t, scenario)
				if err != nil {
					return nil, err
				}

				opts := &Options{Scenario: scenario, ID: id}
				precursor := PrecursorFromThread(t)

				if starUntil == starlark.None {
					return Select(ctx, conditionals, opts).Value(ctx, precursor)
				}

				until, err := scriptrt.FromStarValue(starUntil)
				if err != nil {
					return nil, fmt.Errorf("invalid until value: %w", err)
				}

				for {
					result, err := Select(ctx, conditionals, opts).Value(ctx, precursor)
					if err != nil {
						return nil, err
					}
					if reflect.DeepEqual(result, until) {
						return result, nil
					}
				}
			}),
	}
}

func Select(ctx workflow.Context, conditionals []*Conditional, options *Options) Expression {
	id := options.id()
	scenario := options.Scenario

	return ExpressionFunc(func(ctx workflow.Context, precursor *Precursor) (any, error) {
		if len(conditionals) == 0 {
			// avoid deadlock
			return nil, nil
		}

		selector := workflow.NewSelector(ctx)
		cctx, cancel := workflow.WithCancel(ctx)

		type selectedCondition struct {
			when any
			then Expression
		}
		var selected *selectedCondition

		for _, conditional := range conditionals {
			when, err := SafeExpressionValue(ctx, conditional.When, precursor)
			if err != nil {
				return nil, err
			}
			if source, ok := when.(EventSourceProvider); ok {
				// set up a sink for this event source
				sink := newEventSink(selector, func() {
					selected = &selectedCondition{when: when, then: conditional.Then}
				})

				// collect events
				source.SourceEvents(cctx, precursor, sink)

				// clean up when we're done
				for _, c := range sink.cleanups {
					defer c(ctx)
				}
			} else {
				selector.AddDefault(func() {
					selected = &selectedCondition{when: when, then: conditional.Then}
				})
			}
		}

		// Unblock if the parent context is cancelled (e.g. pool break,
		// outer wait timeout). Without this, selector.Select blocks
		// indefinitely even when the context is done.
		selector.AddReceive(ctx.Done(), func(c workflow.ReceiveChannel, more bool) {})

		// wait for an event to occur
		selector.Select(cctx)
		cancel()

		// Canceled timers are ready too. Do not dispatch their handlers when
		// the parent was canceled; preserve the old behavior during replay.
		if workflow.GetVersion(ctx, "patterns-select-cancellation", workflow.DefaultVersion, 1) != workflow.DefaultVersion {
			if err := ctx.Err(); err != nil {
				return nil, fmt.Errorf("select canceled: %w", err)
			}
		}

		// process the selection
		if selected != nil {
			var metadata *Metadata
			if precursor != nil {
				metadata = precursor.Metadata.Clone()
			} else {
				metadata = &Metadata{}
			}

			// If the winning event source implements EventSourceResultProvider,
			// use its Result() as the precursor value instead of the raw source.
			value := selected.when
			if rp, ok := value.(EventSourceResultProvider); ok {
				resolved, err := rp.Result(ctx)
				if err != nil {
					return nil, err
				}
				value = resolved
			}

			return SafeExpressionValue(ctx, selected.then, &Precursor{
				Scenario: scenario,
				ID:       id,
				Value:    value,
				Metadata: metadata,
			})
		}

		// if selected is nil, then there were either no selections or a cancelation happened.
		if errors.Is(cctx.Err(), workflow.ErrCanceled) {
			return nil, fmt.Errorf("select canceled: %w", cctx.Err())
		}
		return nil, nil
	})
}

type EventSourceProvider interface {
	SourceEvents(ctx workflow.Context, precursor *Precursor, sink *EventSink)
}

// EventSourceResultProvider is an optional interface that lets an event source
// control what Precursor.Value resolves to in patterns.select() handlers.
// Without it, p.value is the raw event source object. With it, p.value is
// whatever Result() returns.
type EventSourceResultProvider interface {
	Result(ctx workflow.Context) (any, error)
}

type EventSink struct {
	selector     workflow.Selector
	onSelectedFn func()
	cleanups     []func(ctx workflow.Context)
}

func newEventSink(selector workflow.Selector, fn func()) *EventSink {
	return &EventSink{
		selector:     selector,
		onSelectedFn: fn,
	}
}

func (s *EventSink) AddReceive(ctx workflow.Context, c workflow.ReceiveChannel, fn func(c workflow.ReceiveChannel, more bool)) {
	s.selector.AddReceive(c, func(c workflow.ReceiveChannel, more bool) {
		// give the event source a chance to read from the channel
		if fn != nil {
			fn(c, more)
		}
		// discard any remaining values
		if c.Len() > 0 {
			c.Receive(ctx, nil)
		}
		if s.onSelectedFn != nil {
			s.onSelectedFn()
		}
	})
}

// AddReceiveNoDiscard is like AddReceive but leaves buffered values on the
// channel. This lets streaming sources drain one value per select iteration.
func (s *EventSink) AddReceiveNoDiscard(_ workflow.Context, c workflow.ReceiveChannel, fn func(c workflow.ReceiveChannel, more bool)) {
	s.selector.AddReceive(c, func(c workflow.ReceiveChannel, more bool) {
		if fn != nil {
			fn(c, more)
		}
		if s.onSelectedFn != nil {
			s.onSelectedFn()
		}
	})
}

func (s *EventSink) AddFuture(ctx workflow.Context, future workflow.Future, fn func(f workflow.Future)) {
	s.selector.AddFuture(future, func(f workflow.Future) {
		// give the event source a chance to read from the future
		if fn != nil {
			fn(f)
		}
		// discard any remaining values
		if f.IsReady() {
			f.Get(ctx, nil)
		}
		if s.onSelectedFn != nil {
			s.onSelectedFn()
		}
	})
}

func (s *EventSink) AddCleanup(fn func(ctx workflow.Context)) {
	s.cleanups = append(s.cleanups, fn)
}
