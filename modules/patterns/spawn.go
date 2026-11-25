// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package patterns

import (
	"fmt"

	"github.com/google/uuid"
	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/third_party/starlark-go/starlark"
)

type asyncResult struct {
	Value any
	Err   error
}

// SpawnEventSource runs a function asynchronously in a Temporal coroutine.
// Use with Select() or Wait() to collect the result.
type SpawnEventSource struct {
	id     string
	fn     func(workflow.Context) (any, error)
	result any
	err    error
}

// Spawn creates a SpawnEventSource that runs fn in a Temporal coroutine.
// The id must be unique within the workflow (use workflow.SideEffect + uuid for determinism).
func Spawn(id string, fn func(workflow.Context) (any, error)) *SpawnEventSource {
	return &SpawnEventSource{id: id, fn: fn}
}

func (s *SpawnEventSource) SourceEvents(ctx workflow.Context, _ *Precursor, sink *EventSink) {
	ch := workflow.NewBufferedChannel(ctx, 1)

	workflow.Go(ctx, func(gctx workflow.Context) {
		result, err := s.fn(gctx)
		ch.Send(gctx, asyncResult{Value: result, Err: err})
	})

	sink.AddReceive(ctx, ch, func(c workflow.ReceiveChannel, more bool) {
		var r asyncResult
		c.Receive(ctx, &r)
		s.result = r.Value
		s.err = r.Err
	})
}

// Result implements EventSourceResultProvider so that p.value in handlers
// resolves to the function's return value rather than the event source object.
func (s *SpawnEventSource) Result(_ workflow.Context) (any, error) {
	if s.err != nil {
		return nil, s.err
	}
	return s.result, nil
}

func (s *SpawnEventSource) Attrs() scriptrt.StarDict {
	return scriptrt.StarDict{
		"id": scriptrt.MakeStarValue("The unique identifier for this spawn.", s.id),
	}
}

func (s *SpawnEventSource) Hash() (uint32, error) {
	return starlark.String(s.id).Hash()
}

// spawnAttrs provides the Starlark binding for patterns.spawn().
// The Starlark version clones the thread so each coroutine gets its own
// workflow.Context (Temporal forbids sharing contexts across coroutines).
func (m *Module) spawnAttrs() scriptrt.StarDict {
	return scriptrt.StarDict{
		"spawn": scriptrt.MakeStarFn(
			"Launch a function asynchronously in a Temporal coroutine. Returns an event source that fires when the function completes. Use with patterns.select() or patterns.wait() to collect the result.",
			[]scriptrt.Param{
				{Name: "fn", Doc: "A callable (typically a lambda) to execute asynchronously. The function may call activities, read from Jira, etc."},
			},
			[]scriptrt.Return{
				{Name: "event_source", Doc: "An event source that fires when the function completes. p.value in handlers is the function's return value."},
			},
			func(t *starlark.Thread, fn any) (*SpawnEventSource, error) {
				s, err := scriptrt.SessionFromThread(t)
				if err != nil {
					return nil, err
				}
				ctx, ok := scriptrt.TemporalWorkflowContextFromThread(t)
				if !ok {
					return nil, fmt.Errorf("spawn must be called within a temporal context")
				}
				callable, ok := fn.(starlark.Callable)
				if !ok {
					return nil, fmt.Errorf("spawn requires a callable, got %T", fn)
				}

				var id string
				_ = workflow.SideEffect(ctx, func(workflow.Context) interface{} {
					return uuid.New().String()
				}).Get(&id)

				rt := s.Runtime()
				return Spawn(fmt.Sprintf("spawn:%s", id), func(gctx workflow.Context) (any, error) {
					// Clone the thread so this coroutine has its own workflow.Context.
					// Temporal forbids sharing a context across coroutines.
					ct := t.Clone()
					scriptrt.WithTemporalThreadModifier(gctx)(ct)

					args, err := scriptrt.MakeTuple(rt, []any{&Precursor{}})
					if err != nil {
						return nil, fmt.Errorf("spawn: failed to make args: %w", err)
					}
					v, err := starlark.Call(ct, callable, args, nil)
					if err != nil {
						return nil, err
					}
					return scriptrt.FromStarValue(v)
				}), nil
			}),
	}
}
