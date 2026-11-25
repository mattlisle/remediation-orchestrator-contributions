// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package patterns

import (
	"fmt"
	"time"

	"github.com/google/uuid"
	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/third_party/starlark-go/starlark"
)

// TimeoutEventSource fires after a specified duration. Use with Select()
// or Wait() to add time-bounded waiting.
type TimeoutEventSource struct {
	duration time.Duration
}

// Timeout creates a TimeoutEventSource that fires after the given duration.
func Timeout(d time.Duration) *TimeoutEventSource {
	return &TimeoutEventSource{duration: d}
}

func (s *TimeoutEventSource) SourceEvents(ctx workflow.Context, _ *Precursor, sink *EventSink) {
	timer := workflow.NewTimer(ctx, s.duration)
	sink.AddFuture(ctx, timer, nil)
}

func (s *TimeoutEventSource) Attrs() scriptrt.StarDict {
	return scriptrt.StarDict{
		"duration": scriptrt.MakeStarValue("The timeout duration.", s.duration.String()),
	}
}

func (s *TimeoutEventSource) Hash() (uint32, error) {
	return starlark.String(fmt.Sprintf("timeout:%s", s.duration)).Hash()
}

// DeadlineEventSource fires at a fixed point in time. The timer is started
// when patterns.deadline() is called, so it is not reset when other branches
// fire between iterations of a patterns.sequence() + patterns.select() loop.
type DeadlineEventSource struct {
	future workflow.Future
	id     string
}

func (s *DeadlineEventSource) SourceEvents(ctx workflow.Context, _ *Precursor, sink *EventSink) {
	sink.AddFuture(ctx, s.future, nil)
}

func (s *DeadlineEventSource) Attrs() scriptrt.StarDict {
	return scriptrt.StarDict{}
}

func (s *DeadlineEventSource) Hash() (uint32, error) {
	return starlark.String(s.id).Hash()
}

func (m *Module) timeoutAttrs() scriptrt.StarDict {
	return scriptrt.StarDict{
		"timeout": scriptrt.MakeStarFn(
			"Create a timeout event source that fires after the given duration. Use with patterns.select() or patterns.wait().",
			[]scriptrt.Param{
				{Name: "duration", Doc: "The duration to wait (e.g. \"30s\", \"5m\", \"24h\")."},
			},
			[]scriptrt.Return{
				{Name: "event_source", Doc: "An event source that fires when the timeout expires."},
			},
			func(t *starlark.Thread, duration string) (*TimeoutEventSource, error) {
				d, err := time.ParseDuration(duration)
				if err != nil {
					return nil, fmt.Errorf("invalid timeout duration %q: %w", duration, err)
				}
				return Timeout(d), nil
			}),
		"deadline": scriptrt.MakeStarFn(
			"Create a deadline event source that fires once, at a fixed duration from now. Unlike patterns.timeout(), the deadline is not reset when other branches fire in a patterns.select() loop — the timer starts when patterns.deadline() is called and is shared across all iterations of a patterns.sequence().",
			[]scriptrt.Param{
				{Name: "expiry", Doc: "Time until the deadline expires (e.g. \"30s\", \"5m\", \"1h\")."},
			},
			[]scriptrt.Return{
				{Name: "event_source", Doc: "An event source that fires once, at the absolute deadline."},
			},
			func(ctx workflow.Context, expiry string) (*DeadlineEventSource, error) {
				d, err := time.ParseDuration(expiry)
				if err != nil {
					return nil, fmt.Errorf("invalid deadline expiry %q: %w", expiry, err)
				}
				var id string
				_ = workflow.SideEffect(ctx, func(workflow.Context) interface{} {
					return uuid.New().String()
				}).Get(&id)
				return &DeadlineEventSource{
					future: workflow.NewTimer(ctx, d),
					id:     fmt.Sprintf("deadline:%s", id),
				}, nil
			}),
	}
}
