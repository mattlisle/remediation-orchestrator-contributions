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

// Semaphore is a bounded concurrency token. Acquire a token by using
// the semaphore as an EventSourceProvider in Wait or Select. Release
// a token by calling Release.
type Semaphore struct {
	id       string
	capacity int
	ch       workflow.Channel
}

// NewSemaphore creates a semaphore with the given capacity. The channel is
// created and pre-filled with tokens immediately. Requires a workflow.Context
// so the underlying channel ties to the workflow's determinism.
func NewSemaphore(ctx workflow.Context, capacity int) *Semaphore {
	s := &Semaphore{
		capacity: capacity,
		ch:       workflow.NewBufferedChannel(ctx, capacity),
	}
	for i := 0; i < capacity; i++ {
		s.ch.Send(ctx, struct{}{})
	}
	return s
}

// SourceEvents implements EventSourceProvider. Fires when a token is available.
func (s *Semaphore) SourceEvents(ctx workflow.Context, _ *Precursor, sink *EventSink) {
	sink.AddReceive(ctx, s.ch, nil)
}

// Release returns a token to the semaphore.
func (s *Semaphore) Release(ctx workflow.Context) {
	s.ch.Send(ctx, struct{}{})
}

// Result implements EventSourceResultProvider. Acquiring a token has no
// data value -- the caller proceeds after wait returns.
func (s *Semaphore) Result(_ workflow.Context) (any, error) {
	return nil, nil
}

func (s *Semaphore) Attrs() scriptrt.StarDict {
	return scriptrt.StarDict{
		"capacity": scriptrt.MakeStarValue("The semaphore capacity.", s.capacity),
		"release": scriptrt.MakeStarFn(
			"Return a token to the semaphore.",
			nil,
			[]scriptrt.Return{},
			func(t *starlark.Thread) error {
				ctx, ok := scriptrt.TemporalWorkflowContextFromThread(t)
				if !ok {
					return fmt.Errorf("release must be called within a temporal context")
				}
				s.Release(ctx)
				return nil
			}),
	}
}

func (s *Semaphore) Hash() (uint32, error) {
	return starlark.String(s.id).Hash()
}

func (m *Module) semaphoreAttrs() scriptrt.StarDict {
	return scriptrt.StarDict{
		"semaphore": scriptrt.MakeStarFn(
			"Create a bounded concurrency semaphore. Use with patterns.wait() or patterns.select() to acquire a token, and call release() to return it.",
			[]scriptrt.Param{
				{Name: "capacity", Doc: "The maximum number of concurrent tokens."},
			},
			[]scriptrt.Return{
				{Name: "semaphore", Doc: "A semaphore that can be used as an event source."},
			},
			func(t *starlark.Thread, capacity int) (*Semaphore, error) {
				ctx, ok := scriptrt.TemporalWorkflowContextFromThread(t)
				if !ok {
					return nil, fmt.Errorf("semaphore must be called within a temporal context")
				}
				if capacity <= 0 {
					return nil, fmt.Errorf("semaphore capacity must be positive, got %d", capacity)
				}
				var id string
				_ = workflow.SideEffect(ctx, func(workflow.Context) interface{} {
					return uuid.New().String()
				}).Get(&id)
				sem := NewSemaphore(ctx, capacity)
				sem.id = fmt.Sprintf("semaphore:%s", id)
				return sem, nil
			}),
	}
}
