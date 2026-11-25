// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package patterns

import (
	"errors"
	"fmt"
	"iter"

	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/third_party/starlark-go/starlark"
)

// Releasable is an optional interface for event sources that hold a resource
// (like a semaphore token) that should be returned after use. Pool calls
// Release automatically when an item's work completes.
type Releasable interface {
	Release(ctx workflow.Context)
}

type poolResult struct {
	value any
	err   error
}

// PoolIter maps an iterator of items through a concurrency gate, yielding
// results in completion order. Items that implement EventSourceProvider are
// waited on; all other values pass through immediately. Errors from the
// input iterator are forwarded to the output.
//
// When gate is non-nil, pool waits on the gate before pulling each item.
// If the gate implements Releasable, Release is called when each item completes.
// When gate is nil, all items launch immediately (unbounded).
//
// precursor is forwarded to inner Wait calls so metadata propagates through to
// handler scenarios. Pass nil when no outer scenario context exists.
func PoolIter(ctx workflow.Context, scenario string, items iter.Seq2[any, error], gate EventSourceProvider, precursor *Precursor) iter.Seq2[any, error] {
	release := func(ctx workflow.Context) {}
	if gate != nil {
		if r, ok := gate.(Releasable); ok {
			release = func(ctx workflow.Context) { r.Release(ctx) }
		}
	}

	return func(yield func(any, error) bool) {
		results := workflow.NewBufferedChannel(ctx, 100)
		inflight := 0
		exhausted := false

		next, stop := iter.Pull2(items)
		defer stop()

		// All sends into `results` run in a coroutine so fillSlots never blocks
		// when the buffer fills. Without this, an unbounded pool with many
		// pass-through items deadlocks: fillSlots blocks on a full buffer
		// before the main loop can drain.
		fillSlots := func() {
			for !exhausted {
				if gate != nil {
					if _, err := Wait(ctx, scenario+" (acquire)", gate).Value(ctx, precursor); err != nil {
						exhausted = true
						break
					}
				}

				item, itemErr, ok := next()
				if !ok {
					exhausted = true
					release(ctx)
					break
				}

				if source, isSource := item.(EventSourceProvider); isSource {
					workflow.Go(ctx, func(gctx workflow.Context) {
						val, err := Wait(gctx, scenario, source).Value(gctx, precursor)
						release(gctx)
						results.(workflow.SendChannel).Send(gctx, poolResult{value: val, err: err})
					})
				} else {
					release(ctx)
					workflow.Go(ctx, func(gctx workflow.Context) {
						results.(workflow.SendChannel).Send(gctx, poolResult{value: item, err: itemErr})
					})
				}
				inflight++
			}
		}

		fillSlots()

		for inflight > 0 {
			var r poolResult
			results.Receive(ctx, &r)
			inflight--

			if !yield(r.value, r.err) {
				// Drain remaining in-flight results so buffered sends complete
				// and their coroutines exit. Receive returns immediately once
				// ctx is cancelled -- the protected Send in each coroutine
				// handles the cancellation case.
				for inflight > 0 {
					var discard poolResult
					if !results.Receive(ctx, &discard) {
						break
					}
					inflight--
				}
				return
			}

			fillSlots()
		}
	}
}

// StarItems converts a starlark.Iterable + callable into an iter.Seq2[any, error]
// suitable for PoolIter. Each item is passed through fn, and the result is
// converted to a Go value. Errors from fn are carried in the error channel.
func StarItems(thread *starlark.Thread, items starlark.Iterable, fn starlark.Callable) iter.Seq2[any, error] {
	return func(yield func(any, error) bool) {
		it := items.Iterate()
		defer it.Done()
		var item starlark.Value
		for it.Next(&item) {
			result, err := starlark.Call(thread, fn, starlark.Tuple{item}, nil)
			if err != nil {
				if !yield(nil, err) {
					return
				}
				continue
			}
			goVal, err := scriptrt.FromStarValue(result)
			if err != nil {
				if !yield(nil, err) {
					return
				}
				continue
			}
			if !yield(goVal, nil) {
				return
			}
		}
	}
}

// starlarkPoolIterator adapts PoolIter's iter.Seq2 to starlark.Iterator.
type starlarkPoolIterator struct {
	next   func() (any, error, bool)
	stop   func()
	cancel func()
	rt     *scriptrt.Runtime
}

func (it *starlarkPoolIterator) Next(p *starlark.Value) bool {
	val, err, ok := it.next()
	if !ok {
		return false
	}
	if err != nil {
		sv, _ := scriptrt.MakeStarValue("pool error", err.Error()).ToStarValue(it.rt, "pool_error")
		*p = sv
		return true
	}
	sv, convErr := scriptrt.MakeStarValue("pool result", val).ToStarValue(it.rt, "pool_result")
	if convErr != nil {
		return false
	}
	*p = sv
	return true
}

func (it *starlarkPoolIterator) Done() {
	if it.cancel != nil {
		it.cancel()
	}
	if it.stop != nil {
		it.stop()
	}
}

// emptyPoolIterator is returned when a starlarkPool is iterated more than once.
// Pools consume their input iterable, so a second iteration would either
// reprocess work or silently yield partial results depending on the iterable's
// restart semantics. Returning empty on re-iteration makes the single-use
// nature explicit, matching Python generator semantics.
type emptyPoolIterator struct{}

func (e *emptyPoolIterator) Next(_ *starlark.Value) bool { return false }
func (e *emptyPoolIterator) Done()                       {}

// starlarkPool is the Starlark-facing pool iterable. Pools are single-use:
// the input iterable is consumed on first iteration.
type starlarkPool struct {
	scenario  string
	ctx       workflow.Context
	rt        *scriptrt.Runtime
	items     iter.Seq2[any, error]
	gate      EventSourceProvider
	precursor *Precursor
	consumed  bool
}

func (p *starlarkPool) String() string        { return fmt.Sprintf("<pool %q>", p.scenario) }
func (p *starlarkPool) Type() string          { return "pool" }
func (p *starlarkPool) Freeze()               {}
func (p *starlarkPool) Truth() starlark.Bool  { return true }
func (p *starlarkPool) Hash() (uint32, error) { return 0, fmt.Errorf("unhashable type: pool") }

// Iterate implements starlark.Iterable. Subsequent calls after the first
// return an empty iterator -- pools are single-use.
func (p *starlarkPool) Iterate() starlark.Iterator {
	if p.consumed {
		return &emptyPoolIterator{}
	}
	p.consumed = true
	cctx, cancel := workflow.WithCancel(p.ctx)
	seq2 := PoolIter(cctx, p.scenario, p.items, p.gate, p.precursor)
	next, stop := iter.Pull2(seq2)
	return &starlarkPoolIterator{next: next, stop: stop, cancel: cancel, rt: p.rt}
}

func (m *Module) poolAttrs() scriptrt.StarDict {
	return scriptrt.StarDict{
		"pool": scriptrt.MakeStarFn(
			"Map an iterable through a function with bounded concurrency. Returns an iterable that yields results in completion order.",
			[]scriptrt.Param{
				{Name: "scenario", Doc: "A title for the pool scenario, used for identification in logs."},
				{Name: "items", Doc: "An iterable of items to process."},
				{Name: "fn", Doc: "A callable that takes an item and returns an EventSourceProvider (or any value for pass-through)."},
				{Name: "concurrency", Doc: "Max concurrent operations. 0 or omitted = unbounded.", Optional: true, Default: 0},
			},
			[]scriptrt.Return{
				{Name: "pool", Doc: "An iterable that yields results in completion order."},
			},
			func(t *starlark.Thread, scenario string, items starlark.Iterable, fn starlark.Callable, concurrency int) (starlark.Value, error) {
				s, err := scriptrt.SessionFromThread(t)
				if err != nil {
					return nil, err
				}
				ctx, ok := scriptrt.TemporalWorkflowContextFromThread(t)
				if !ok {
					return nil, errors.New("cannot call pool from outside temporal workflow")
				}

				var gate EventSourceProvider
				if concurrency > 0 {
					gate = NewSemaphore(ctx, concurrency)
				}

				return &starlarkPool{
					scenario:  scenario,
					ctx:       ctx,
					rt:        s.Runtime(),
					items:     StarItems(t, items, fn),
					gate:      gate,
					precursor: PrecursorFromThread(t),
				}, nil
			}),
	}
}
