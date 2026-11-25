// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package weakcache

import (
	"runtime"
	"testing"
	"time"
)

type value struct{ name string }

func TestGetReturnsTheHeldValue(t *testing.T) {
	var c Cache[string, value]
	builds := 0
	build := func() (*value, error) {
		builds++
		return &value{name: "a"}, nil
	}

	first, err := c.Get("a", build)
	if err != nil {
		t.Fatal(err)
	}
	second, err := c.Get("a", build)
	if err != nil {
		t.Fatal(err)
	}
	if second != first || builds != 1 {
		t.Errorf("second Get returned the first value: %v, builds = %d; want true, 1", second == first, builds)
	}
	runtime.KeepAlive(first)
}

func TestGetBuildsPerKey(t *testing.T) {
	var c Cache[string, value]
	a, err := c.Get("a", func() (*value, error) { return &value{name: "a"}, nil })
	if err != nil {
		t.Fatal(err)
	}
	b, err := c.Get("b", func() (*value, error) { return &value{name: "b"}, nil })
	if err != nil {
		t.Fatal(err)
	}
	if a == b || a.name != "a" || b.name != "b" {
		t.Errorf("Get(a) = %q, Get(b) = %q; want two values", a.name, b.name)
	}
}

func TestCollectedValueLeavesTheCache(t *testing.T) {
	var c Cache[string, value]
	if _, err := c.Get("a", func() (*value, error) { return &value{name: "a"}, nil }); err != nil {
		t.Fatal(err)
	}

	// The cleanup that removes the entry runs on its own goroutine after a GC.
	deadline := time.Now().Add(10 * time.Second)
	for c.len() != 0 {
		if time.Now().After(deadline) {
			t.Fatal("entry still cached after its value was collected")
		}
		runtime.GC()
		runtime.Gosched()
	}

	builds := 0
	if _, err := c.Get("a", func() (*value, error) {
		builds++
		return &value{name: "a"}, nil
	}); err != nil {
		t.Fatal(err)
	}
	if builds != 1 {
		t.Errorf("builds = %d after the value was collected, want 1", builds)
	}
}

func (c *Cache[K, V]) len() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.entries)
}
