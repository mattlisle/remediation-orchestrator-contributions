// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package weakcache

import (
	"errors"
	"runtime"
	"slices"
	"testing"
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
		t.Errorf("second Get built again or returned another value: same value = %v, builds = %d", second == first, builds)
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

	again, err := c.Get("a", func() (*value, error) { return &value{name: "a again"}, nil })
	if err != nil {
		t.Fatal(err)
	}
	if again != a {
		t.Errorf("Get(a) after storing b = %q, want the held value %q", again.name, a.name)
	}
	runtime.KeepAlive(b)
}

func TestFailedBuildIsNotCached(t *testing.T) {
	var c Cache[string, value]
	if _, err := c.Get("a", func() (*value, error) { return nil, errors.New("build failed") }); err == nil {
		t.Fatal("Get returned no error for a failed build")
	}

	builds := 0
	if _, err := c.Get("a", func() (*value, error) {
		builds++
		return &value{name: "a"}, nil
	}); err != nil {
		t.Fatal(err)
	}
	if builds != 1 {
		t.Errorf("builds = %d after a failed build, want 1", builds)
	}
}

func TestConcurrentMissesGetTheFirstStoredValue(t *testing.T) {
	var c Cache[string, value]
	building := make(chan struct{})
	release := make(chan struct{})
	held := make(chan *value)
	go func() {
		v, err := c.Get("a", func() (*value, error) {
			close(building)
			<-release
			return &value{name: "held"}, nil
		})
		if err != nil {
			t.Error(err)
		}
		held <- v
	}()

	<-building
	stored, err := c.Get("a", func() (*value, error) { return &value{name: "stored"}, nil })
	if err != nil {
		t.Fatal(err)
	}
	close(release)
	if got := <-held; got != stored {
		t.Errorf("held build got %v, want the stored value %v", got, stored)
	}
}

func TestStoreDropsCollectedEntries(t *testing.T) {
	var c Cache[string, value]
	if _, err := c.Get("a", func() (*value, error) { return &value{name: "a"}, nil }); err != nil {
		t.Fatal(err)
	}
	for i := 0; c.holds("a"); i++ {
		if i == 10 {
			t.Fatal("value still held after 10 GC cycles")
		}
		runtime.GC()
	}

	b, err := c.Get("b", func() (*value, error) { return &value{name: "b"}, nil })
	if err != nil {
		t.Fatal(err)
	}
	if keys := c.keys(); !slices.Equal(keys, []string{"b"}) {
		t.Errorf("keys = %q after storing b, want only b", keys)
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
	runtime.KeepAlive(b)
}

func (c *Cache[K, V]) holds(key K) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.entries[key].Value() != nil
}

func (c *Cache[K, V]) keys() []K {
	c.mu.Lock()
	defer c.mu.Unlock()
	keys := make([]K, 0, len(c.entries))
	for key := range c.entries {
		keys = append(keys, key)
	}
	return keys
}
