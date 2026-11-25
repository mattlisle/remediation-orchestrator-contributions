// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

// Package weakcache caches values for as long as something else holds them.
package weakcache

import (
	"runtime"
	"sync"
	"weak"
)

// Cache maps each key to a value it holds by a weak pointer, so an entry lives
// as long as its value is in use elsewhere. The zero value is ready to use.
type Cache[K comparable, V any] struct {
	mu      sync.Mutex
	entries map[K]weak.Pointer[V]
}

// Get returns the value cached for key, building it on a miss. The build runs
// outside the lock, so two misses at one time can both build; the first stored
// value wins.
func (c *Cache[K, V]) Get(key K, build func() (*V, error)) (*V, error) {
	c.mu.Lock()
	cached := c.entries[key].Value()
	c.mu.Unlock()
	if cached != nil {
		return cached, nil
	}

	value, err := build()
	if err != nil {
		return nil, err
	}

	c.mu.Lock()
	defer c.mu.Unlock()
	if cached := c.entries[key].Value(); cached != nil {
		return cached, nil
	}
	if c.entries == nil {
		c.entries = map[K]weak.Pointer[V]{}
	}
	pointer := weak.Make(value)
	c.entries[key] = pointer
	runtime.AddCleanup(value, c.remove, entry[K, V]{key: key, pointer: pointer})
	return value, nil
}

type entry[K comparable, V any] struct {
	key     K
	pointer weak.Pointer[V]
}

// remove deletes the entry of a collected value, unless a later Get has
// already stored a new value for its key.
func (c *Cache[K, V]) remove(e entry[K, V]) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.entries[e.key] == e.pointer {
		delete(c.entries, e.key)
	}
}
