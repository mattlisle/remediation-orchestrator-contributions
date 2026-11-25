// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

// Package weakcache caches values for as long as something else holds them.
package weakcache

import (
	"maps"
	"sync"
	"weak"
)

// Cache maps each key to a value it holds by a weak pointer, so the cache never
// keeps a value alive. The zero value is ready to use.
type Cache[K comparable, V any] struct {
	mu      sync.Mutex
	entries map[K]weak.Pointer[V]
}

// Get returns the value cached for key, building it on a miss. The build runs
// outside the lock, so two misses at one time can both build; the first stored
// value wins. Storing a value also drops the entries whose values were
// collected.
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
	maps.DeleteFunc(c.entries, func(_ K, p weak.Pointer[V]) bool { return p.Value() == nil })
	c.entries[key] = weak.Make(value)
	return value, nil
}
