// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package scriptrt

import (
	"maps"
	"slices"
)

// Module is a set of Starlark values that a Runtime builds once and shares
// across all of its sessions. A built-in that needs the session or its logger
// takes it at call time with SessionFromThread.
type Module interface {
	Doc() string
	ToStarDict() StarDict
}

type HasStarTypes interface {
	StarTypes() []StarType
}

type Modules struct {
	namedModules   map[string]Module
	builtinModules []Module
}

type ModuleOptions func(m *Modules)

func WithModule(moduleName string, module Module) ModuleOptions {
	return func(m *Modules) {
		m.namedModules[moduleName] = module
	}
}

func WithBuiltin(module Module) ModuleOptions {
	return func(m *Modules) {
		m.builtinModules = append(m.builtinModules, module)
	}
}

func NewModules(moduleOptions ...ModuleOptions) *Modules {
	m := &Modules{
		namedModules:   map[string]Module{},
		builtinModules: []Module{},
	}
	for _, mo := range moduleOptions {
		mo(m)
	}

	return m
}

func (m *Modules) ModuleNames() []string {
	return slices.Collect(maps.Keys(m.namedModules))
}

func (m *Modules) ModuleLoaded(moduleName string) bool {
	_, ok := m.namedModules[moduleName]
	return ok
}

// GetModule returns the named module and true if it exists, or nil and false otherwise.
func (m *Modules) GetModule(moduleName string) (Module, bool) {
	mod, ok := m.namedModules[moduleName]
	return mod, ok
}

type moduleFunc struct {
	fn        func() StarDict
	doc       string
	starTypes []StarType
}

func (mf *moduleFunc) Doc() string {
	return mf.doc
}

func (mf *moduleFunc) StarTypes() []StarType {
	return mf.starTypes
}

func (mf *moduleFunc) ToStarDict() StarDict {
	return mf.fn()
}

func ModuleFunc(doc string, fn func() StarDict, starTypes ...StarType) Module {
	return &moduleFunc{fn: fn, doc: doc, starTypes: starTypes}
}
