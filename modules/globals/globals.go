// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package globals

import (
	"fmt"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/third_party/starlark-go/starlark"
)

type globalsModule struct{}

func NewModule() *globalsModule {
	m := &globalsModule{}
	return m
}

func (m *globalsModule) Doc() string {
	return "Globals module allows setting and getting global variables within a workflow context." +
		" This is useful for storing state that is shared across multiple functions in a workflow which includes the failure & cancel handlers."
}

func (m *globalsModule) ToStarDict() scriptrt.StarDict {
	return scriptrt.StarDict{
		"get": scriptrt.MakeStarFn(
			"Get a global variable from the current workflow context. Returns an empty string if the key does not exist.",
			[]scriptrt.Param{
				{Name: "key", Doc: "The key to get the value for."},
			},
			[]scriptrt.Return{
				{Name: "value", Doc: "The value of the key."},
			},
			getGlobal,
		),
		"set": scriptrt.MakeStarFn(
			"Set a global variable in the current workflow context. Returns the value of the key.",
			[]scriptrt.Param{
				{Name: "key", Doc: "The key to set the value for."},
				{Name: "value", Doc: "The value to set."},
			},
			[]scriptrt.Return{
				{Name: "value", Doc: "The value of the key."},
			},
			setGlobal,
		),
		"unset": scriptrt.MakeStarFn(
			"Unset a global variable in the current workflow context.",
			[]scriptrt.Param{
				{Name: "key", Doc: "The key to unset the value for."},
			},
			[]scriptrt.Return{},
			unsetGlobal,
		),
	}
}

func getGlobal(thread *starlark.Thread, key string) (starlark.Value, error) {
	localStorage, ok := scriptrt.GetThreadLocalStorage(thread)
	if !ok {
		return starlark.None, fmt.Errorf("no thread local storage found in workflow context")
	}

	val := localStorage.GetGlobal(key)
	if val == nil {
		return starlark.String(""), nil
	}

	return val, nil
}

func setGlobal(thread *starlark.Thread, key string, value starlark.Value) (starlark.Value, error) {
	localStorage, ok := scriptrt.GetThreadLocalStorage(thread)
	if !ok {
		return starlark.None, fmt.Errorf("no thread local storage found in workflow context")
	}
	return localStorage.SetGlobal(key, value), nil
}

func unsetGlobal(thread *starlark.Thread, key string) error {
	localStorage, ok := scriptrt.GetThreadLocalStorage(thread)
	if !ok {
		return fmt.Errorf("no thread local storage found in workflow context")
	}
	localStorage.UnsetGlobal(key)
	return nil
}
