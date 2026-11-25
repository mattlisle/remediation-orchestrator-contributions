// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package example

import (
	"context"
	"fmt"

	"github.com/dsx-ai-factory/remediation-orchestrator/third_party/starlark-go/starlark"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/temporalutil"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/worker"
)

// ModuleConfig is a struct for the module's config.
type ModuleConfig struct {
	SomeField string `toml:"some_field"`
}

// Validate is required to implement the modules.ModuleConfig interface.
func (mc ModuleConfig) Validate() error {
	if mc.SomeField == "" {
		return fmt.Errorf("some_field is required")
	}
	return nil
}

// module is the main struct for the module.
type module struct {
	someActivityFn temporalutil.ExecuteActivityFunc[someActivityArgs, someActivityResult]
}

// NewModule creates and returns a new module.
func NewModule(mc *ModuleConfig, w worker.Worker) (*module, error) {
	m := &module{}

	a := activities{}

	// Register an activity. This is required for all activities created by this module.
	m.someActivityFn = temporalutil.RegisterActivity(w, "example", "some_activity", a.someActivity, temporalutil.DefaultFastTimeout)

	return m, nil
}

// Doc is required to implement the scriptrt.Module interface.
func (m *module) Doc() string {
	return "This is an example module."
}

// StarTypes implements the scriptrt.HasStarTypes interface. This is
// used to register custom Starlark types, which is required for any
// struct created by this module that is used as a return value in
// a Starlark function.
func (m *module) StarTypes() []scriptrt.StarType {
	return []scriptrt.StarType{
		scriptrt.MakeStarType("This is a custom Starlark type.", &customStarStruct{}),
	}
}

// ToStarDict is required to implement the scriptrt.Module interface.
func (m *module) ToStarDict() scriptrt.StarDict {
	return scriptrt.StarDict{
		// execute is a Starlark function.
		"execute": scriptrt.MakeStarFn(
			"This is an example function.",
			[]scriptrt.Param{
				{Name: "param", Doc: "This is a parameter."},
				{Name: "optional_param", Doc: "This is an optional parameter.", Optional: true, Default: ""},
			},
			[]scriptrt.Return{
				{Name: "result", Doc: "This is a return value of the function."},
			},
			func(t *starlark.Thread, param string, optionalParam string) (*customStarStruct, error) {
				s, err := scriptrt.SessionFromThread(t)
				if err != nil {
					return nil, err
				}
				l := s.Logger()
				wctx, ok := scriptrt.TemporalWorkflowContextFromThread(t)
				if !ok {
					return nil, fmt.Errorf("cannot call `execute` outside of a Temporal workflow")
				}

				l.Info(fmt.Sprintf("got param %q and optional param %q", param, optionalParam))

				// Within this Starlark function, we can execute Temporal activities.
				res, err := m.someActivityFn(wctx, someActivityArgs{
					SomeArg:      param,
					SomeOtherArg: optionalParam,
				}).Get(wctx)
				if err != nil {
					return nil, err
				}

				// customStarStruct must be registered in StarTypes().
				return &customStarStruct{
					Something: res.Result,
				}, nil
			},
		),
		"HELLO": scriptrt.MakeStarValue("This is a Starlark string constant.", "hello"),
	}
}

// activities is a struct to hold the module's activities. This is not necessary
// for the module to work but is a good way to organize the code.
type activities struct {
	someActivityFn temporalutil.ExecuteActivityFunc[someActivityArgs, someActivityResult]
}

type (
	someActivityArgs struct {
		SomeArg      string
		SomeOtherArg string
	}
	someActivityResult struct {
		Result string
	}
)

// someActivity is an activity function.
func (a *activities) someActivity(ctx context.Context, args someActivityArgs) (*someActivityResult, error) {
	return &someActivityResult{
		Result: "some result",
	}, nil
}

// customStarStruct is a custom Starlark struct used by the `execute` function.
type customStarStruct struct {
	Something string
}

// Attrs is required to implement the scriptrt.HasAttrs interface.
func (c *customStarStruct) Attrs() scriptrt.StarDict {
	return scriptrt.StarDict{
		"something": scriptrt.MakeStarValue("This is a Starlark attribute of the struct.", c.Something),
	}
}
