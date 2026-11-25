// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package cycletracker

import (
	"errors"

	"github.com/dsx-ai-factory/remediation-orchestrator/third_party/starlark-go/starlark"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
)

func NewModule() *cycleTrackerModule {
	return &cycleTrackerModule{}
}

type cycleTrackerModule struct{}

func (em *cycleTrackerModule) Doc() string {
	return "A module for tracking cycles."
}

// countKey holds the count in the session of the caller.
const countKey = "cycletracker.count"

// sessionCount returns the count of the caller's session. Each session has its
// own count, which lives as long as the session.
func sessionCount(t *starlark.Thread) (*int, error) {
	s, err := scriptrt.SessionFromThread(t)
	if err != nil {
		return nil, err
	}
	count, ok := s.GetAny(countKey).(*int)
	if !ok {
		count = new(int)
		s.SetAny(countKey, count)
	}
	return count, nil
}

func (em *cycleTrackerModule) ToStarDict() scriptrt.StarDict {
	return scriptrt.StarDict{
		"increment": scriptrt.MakeStarFn(
			"Increment the count.",
			[]scriptrt.Param{},
			[]scriptrt.Return{},
			func(t *starlark.Thread) error {
				count, err := sessionCount(t)
				if err != nil {
					return err
				}
				*count += 1
				return nil
			},
		),
		"get": scriptrt.MakeStarFn(
			"Get the count.",
			[]scriptrt.Param{},
			[]scriptrt.Return{
				{Name: "count", Doc: "The current count."},
			},
			func(t *starlark.Thread) (int, error) {
				count, err := sessionCount(t)
				if err != nil {
					return 0, err
				}
				return *count, nil
			},
		),
		"fail_if": scriptrt.MakeStarFn(
			"Fail if the count is greater than the given number.",
			[]scriptrt.Param{
				{Name: "num", Doc: "The number to compare the count to."},
			},
			[]scriptrt.Return{},
			func(t *starlark.Thread, num int) error {
				count, err := sessionCount(t)
				if err != nil {
					return err
				}
				if *count > num {
					return errors.New("cycletracker fail_if triggered")
				}
				return nil
			},
		),
		"reset": scriptrt.MakeStarFn(
			"Reset the count.",
			[]scriptrt.Param{},
			[]scriptrt.Return{},
			func(t *starlark.Thread) error {
				count, err := sessionCount(t)
				if err != nil {
					return err
				}
				*count = 0
				return nil
			},
		),
	}
}
