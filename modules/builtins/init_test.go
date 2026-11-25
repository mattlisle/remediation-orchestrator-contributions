// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package builtins

import (
	"testing"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/worker"
)

type fakeClusterIDModule struct{ id string }

func (fakeClusterIDModule) Doc() string { return "fake slurm" }

func (fakeClusterIDModule) ToStarDict() scriptrt.StarDict {
	return nil
}

func (f fakeClusterIDModule) GetClusterID() string { return f.id }

func slurmSpec(load func(*modules.Loader) (modules.ModuleFeatures, error)) modules.ModuleSpec {
	return modules.ModuleSpec{Name: "slurm", Load: load}
}

// The registered constructor takes cluster_id() from slurm when it loads and
// answers "" without it. The absent row guards the nil interface, whose
// method value would panic.
func TestRegisteredConstructorWiresTheClusterID(t *testing.T) {
	t.Parallel()
	r, ok := modules.LookupConstruct("builtins")
	if !ok {
		t.Fatal("builtins did not register a constructor")
	}
	tests := []struct {
		name  string
		slurm modules.ModuleSpec
		want  string
	}{
		{
			name: "slurm loaded",
			slurm: slurmSpec(func(*modules.Loader) (modules.ModuleFeatures, error) {
				return modules.ModuleFeatures{Name: "slurm", Module: fakeClusterIDModule{id: "cluster-a"}}, nil
			}),
			want: "cluster-a",
		},
		{
			name: "slurm absent",
			slurm: slurmSpec(func(*modules.Loader) (modules.ModuleFeatures, error) {
				return modules.ModuleFeatures{}, modules.ErrDependencyNotConfigured
			}),
			want: "",
		},
	}
	for _, tc := range tests {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			mod, err := r.Construct(r.NewConfig(), modules.NewLoader(tc.slurm), modules.Infra{}, worker.NewMockWorker())
			if err != nil {
				t.Fatalf("Construct: %v", err)
			}
			if got := mod.(*Module).GetClusterID(); got != tc.want {
				t.Fatalf("GetClusterID() = %q, want %q", got, tc.want)
			}
		})
	}
}
