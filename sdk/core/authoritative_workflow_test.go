// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package core

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/google/uuid"
	"github.com/neilotoole/slogt"
	"go.temporal.io/api/serviceerror"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/store/mockstore"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/temporalutil"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenant"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/worker"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/workflowexec"
	"github.com/dsx-ai-factory/remediation-orchestrator/third_party/starlark-go/starlark"
)

func TestAuthoritativeWorkflowIDAndPinnedRevision(t *testing.T) {
	rt := scriptrt.NewRuntimeWithModules(slogt.New(t), scriptrt.NewModules(
		scriptrt.WithBuiltin(scriptrt.ModuleFunc("Registration", func() scriptrt.StarDict {
			return scriptrt.StarDict{"register_workflow": scriptrt.MakeStarFn("Register", []scriptrt.Param{
				{Name: "fn", Doc: "Workflow function."}, {Name: "id_fn", Doc: "Workflow identity function."},
			}, nil, func(t *starlark.Thread, fn, idFn *starlark.Function) error {
				session, err := scriptrt.SessionFromThread(t)
				if err != nil {
					return err
				}
				_, err = session.RegisterWorkflow(fn, idFn, nil, nil, nil, 0, nil)
				return err
			})}
		}))))
	original := scriptrt.Script{ID: uuid.New(), Name: "repair.star", Contents: `
def repair():
    pass

def identity():
    return "script-owned-id"

register_workflow(repair, identity)
`}
	store := mockstore.NewMockStore(mockstore.MockStoreData{Scripts: []scriptrt.Script{original}})
	tc := &fakeTemporalClient{describeErr: serviceerror.NewNotFound("not started"), executeErr: errors.New("start reached")}
	ctx := temporalutil.WithTemporalRuntimeContext(t.Context(), temporalutil.TemporalRuntimeContext{Client: tc, TaskQueue: ScriptWorkflowName})
	m := NewMinimal(ctx, store, rt, worker.NewMockWorker(), workflowexec.NewTenantExecutor(workflowexec.ModeSingle))
	for _, authoritative := range []bool{false, true} {
		prepared, err := m.prepareWorkflowExecutionFromScript(context.Background(), &original, "repair", "controller-id", nil, tenant.ConfigRef{}, authoritative)
		if err != nil {
			t.Fatal(err)
		}
		want := "script-owned-id"
		if authoritative {
			want = "controller-id"
		}
		if prepared.workflowID != want {
			t.Fatalf("authoritative=%v id=%q want=%q", authoritative, prepared.workflowID, want)
		}
	}
	if _, err := m.prepareWorkflowExecutionFromScript(t.Context(), &original, "repair", "", nil, tenant.ConfigRef{}, true); err == nil || !strings.Contains(err.Error(), "must not be empty") {
		t.Fatalf("empty authoritative ID error=%v", err)
	}
	if _, err := store.AddNewScript(ctx, original.Name, "def different_workflow(): pass\n", "test"); err != nil {
		t.Fatal(err)
	}
	_, err := m.ExecuteWorkflow(ctx, WorkflowExecutionRequest{ScriptName: original.Name, ScriptID: &original.ID, WorkflowName: "repair", WorkflowID: "controller-id", Options: []ExecuteWorkflowOption{WithAuthoritativeWorkflowID()}})
	if !errors.Is(err, tc.executeErr) || tc.executeCalls != 1 || tc.startOptions.ID != "controller-id" {
		t.Fatalf("pinned authoritative launch: calls=%d id=%q error=%v", tc.executeCalls, tc.startOptions.ID, err)
	}
}
