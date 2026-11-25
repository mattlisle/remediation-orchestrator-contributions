// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package ocisr

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/neilotoole/slogt"
	"github.com/oracle/oci-go-sdk/v65/cims"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/signalstore"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/temporalutil"
)

func TestClosedIncidentStopsSubscriptionWhileWorkflowRemainsOpen(t *testing.T) {
	for _, version := range []workflow.Version{workflow.DefaultVersion, 1} {
		t.Run(fmt.Sprint(version), func(t *testing.T) {
			env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
			env.OnGetVersion("ocisr-stop-closed-incident-events", workflow.DefaultVersion, 1).Return(version)
			created, removed := 0, 0
			env.RegisterActivityWithOptions(func(context.Context, signalstore.CreatePollerSignalArgs) (*signalstore.CreateSignalResult, error) {
				created++
				return &signalstore.CreateSignalResult{SignalName: fmt.Sprintf("incident-%d", created)}, nil
			}, activity.RegisterOptions{Name: "test/create"})
			env.RegisterActivityWithOptions(func(context.Context, signalstore.RemoveSignalArgs) (*signalstore.RemoveSignalResult, error) {
				removed++
				return &signalstore.RemoveSignalResult{}, nil
			}, activity.RegisterOptions{Name: "test/remove"})
			key, updated := "synthetic-incident", 1
			request := &supportRequest{
				incident:         cims.Incident{Key: &key, Ticket: &cims.Ticket{TimeUpdated: &updated}},
				createSrSignalFn: signalstore.CreatePollerSignalFunc(temporalutil.NewExecuteActivityFunc[signalstore.CreatePollerSignalArgs, signalstore.CreateSignalResult]("test", "create", nil, temporalutil.DefaultFastTimeout)),
				removeSrSignalFn: signalstore.RemovePollerSignalFunc(temporalutil.NewExecuteActivityFunc[signalstore.RemoveSignalArgs, signalstore.RemoveSignalResult]("test", "remove", nil, temporalutil.DefaultFastTimeout)),
			}
			request.rt = scriptrt.NewRuntimeWithModules(slogt.New(t), scriptrt.NewModules(scriptrt.WithModule("incident", scriptrt.ModuleFunc("incident", func() scriptrt.StarDict {
				return scriptrt.StarDict{"request": scriptrt.MakeStarValue("Synthetic support request.", request)}
			}, (&Module{}).StarTypes()...))))
			session, err := request.rt.LoadScript(&scriptrt.Script{Name: "incident.star", Contents: `
def changed(previous_state, current_state):
    """Validate an incident notification.

    Args:
        previous_state: incident.IncidentState, previous state.
        current_state: incident.IncidentState, current state.
    """
    if previous_state.lifecycle_state != "ACTIVE" or current_state.lifecycle_state != "CLOSED":
        fail("incorrect incident transition")
    if current_state.time_updated <= previous_state.time_updated:
        fail("incident timestamp did not advance")
def main():
    incident.request.subscribe_to_incident_events(changed)
`})
			if err != nil {
				t.Fatal(err)
			}
			main, err := session.GetGlobal("main")
			if err != nil {
				t.Fatal(err)
			}
			closedAt := 2
			env.RegisterDelayedCallback(func() {
				env.SignalWorkflow("incident-1", incidentChangeEvent{
					PreviousState: incidentState{LifecycleState: cims.LifecycleStateActive, TimeUpdated: &updated},
					CurrentState:  incidentState{LifecycleState: cims.LifecycleStateClosed, TimeUpdated: &closedAt},
				})
			}, time.Second)
			env.RegisterDelayedCallback(func() {
				wantCreated, wantRemoved := 1, 1
				if version == workflow.DefaultVersion {
					wantCreated, wantRemoved = 2, 2
				}
				if created != wantCreated || removed != wantRemoved {
					t.Errorf("before workflow completion: creates/removes = %d/%d, want %d/%d", created, removed, wantCreated, wantRemoved)
				}
				if len(request.onIncidentEventErrors) != 0 {
					t.Errorf("callback errors: %v", request.onIncidentEventErrors)
				}
				env.SignalWorkflow("finish", nil)
			}, 2*time.Second)
			env.ExecuteWorkflow(func(ctx workflow.Context) error {
				if _, err := session.Execute(main, &scriptrt.Args{}, scriptrt.WithTemporalThreadModifier(ctx)); err != nil {
					return err
				}
				workflow.GetSignalChannel(ctx, "finish").Receive(ctx, nil)
				return nil
			})
			if err := env.GetWorkflowError(); err != nil {
				t.Fatal(err)
			}
		})
	}
}
