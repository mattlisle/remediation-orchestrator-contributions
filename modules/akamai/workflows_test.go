// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package akamai

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/neilotoole/slogt"

	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/converter"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/temporalutil"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/worker"
	"github.com/dsx-ai-factory/remediation-orchestrator/third_party/starlark-go/starlark"
)

func workflowModule(env *testsuite.TestWorkflowEnvironment, fn func(context.Context, request) (*result, error)) *module {
	env.RegisterActivityWithOptions(fn, activity.RegisterOptions{Name: "akamai/request_attempt"})
	env.RegisterActivityWithOptions(fn, activity.RegisterOptions{Name: "akamai/upload_attachment"})
	env.RegisterActivityWithOptions(func(ctx context.Context, r request) (*result, error) {
		v, err := fn(ctx, r)
		if err != nil {
			return nil, err
		}
		if err := checkWaitState(r, v); err != nil {
			return nil, err
		}
		return v, nil
	}, activity.RegisterOptions{Name: "akamai/wait_for_state"})
	single := temporalutil.WithActivityRetryPolicy(&temporal.RetryPolicy{MaximumAttempts: 1})
	return &module{
		attempt: temporalutil.NewExecuteActivityFunc[request, result](ModuleName, "request_attempt", nil, temporalutil.DefaultFastTimeout, single),
		upload:  temporalutil.NewExecuteActivityFunc[request, result](ModuleName, "upload_attachment", nil, temporalutil.DefaultSlowTimeout, single),
		wait:    temporalutil.NewExecuteActivityFunc[request, result](ModuleName, "wait_for_state", nil, temporalutil.DefaultFastTimeout),
	}
}

func TestRateLimitRetries(t *testing.T) {
	for _, action := range []string{"get_instance", "reboot_instance", "create_support_ticket"} {
		t.Run(action, func(t *testing.T) {
			env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
			calls := 0
			m := workflowModule(env, func(context.Context, request) (*result, error) {
				calls++
				if action == "get_instance" && calls == 6 {
					return &result{Instance: &Instance{ID: 42}}, nil
				}
				return nil, temporal.NewApplicationErrorWithOptions("rate limited", "RateLimited", temporal.ApplicationErrorOptions{Details: []any{20 * time.Second}, NextRetryDelay: 20 * time.Second})
			})
			var elapsed time.Duration
			env.ExecuteWorkflow(func(ctx workflow.Context) error {
				start := workflow.Now(ctx)
				_, err := m.execute(ctx, request{Action: action, InstanceID: 42, TicketID: 12, Summary: "fault", Description: "evidence"})
				elapsed = workflow.Now(ctx).Sub(start)
				return err
			})
			wantCalls, wantElapsed := 1, time.Duration(0)
			if action == "get_instance" {
				if err := env.GetWorkflowError(); err != nil {
					t.Fatal(err)
				}
				wantCalls, wantElapsed = 6, 100*time.Second
			} else {
				errorType(t, env.GetWorkflowError(), "RateLimited")
			}
			if calls != wantCalls || elapsed != wantElapsed {
				t.Fatalf("calls=%d elapsed=%s", calls, elapsed)
			}
		})
	}
}

func TestReadBackoffAndUncertainMutation(t *testing.T) {
	for _, action := range []string{"get_instance", "reboot_instance"} {
		t.Run(action, func(t *testing.T) {
			env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
			var attempts []time.Time
			m := workflowModule(env, func(ctx context.Context, r request) (*result, error) {
				attempts = append(attempts, env.Now())
				if action == "get_instance" && len(attempts) == 5 {
					return &result{Instance: &Instance{ID: 42}}, nil
				}
				return nil, responseError(503, action != "get_instance", retryDelayForAttempt(ctx, r, "12"))
			})
			env.ExecuteWorkflow(func(ctx workflow.Context) error {
				_, err := m.execute(ctx, request{Action: action, InstanceID: 42})
				return err
			})
			if action == "reboot_instance" {
				errorType(t, env.GetWorkflowError(), "SubmissionUnknown")
				if len(attempts) != 1 {
					t.Fatalf("uncertain write retried %d times", len(attempts))
				}
				return
			}
			if err := env.GetWorkflowError(); err != nil {
				t.Fatal(err)
			}
			if len(attempts) != 5 {
				t.Fatalf("attempts=%d", len(attempts))
			}
			for i, delay := range []time.Duration{12 * time.Second, 12 * time.Second, 16200 * time.Millisecond, 29160 * time.Millisecond} {
				if got := attempts[i+1].Sub(attempts[i]); got != delay {
					t.Errorf("backoff %d = %s, want %s", i, got, delay)
				}
			}
		})
	}
}

func TestWriteTimeoutIsNotRetried(t *testing.T) {
	env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
	calls := 0
	m := workflowModule(env, func(context.Context, request) (*result, error) {
		calls++
		return nil, temporal.NewTimeoutError(enumspb.TIMEOUT_TYPE_START_TO_CLOSE, nil)
	})
	env.ExecuteWorkflow(func(ctx workflow.Context) error {
		_, err := m.execute(ctx, request{Action: "reboot_instance", InstanceID: 42})
		return err
	})
	errorType(t, env.GetWorkflowError(), "SubmissionUnknown")
	if calls != 1 {
		t.Fatalf("write attempted %d times", calls)
	}
}

func TestRecyclePreflight(t *testing.T) {
	for _, mismatch := range []string{"", "node", "cluster", "unknown instance"} {
		t.Run(mismatch, func(t *testing.T) {
			env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
			var actions []string
			m := workflowModule(env, func(_ context.Context, r request) (*result, error) {
				actions = append(actions, r.Action)
				switch r.Action {
				case "get_lke_node":
					id := int64(42)
					if mismatch == "node" {
						id = 43
					}
					node := &LKENode{ID: r.NodeID, InstanceID: &id}
					if mismatch == "unknown instance" {
						node.InstanceID = nil
					}
					return &result{Node: node}, nil
				case "get_instance":
					cid := int64(7)
					if mismatch == "cluster" {
						cid = 8
					}
					return &result{Instance: &Instance{ID: 42, LKEClusterID: &cid}}, nil
				case "recycle_lke_node":
					return &result{Receipt: &SubmissionReceipt{Action: r.Action}}, nil
				}
				return nil, fmt.Errorf("unexpected action %s", r.Action)
			})
			env.ExecuteWorkflow(func(ctx workflow.Context) error {
				_, e := m.recycle(ctx, request{Action: "recycle_lke_node", ClusterID: 7, NodeID: "opaque", InstanceID: 42})
				return e
			})
			if mismatch != "" {
				errorType(t, env.GetWorkflowError(), "ScopeMismatch")
				if actions[len(actions)-1] == "recycle_lke_node" {
					t.Fatal("stale target recycled")
				}
			} else if e := env.GetWorkflowError(); e != nil || strings.Join(actions, ",") != "get_lke_node,get_instance,recycle_lke_node" {
				t.Fatalf("actions %v error %v", actions, e)
			}
		})
	}
}

func TestResolveLKENode(t *testing.T) {
	for _, mode := range []string{"success", "duplicate", "pool moved", "partial page", "wrong cluster", "non LKE", "repeated page", "stable v4"} {
		t.Run(mode, func(t *testing.T) {
			env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
			pages := 0
			m := workflowModule(env, func(_ context.Context, r request) (*result, error) {
				cid := int64(7)
				pid := int64(9)
				switch r.Action {
				case "get_instance":
					v := &Instance{ID: 42, Region: "us-east", LKEClusterID: &cid}
					if mode == "non LKE" {
						v.LKEClusterID = nil
					}
					return &result{Instance: v}, nil
				case "list_lke_node_pools":
					pages++
					items := []LKENodePool{{ID: 9, Nodes: []LKENode{{ID: "opaque", InstanceID: int64ptr(42)}}}}
					if mode == "duplicate" {
						items[0].Nodes = append(items[0].Nodes, LKENode{ID: "other", InstanceID: int64ptr(42)})
					}
					p := &LKENodePoolPage{Items: items, Page: r.Page, Pages: 1, Results: 1}
					if mode == "partial page" {
						p.Issues = []PageIssue{{Index: 1, Reason: "invalid worker"}}
					}
					if mode == "repeated page" {
						p.Pages = 2
						p.Results = 2
					}
					return &result{Pools: p}, nil
				case "get_lke_node_pool":
					return &result{Pool: &LKENodePool{ID: 9, Nodes: []LKENode{{ID: "opaque", InstanceID: int64ptr(42)}}}}, nil
				case "get_lke_node":
					if mode == "pool moved" {
						pid = 10
					}
					poolID := &pid
					if mode == "stable v4" {
						poolID = nil
					}
					return &result{Node: &LKENode{ID: "opaque", InstanceID: int64ptr(42), PoolID: poolID}}, nil
				}
				return nil, fmt.Errorf("unexpected action %s", r.Action)
			})
			env.ExecuteWorkflow(func(ctx workflow.Context) (*LKEWorkerRef, error) {
				var expected *int64
				if mode == "wrong cluster" {
					c := int64(8)
					expected = &c
				}
				return m.resolve(ctx, 42, expected)
			})
			switch mode {
			case "success", "stable v4":
				if e := env.GetWorkflowError(); e != nil {
					t.Fatal(e)
				}
				var ref LKEWorkerRef
				if e := env.GetWorkflowResult(&ref); e != nil {
					t.Fatal(e)
				}
				if ref.InstanceID != 42 || ref.ClusterID != 7 || ref.PoolID != 9 || ref.NodeID != "opaque" || pages != 1 {
					t.Fatalf("mapping=%+v pages=%d", ref, pages)
				}
			case "wrong cluster", "non LKE":
				errorType(t, env.GetWorkflowError(), "ScopeMismatch")
			default:
				errorType(t, env.GetWorkflowError(), "ResolutionUnstable")
			}
		})
	}
}

func TestWaitDeadline(t *testing.T) {
	for _, mode := range []string{"already running", "eventual", "timeout", "not found"} {
		t.Run(mode, func(t *testing.T) {
			env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
			calls := 0
			m := workflowModule(env, func(context.Context, request) (*result, error) {
				calls++
				if mode == "not found" {
					return nil, failure("NotFound", "gone")
				}
				state := "offline"
				if mode == "already running" || mode == "eventual" && calls == 2 {
					state = "running"
				}
				return &result{Instance: &Instance{ID: 42, Status: state}}, nil
			})
			env.ExecuteWorkflow(func(ctx workflow.Context) (*Instance, error) { return m.waitInstance(ctx, 42, "running", "30s", "10s") })
			switch mode {
			case "timeout":
				errorType(t, env.GetWorkflowError(), "WaitTimeout")
			case "not found":
				errorType(t, env.GetWorkflowError(), "NotFound")
			default:
				if e := env.GetWorkflowError(); e != nil {
					t.Fatal(e)
				}
			}
			if mode == "already running" && calls != 1 {
				t.Fatalf("calls=%d", calls)
			}
		})
	}
}

func TestTicketWaitClosed(t *testing.T) {
	for _, tc := range []struct {
		name        string
		statuses    []string
		wantCalls   int
		wantTimeout bool
	}{
		{"already closed", []string{"closed"}, 1, false},
		{"eventually closed", []string{"new", "open", "closed"}, 3, false},
		{"remains open", []string{"open"}, 0, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
			calls := 0
			m := workflowModule(env, func(context.Context, request) (*result, error) {
				status := tc.statuses[min(calls, len(tc.statuses)-1)]
				calls++
				return &result{Ticket: &Ticket{ID: 12, Status: status}}, nil
			})
			env.ExecuteWorkflow(func(ctx workflow.Context) (*Ticket, error) { return m.waitTicketClosed(ctx, 12, "30s", "10s") })
			if tc.wantTimeout {
				errorType(t, env.GetWorkflowError(), "WaitTimeout")
				return
			}
			if err := env.GetWorkflowError(); err != nil {
				t.Fatal(err)
			}
			if calls != tc.wantCalls {
				t.Fatalf("calls = %d, want %d", calls, tc.wantCalls)
			}
			var got Ticket
			if err := env.GetWorkflowResult(&got); err != nil {
				t.Fatal(err)
			}
			if got.Status != "closed" {
				t.Fatalf("status = %q", got.Status)
			}
		})
	}
}

func TestTicketWaitTimeoutPreservesReadError(t *testing.T) {
	env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
	m := workflowModule(env, func(context.Context, request) (*result, error) {
		return nil, temporal.NewApplicationError("provider temporarily unavailable", "ProviderUnavailable")
	})
	env.ExecuteWorkflow(func(ctx workflow.Context) (*Ticket, error) {
		return m.waitTicketClosed(ctx, 12, "30s", "10s")
	})
	err := env.GetWorkflowError()
	errorType(t, err, "WaitTimeout")
	if !strings.Contains(err.Error(), "ProviderUnavailable") {
		t.Fatalf("read failure lost on timeout: %v", err)
	}
}

func TestStarlarkBindings(t *testing.T) {
	m, e := NewModule(&ModuleConfig{Token: "test"}, worker.NewMockWorker())
	if e != nil {
		t.Fatal(e)
	}
	rt := scriptrt.NewRuntimeWithModules(slogt.New(t), scriptrt.NewModules(scriptrt.WithModule(ModuleName, scriptrt.ModuleFunc(m.Doc(), m.ToStarDict, m.StarTypes()...))))
	session, e := rt.LoadScript(&scriptrt.Script{Name: "test.star", Contents: `
def main():
    instance = akamai.get_instance(42)
    receipt = akamai.reboot_instance(42, config_id=17)
    ticket = akamai.create_support_ticket("GPU fault", "details", instance_id=42, severity=2)
    akamai.wait_for_support_ticket_closed(ticket.id, timeout="1m")
    inventory = akamai.list_instances()
    if inventory.complete or len(inventory.issues) != 1 or inventory.issues[0].index != 1 or inventory.items[0].id != 42:
        fail("partial inventory contract lost")
    pools = akamai.list_lke_node_pools(7)
    if not pools.complete or len(pools.issues) != 0:
        fail("complete inventory contract lost")
    node = akamai.get_lke_node(7, "pending-worker")
    return "%s:%s:%s:%s:%s:%s" % (type(instance), instance.lke_cluster_id, instance.id, receipt.instance_id, pools.items[0].nodes[0].instance_id, node.instance_id)

def invalid():
    akamai.get_instance(True)
`})
	if e != nil {
		t.Fatal(e)
	}
	for _, entry := range []string{"main", "invalid"} {
		t.Run(entry, func(t *testing.T) {
			env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
			calls := 0
			active := workflowModule(env, func(_ context.Context, r request) (*result, error) {
				calls++
				switch r.Action {
				case "get_instance":
					return &result{Instance: &Instance{ID: 42}}, nil
				case "reboot_instance":
					if r.ConfigID == nil || *r.ConfigID != 17 {
						return nil, fmt.Errorf("config_id not preserved")
					}
					return &result{Receipt: receipt(r)}, nil
				case "list_instances":
					return &result{Instances: &InstancePage{Items: []Instance{{ID: 42}}, Page: 1, Pages: 1, Results: 2, Issues: []PageIssue{{Index: 1, Reason: "id is missing"}}}}, nil
				case "list_lke_node_pools":
					if r.Page != 1 || r.PageSize != 100 {
						return nil, fmt.Errorf("unexpected page defaults: %+v", r)
					}
					return &result{Pools: &LKENodePoolPage{Items: []LKENodePool{{ID: 9, Nodes: []LKENode{{ID: "worker", InstanceID: int64ptr(42)}}}}, Page: 1, Pages: 1, Results: 1}}, nil
				case "get_lke_node":
					return &result{Node: &LKENode{ID: r.NodeID}}, nil
				case "create_support_ticket", "get_support_ticket":
					var ticket Ticket
					_ = json.Unmarshal([]byte(ticketJSON), &ticket)
					if r.Action == "get_support_ticket" {
						ticket.Status = "closed"
					}
					return &result{Ticket: &ticket}, nil
				}
				return nil, fmt.Errorf("unexpected action")
			})
			*m = *active
			env.ExecuteWorkflow(func(ctx workflow.Context) (string, error) {
				f, err := session.GetGlobal(entry)
				if err != nil {
					return "", err
				}
				v, err := scriptrt.ExecuteFn(ctx, rt, f.(*starlark.Function), nil)
				if err != nil {
					return "", err
				}
				var s string
				if err := v.Get(&s); err != nil {
					return "", err
				}
				return s, nil
			})
			if entry == "invalid" {
				if env.GetWorkflowError() == nil || calls != 0 {
					t.Fatalf("invalid ID reached activity: calls=%d err=%v", calls, env.GetWorkflowError())
				}
				return
			}
			if e := env.GetWorkflowError(); e != nil {
				t.Fatal(e)
			}
			var got string
			if e := env.GetWorkflowResult(&got); e != nil {
				t.Fatal(e)
			}
			if got != "akamai.Instance:None:42:42:42:None" {
				t.Fatalf("Starlark result = %s", got)
			}
		})
	}
	if _, err := scriptrt.GenerateModuleDocs(rt, scriptrt.JSONDocWithLocationGenerator()); err != nil {
		t.Fatalf("module docs: %v", err)
	}
	for name, fn := range m.ToStarDict().Functions() {
		if _, e := fn.Params(rt); e != nil {
			t.Errorf("%s params: %v", name, e)
		}
		if _, e := fn.Returns(rt); e != nil {
			t.Errorf("%s returns: %v", name, e)
		}
	}
}

func int64ptr(v int64) *int64 { return &v }

func TestResolverBounds(t *testing.T) {
	for _, mode := range []string{"pages", "bytes"} {
		t.Run(mode, func(t *testing.T) {
			env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
			pages := 0
			m := workflowModule(env, func(_ context.Context, r request) (*result, error) {
				if r.Action == "get_instance" {
					return &result{Instance: &Instance{ID: 42, Region: "us-east", LKEClusterID: int64ptr(7)}}, nil
				}
				if r.Action != "list_lke_node_pools" {
					return nil, fmt.Errorf("unexpected %s", r.Action)
				}
				pages++
				pool := LKENodePool{ID: r.Page, Nodes: []LKENode{}}
				if mode == "bytes" {
					pool.Nodes = []LKENode{{ID: fmt.Sprintf("other-%d", r.Page), Status: strings.Repeat("x", maxResultBytes-1024)}}
				}
				return &result{Pools: &LKENodePoolPage{Items: []LKENodePool{pool}, Page: r.Page, Pages: 101, Results: 101}}, nil
			})
			env.ExecuteWorkflow(func(ctx workflow.Context) (*LKEWorkerRef, error) { return m.resolve(ctx, 42, nil) })
			switch mode {
			case "pages":
				errorType(t, env.GetWorkflowError(), "ResolutionUnstable")
				if pages != 101 {
					t.Fatalf("completed pages=%d", pages)
				}
			case "bytes":
				errorType(t, env.GetWorkflowError(), "ResponseTooLarge")
				if pages != 9 {
					t.Fatalf("completed pages=%d", pages)
				}
			}
		})
	}
}

func TestBreakfixSurface(t *testing.T) {
	functions := (&module{}).ToStarDict().Functions()
	for _, name := range []string{"get_lke_cluster", "list_lke_clusters", "list_maintenance", "get_lke_node_pool", "migrate_instance", "delete_instance"} {
		if _, ok := functions[name]; ok {
			t.Errorf("%s is outside the v1 breakfix surface", name)
		}
	}
}

func TestAttachmentSingleAttempt(t *testing.T) {
	env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
	calls := 0
	m := workflowModule(env, func(_ context.Context, r request) (*result, error) {
		calls++
		if r.Action != "attach_support_ticket_file" || r.TicketID != 12 || r.File == nil || r.File.Name != "evidence.txt" {
			return nil, fmt.Errorf("upload input not preserved")
		}
		return nil, temporal.NewApplicationError("rate limited", "RateLimited")
	})
	env.ExecuteWorkflow(func(ctx workflow.Context) error {
		_, err := m.execute(ctx, request{Action: "attach_support_ticket_file", TicketID: 12, File: &scriptrt.File{Name: "evidence.txt", FileSource: "test", FileSourceInternalID: "data"}})
		return err
	})
	errorType(t, env.GetWorkflowError(), "RateLimited")
	if calls != 1 {
		t.Fatalf("upload attempts=%d, want 1", calls)
	}
}

func TestUploadActivityTimeouts(t *testing.T) {
	env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
	m := workflowModule(env, func(_ context.Context, r request) (*result, error) { return &result{Receipt: receipt(r)}, nil })
	var got activity.Info
	env.SetOnActivityStartedListener(func(info *activity.Info, _ context.Context, _ converter.EncodedValues) { got = *info })
	env.ExecuteWorkflow(func(ctx workflow.Context) error {
		_, err := m.execute(ctx, request{Action: "attach_support_ticket_file", TicketID: 12, File: &scriptrt.File{Name: "evidence.txt"}})
		return err
	})
	if err := env.GetWorkflowError(); err != nil {
		t.Fatal(err)
	}
	if got.ActivityType.Name != "akamai/upload_attachment" || got.StartToCloseTimeout != temporalutil.DefaultSlowTimeout.StartToClose || got.ScheduleToCloseTimeout != temporalutil.DefaultSlowTimeout.ScheduleToClose {
		t.Fatalf("unexpected upload activity options: %+v", got)
	}
}

func TestReadRetryAfterBeyondTwoMinutes(t *testing.T) {
	env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
	calls := 0
	m := workflowModule(env, func(context.Context, request) (*result, error) {
		calls++
		if calls == 1 {
			return nil, temporal.NewApplicationErrorWithOptions("rate limited", "RateLimited", temporal.ApplicationErrorOptions{NextRetryDelay: 3 * time.Minute})
		}
		return &result{Instance: &Instance{ID: 42}}, nil
	})
	var elapsed time.Duration
	env.ExecuteWorkflow(func(ctx workflow.Context) error {
		start := workflow.Now(ctx)
		_, err := m.execute(ctx, request{Action: "get_instance", InstanceID: 42})
		elapsed = workflow.Now(ctx).Sub(start)
		return err
	})
	if err := env.GetWorkflowError(); err != nil {
		t.Fatal(err)
	}
	if calls != 2 || elapsed != 3*time.Minute {
		t.Fatalf("calls=%d elapsed=%s", calls, elapsed)
	}
}

func TestResolverAllowsCallerBudgetBeyondFiveMinutes(t *testing.T) {
	env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
	instanceReads := 0
	m := workflowModule(env, func(_ context.Context, r request) (*result, error) {
		switch r.Action {
		case "get_instance":
			instanceReads++
			if instanceReads == 1 {
				return nil, temporal.NewApplicationErrorWithOptions("rate limited", "RateLimited", temporal.ApplicationErrorOptions{NextRetryDelay: 6 * time.Minute})
			}
			return &result{Instance: &Instance{ID: 42, Region: "us-east", LKEClusterID: int64ptr(7)}}, nil
		case "list_lke_node_pools":
			return &result{Pools: &LKENodePoolPage{Items: []LKENodePool{{ID: 9, Nodes: []LKENode{{ID: "worker", InstanceID: int64ptr(42)}}}}, Page: 1, Pages: 1, Results: 1}}, nil
		case "get_lke_node":
			return &result{Node: &LKENode{ID: "worker", InstanceID: int64ptr(42), PoolID: int64ptr(9)}}, nil
		case "get_lke_node_pool":
			return &result{Pool: &LKENodePool{ID: 9, Nodes: []LKENode{{ID: "worker", InstanceID: int64ptr(42)}}}}, nil
		default:
			return nil, fmt.Errorf("unexpected action %s", r.Action)
		}
	})
	var elapsed time.Duration
	env.ExecuteWorkflow(func(ctx workflow.Context) (*LKEWorkerRef, error) {
		start := workflow.Now(ctx)
		ref, err := m.resolve(ctx, 42, nil)
		elapsed = workflow.Now(ctx).Sub(start)
		return ref, err
	})
	if err := env.GetWorkflowError(); err != nil {
		t.Fatal(err)
	}
	if elapsed <= 5*time.Minute {
		t.Fatalf("resolution finished too early: %s", elapsed)
	}
}
