// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package akamai

import (
	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/third_party/starlark-go/starlark"
)

func (m *module) ToStarDict() scriptrt.StarDict {
	return scriptrt.StarDict{
		"list_instances": scriptrt.MakeStarFn("Read one page of Linode inventory for a stack-owned registry collector; inspect page issues before publishing.", pageParams, []scriptrt.Return{{Name: "page", Doc: "Instances, pagination metadata, and rejected rows."}},
			func(ctx workflow.Context, pageNumber, pageSize int64) (*InstancePage, error) {
				v, err := m.execute(ctx, request{Action: "list_instances", Page: pageNumber, PageSize: pageSize})
				if err != nil {
					return nil, err
				}
				return v.Instances, nil
			}),
		"get_instance": scriptrt.MakeStarFn("Get instance.", []scriptrt.Param{{Name: "instance_id", Doc: "instance id."}}, []scriptrt.Return{{Name: "result", Doc: "Provider Instance result."}}, func(ctx workflow.Context, instanceID starlark.Value) (*Instance, error) {
			id, err := positiveID(instanceID)
			if err != nil {
				return nil, err
			}
			v, err := m.execute(ctx, request{Action: "get_instance", InstanceID: id})
			if err != nil {
				return nil, err
			}
			return v.Instance, nil
		}),
		"reboot_instance": m.powerFunction("reboot_instance", "Submit a VM reboot; verify a changed boot identity separately."),
		"start_instance":  m.powerFunction("start_instance", "Submit a VM boot; workload readiness must be checked separately."),
		"stop_instance": scriptrt.MakeStarFn("Submit a VM shutdown.", []scriptrt.Param{{Name: "instance_id", Doc: "Positive Linode instance ID."}}, receiptReturn,
			func(ctx workflow.Context, id starlark.Value) (*SubmissionReceipt, error) {
				return m.power(ctx, "stop_instance", id, starlark.None)
			}),
		"recycle_lke_node": scriptrt.MakeStarFn("Recycle LKE node. Erases node local storage; preflight checks are not atomic and do not guarantee different hardware.", []scriptrt.Param{{Name: "cluster_id", Doc: "cluster id."}, {Name: "node_id", Doc: "node id."}, {Name: "expected_instance_id", Doc: "expected instance id."}}, []scriptrt.Return{{Name: "result", Doc: "Provider SubmissionReceipt result."}}, func(ctx workflow.Context, clusterID starlark.Value, nodeID string, expectedInstanceID starlark.Value) (*SubmissionReceipt, error) {
			r := request{Action: "recycle_lke_node"}
			clusterIDValue, err := positiveID(clusterID)
			if err != nil {
				return nil, err
			}
			r.ClusterID = clusterIDValue
			r.NodeID = nodeID
			expectedInstanceIDValue, err := positiveID(expectedInstanceID)
			if err != nil {
				return nil, err
			}
			r.InstanceID = expectedInstanceIDValue
			return m.recycle(ctx, r)
		}),
		"create_support_ticket": scriptrt.MakeStarFn("Create a support ticket; reconcile an uncertain submission before retrying.", []scriptrt.Param{{Name: "summary", Doc: "summary."}, {Name: "description", Doc: "description."}, {Name: "instance_id", Doc: "instance id.", Optional: true, Default: starlark.None}, {Name: "lke_cluster_id", Doc: "lke cluster id.", Optional: true, Default: starlark.None}, {Name: "severity", Doc: "Optional severity from 1 to 4.", Optional: true, Default: starlark.None}}, []scriptrt.Return{{Name: "result", Doc: "Provider Ticket result."}}, func(ctx workflow.Context, summary string, description string, instanceID starlark.Value, lkeClusterID starlark.Value, severity starlark.Value) (*Ticket, error) {
			r := request{Action: "create_support_ticket"}
			r.Summary = summary
			r.Description = description
			instanceIDValue, err := optionalID(instanceID)
			if err != nil {
				return nil, err
			}
			if instanceIDValue != nil {
				r.InstanceID = *instanceIDValue
			}
			lkeClusterIDValue, err := optionalID(lkeClusterID)
			if err != nil {
				return nil, err
			}
			if lkeClusterIDValue != nil {
				r.ClusterID = *lkeClusterIDValue
			}
			severityValue, err := optionalID(severity)
			if err != nil {
				return nil, err
			}
			r.Severity = severityValue
			v, err := m.execute(ctx, r)
			if err != nil {
				return nil, err
			}
			return v.Ticket, nil
		}),
		"attach_support_ticket_file": scriptrt.MakeStarFn("Attach a file to an open support ticket; reconcile an uncertain submission before retrying.", []scriptrt.Param{{Name: "ticket_id", Doc: "Provider ticket ID."}, {Name: "file", Doc: "File reference to attach."}}, receiptReturn, func(ctx workflow.Context, ticketID starlark.Value, file *scriptrt.File) (*SubmissionReceipt, error) {
			id, err := positiveID(ticketID)
			if err != nil {
				return nil, err
			}
			v, err := m.execute(ctx, request{Action: "attach_support_ticket_file", TicketID: id, File: file})
			if err != nil {
				return nil, err
			}
			return v.Receipt, nil
		}),
		"get_support_ticket": scriptrt.MakeStarFn("Get support ticket.", []scriptrt.Param{{Name: "ticket_id", Doc: "ticket id."}}, []scriptrt.Return{{Name: "result", Doc: "Provider Ticket result."}}, func(ctx workflow.Context, ticketID starlark.Value) (*Ticket, error) {
			id, err := positiveID(ticketID)
			if err != nil {
				return nil, err
			}
			v, err := m.execute(ctx, request{Action: "get_support_ticket", TicketID: id})
			if err != nil {
				return nil, err
			}
			return v.Ticket, nil
		}),
		"resolve_lke_node": scriptrt.MakeStarFn("Resolve an instance to exactly one current LKE worker, then recheck its identity.", []scriptrt.Param{{Name: "instance_id", Doc: "Linode instance ID."}, {Name: "cluster_id", Doc: "Expected LKE cluster, when supplied.", Optional: true, Default: starlark.None}}, []scriptrt.Return{{Name: "worker", Doc: "Current LKE worker mapping."}}, func(ctx workflow.Context, id, cluster starlark.Value) (*LKEWorkerRef, error) {
			i, e := positiveID(id)
			if e != nil {
				return nil, e
			}
			c, e := optionalID(cluster)
			if e != nil {
				return nil, e
			}
			return m.resolve(ctx, i, c)
		}),
		"wait_for_instance_state": scriptrt.MakeStarFn("Wait for running or offline. An already matching state is not proof that a reboot completed.", []scriptrt.Param{{Name: "instance_id", Doc: "Instance ID."}, {Name: "state", Doc: "running or offline."}, {Name: "timeout", Doc: "Total wait budget.", Optional: true, Default: "10m"}, {Name: "poll_interval", Doc: "Time between reads.", Optional: true, Default: "15s"}}, []scriptrt.Return{{Name: "instance", Doc: "Matching instance."}}, func(ctx workflow.Context, id starlark.Value, state, timeout, interval string) (*Instance, error) {
			i, e := positiveID(id)
			if e != nil {
				return nil, e
			}
			return m.waitInstance(ctx, i, state, timeout, interval)
		}),
		"list_lke_node_pools": scriptrt.MakeStarFn("Read one page of LKE worker pools for identity joins and replacement observation.", append([]scriptrt.Param{{Name: "cluster_id", Doc: "Provider LKE cluster ID."}}, pageParams...), []scriptrt.Return{{Name: "page", Doc: "Pools and provider pagination metadata."}},
			func(ctx workflow.Context, cluster starlark.Value, pageNumber, pageSize int64) (*LKENodePoolPage, error) {
				id, err := positiveID(cluster)
				if err != nil {
					return nil, err
				}
				v, err := m.execute(ctx, request{Action: "list_lke_node_pools", ClusterID: id, Page: pageNumber, PageSize: pageSize})
				if err != nil {
					return nil, err
				}
				return v.Pools, nil
			}),
		"get_lke_node": scriptrt.MakeStarFn("Read a current LKE worker, including an allocation with no instance yet.", []scriptrt.Param{{Name: "cluster_id", Doc: "Provider LKE cluster ID."}, {Name: "node_id", Doc: "Opaque provider worker ID."}}, []scriptrt.Return{{Name: "node", Doc: "Current provider worker."}},
			func(ctx workflow.Context, cluster starlark.Value, node string) (*LKENode, error) {
				id, err := positiveID(cluster)
				if err != nil {
					return nil, err
				}
				v, err := m.execute(ctx, request{Action: "get_lke_node", ClusterID: id, NodeID: node})
				if err != nil {
					return nil, err
				}
				return v.Node, nil
			}),
		"wait_for_support_ticket_closed": scriptrt.MakeStarFn("Wait for a support ticket to close; the result contains only ID and status. Closure does not establish node health.", []scriptrt.Param{{Name: "ticket_id", Doc: "Provider ticket ID."}, {Name: "timeout", Doc: "Total wait budget.", Optional: true, Default: "168h"}, {Name: "poll_interval", Doc: "Time between reads.", Optional: true, Default: "5m"}}, []scriptrt.Return{{Name: "ticket", Doc: "Closed ticket."}}, func(ctx workflow.Context, ticketID starlark.Value, timeout, interval string) (*Ticket, error) {
			id, err := positiveID(ticketID)
			if err != nil {
				return nil, err
			}
			return m.waitTicketClosed(ctx, id, timeout, interval)
		}),
	}
}

func (*module) StarTypes() []scriptrt.StarType {
	return []scriptrt.StarType{
		scriptrt.MakeStarTypeWithName("Rejected inventory row.", &PageIssue{}, ModuleName+".PageIssue"),
		scriptrt.MakeStarTypeWithName("One page of Linode inventory.", &InstancePage{}, ModuleName+".InstancePage"),
		scriptrt.MakeStarTypeWithName("Current managed worker.", &LKENode{}, ModuleName+".LKENode"),
		scriptrt.MakeStarTypeWithName("Managed worker pool.", &LKENodePool{}, ModuleName+".LKENodePool"),
		scriptrt.MakeStarTypeWithName("One page of managed worker pools.", &LKENodePoolPage{}, ModuleName+".LKENodePoolPage"),
		scriptrt.MakeStarTypeWithName("A Linode VM.", &Instance{}, ModuleName+".Instance"),
		scriptrt.MakeStarTypeWithName("Verified LKE worker identity.", &LKEWorkerRef{}, ModuleName+".LKEWorkerRef"),
		scriptrt.MakeStarTypeWithName("Support ticket entity.", &Entity{}, ModuleName+".Entity"),
		scriptrt.MakeStarTypeWithName("Provider support ticket.", &Ticket{}, ModuleName+".Ticket"),
		scriptrt.MakeStarTypeWithName("Submission acknowledgement, not completion.", &SubmissionReceipt{}, ModuleName+".SubmissionReceipt"),
	}
}

func positiveID(v starlark.Value) (int64, error) {
	n, ok := v.(starlark.Int)
	if !ok {
		return 0, invalid("ID must be a positive integer")
	}
	id, ok := n.Int64()
	if !ok || id <= 0 {
		return 0, invalid("ID must fit a positive signed 64-bit integer")
	}
	return id, nil
}

func optionalID(v starlark.Value) (*int64, error) {
	if v == nil || v == starlark.None {
		return nil, nil
	}
	n, e := positiveID(v)
	return &n, e
}

var (
	pageParams = []scriptrt.Param{
		{Name: "page", Doc: "Positive page number.", Optional: true, Default: int64(1)},
		{Name: "page_size", Doc: "Items per page, 25..500.", Optional: true, Default: int64(100)},
	}
	receiptReturn = []scriptrt.Return{{Name: "receipt", Doc: "Submission acknowledgement; not completion."}}
)

func (m *module) powerFunction(action, doc string) scriptrt.StarValue {
	return scriptrt.MakeStarFn(doc, []scriptrt.Param{
		{Name: "instance_id", Doc: "Positive Linode instance ID."},
		{Name: "config_id", Doc: "Optional boot configuration ID.", Optional: true, Default: starlark.None},
	}, receiptReturn, func(ctx workflow.Context, id, config starlark.Value) (*SubmissionReceipt, error) {
		return m.power(ctx, action, id, config)
	})
}

func (m *module) power(ctx workflow.Context, action string, id, config starlark.Value) (*SubmissionReceipt, error) {
	instanceID, err := positiveID(id)
	if err != nil {
		return nil, err
	}
	configID, err := optionalID(config)
	if err != nil {
		return nil, err
	}
	v, err := m.execute(ctx, request{Action: action, InstanceID: instanceID, ConfigID: configID})
	if err != nil {
		return nil, err
	}
	return v.Receipt, nil
}
