// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package screentest

import (
	"context"
	"encoding/json"
	"errors"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/neilotoole/slogt"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/screentest/pipeline"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/workflows"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/dbtest"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/temporalutil"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenant"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/tenantcontext"
	"github.com/dsx-ai-factory/remediation-orchestrator/third_party/starlark-go/starlark"
)

type fakeSlackDirectSender struct {
	mu            sync.Mutex
	lookupByEmail map[string]string
	lookupErr     error
	sent          []fakeSlackMessage
	replies       []fakeSlackReply
	sendErr       error
	sendErrByText map[string]error
	replyErr      error
}

type fakeSlackMessage struct {
	message string
	channel string
}

type fakeSlackReply struct {
	message  string
	channel  string
	threadTS string
}

func (f *fakeSlackDirectSender) SendMessageToThreadCtx(_ context.Context, message string, channel string) (string, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	for text, err := range f.sendErrByText {
		if strings.Contains(message, text) {
			return "", err
		}
	}
	if f.sendErr != nil {
		return "", f.sendErr
	}
	f.sent = append(f.sent, fakeSlackMessage{message: message, channel: channel})
	return "thread-1", nil
}

func (f *fakeSlackDirectSender) ReplyToThreadCtx(_ context.Context, message string, channel string, threadTS string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.replyErr != nil {
		return f.replyErr
	}
	f.replies = append(f.replies, fakeSlackReply{message: message, channel: channel, threadTS: threadTS})
	return nil
}

func (f *fakeSlackDirectSender) LookupUserByEmailCtx(_ context.Context, email string) (string, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.lookupErr != nil {
		return "", f.lookupErr
	}
	return f.lookupByEmail[email], nil
}

func TestSendPipelineNotificationStarlarkDispatchesWithoutSlackSender(t *testing.T) {
	testSuite := &testsuite.WorkflowTestSuite{}
	env := testSuite.NewTestWorkflowEnvironment()

	var calls []sendPipelineNotificationArgs
	activityFn := func(_ context.Context, args sendPipelineNotificationArgs) (*sendPipelineNotificationResult, error) {
		calls = append(calls, args)
		if args.Channel != "touchless-channel" {
			return nil, errors.New("unexpected notification channel")
		}
		return &sendPipelineNotificationResult{}, nil
	}

	m := &Module{config: &ModuleConfig{}}
	m.sendPipelineNotificationFn = temporalutil.NewExecuteActivityFunc(
		"screentest",
		"send_pipeline_notification",
		activityFn,
		temporalutil.DefaultFastTimeout,
	)
	env.RegisterActivityWithOptions(activityFn, activity.RegisterOptions{Name: "screentest/send_pipeline_notification"})

	modules := scriptrt.NewModules(
		scriptrt.WithBuiltin(workflows.NewModule(nil)),
		scriptrt.WithModule("screentest", scriptrt.ModuleFunc(
			m.Doc(),
			func() scriptrt.StarDict {
				return m.ToStarDict()
			},
			m.StarTypes()...,
		)),
	)
	rt := scriptrt.NewRuntimeWithModules(slogt.New(t), modules)
	session, err := rt.LoadScript(&scriptrt.Script{Name: "test.star", Contents: `
def main():
    screentest.send_pipeline_notification(
        "touchless-channel",
        "e2e_touchless_pipeline.star",
        "pipeline_main_live",
        123,
        "MNST",
        "screen_test_mnst",
        ["node-1"],
    )
    screentest.send_pipeline_notification(
        "touchless-channel",
        "e2e_touchless_pipeline.star",
        "pipeline_main_live",
        123,
        "SNST",
        "screen_test_snst",
        ["node-2"],
        domain_name = "domain-1",
        rack_name = "rack-1",
    )
`})
	if err != nil {
		t.Fatalf("load script: %v", err)
	}

	env.ExecuteWorkflow(func(ctx workflow.Context) error {
		mainValue, getErr := session.GetGlobal("main")
		if getErr != nil {
			return getErr
		}
		mainFn, ok := mainValue.(*starlark.Function)
		if !ok {
			return errors.New("main is not a Starlark function")
		}
		_, executeErr := scriptrt.ExecuteFn(ctx, rt, mainFn, nil)
		return executeErr
	})

	if err := env.GetWorkflowError(); err != nil {
		t.Fatalf("workflow failed: %v", err)
	}
	if len(calls) != 2 {
		t.Fatalf("notification activity calls = %d, want 2", len(calls))
	}
	if calls[0].DomainName != "" || calls[0].RackName != "" {
		t.Errorf("legacy notification scope = (%q, %q), want empty", calls[0].DomainName, calls[0].RackName)
	}
	if calls[1].DomainName != "domain-1" || calls[1].RackName != "rack-1" {
		t.Errorf("rack notification scope = (%q, %q), want (domain-1, rack-1)", calls[1].DomainName, calls[1].RackName)
	}
}

func TestSendPipelineNotificationsStarlarkDispatchesOneActivity(t *testing.T) {
	testSuite := &testsuite.WorkflowTestSuite{}
	env := testSuite.NewTestWorkflowEnvironment()

	var calls []sendPipelineNotificationsArgs
	activityFn := func(_ context.Context, args sendPipelineNotificationsArgs) (*sendPipelineNotificationsResult, error) {
		calls = append(calls, args)
		return &sendPipelineNotificationsResult{}, nil
	}

	m := &Module{config: &ModuleConfig{}}
	m.sendPipelineNotificationsFn = temporalutil.NewExecuteActivityFunc(
		"screentest",
		"send_pipeline_notifications",
		activityFn,
		temporalutil.DefaultFastTimeout,
	)
	env.RegisterActivityWithOptions(activityFn, activity.RegisterOptions{Name: "screentest/send_pipeline_notifications"})

	modules := scriptrt.NewModules(
		scriptrt.WithBuiltin(workflows.NewModule(nil)),
		scriptrt.WithModule("screentest", scriptrt.ModuleFunc(
			m.Doc(),
			func() scriptrt.StarDict {
				return m.ToStarDict()
			},
			m.StarTypes()...,
		)),
	)
	rt := scriptrt.NewRuntimeWithModules(slogt.New(t), modules)
	session, err := rt.LoadScript(&scriptrt.Script{Name: "test.star", Contents: `
def main():
    screentest.send_pipeline_notifications(
        "touchless-channel",
        "e2e_touchless_pipeline.star",
        "pipeline_main_live",
        123,
        [],
    )
    notifications = [
        screentest.pipeline_notification_args(
            "MNST",
            "screen_test_mnst",
            ["node-1"],
            reason = "failure cap reached",
            notification_key = "failure-cap:MNST:screen_test_mnst:domain-1",
            domain_name = "domain-1",
            rack_name = "rack-1",
        ),
        screentest.pipeline_notification_args(
            "MRST",
            "screen_test_mrst",
            [],
            notification_key = "failure-cap:MRST:screen_test_mrst:domain-1",
        ),
    ]
    if (notifications[0].domain_name, notifications[0].rack_name) != ("domain-1", "rack-1"):
        fail("scope attrs = %s, %s" % (notifications[0].domain_name, notifications[0].rack_name))
    screentest.send_pipeline_notifications(
        "touchless-channel",
        "e2e_touchless_pipeline.star",
        "pipeline_main_live",
        123,
        notifications,
    )
`})
	if err != nil {
		t.Fatalf("load script: %v", err)
	}

	env.ExecuteWorkflow(func(ctx workflow.Context) error {
		mainValue, getErr := session.GetGlobal("main")
		if getErr != nil {
			return getErr
		}
		mainFn, ok := mainValue.(*starlark.Function)
		if !ok {
			return errors.New("main is not a Starlark function")
		}
		_, executeErr := scriptrt.ExecuteFn(ctx, rt, mainFn, nil)
		return executeErr
	})

	if err := env.GetWorkflowError(); err != nil {
		t.Fatalf("workflow failed: %v", err)
	}
	if len(calls) != 1 {
		t.Fatalf("batch notification activity calls = %d, want 1", len(calls))
	}
	got := calls[0]
	if got.Channel != "touchless-channel" || got.ScriptName != "e2e_touchless_pipeline.star" || got.EntrypointName != "pipeline_main_live" || got.PipelineRunID != 123 {
		t.Errorf("batch common args = %+v", got)
	}
	if len(got.Notifications) != 2 {
		t.Fatalf("notifications = %d, want 2", len(got.Notifications))
	}
	if got.Notifications[0].Phase != "MNST" || got.Notifications[0].Reason != "failure cap reached" || len(got.Notifications[0].NodeHostnames) != 1 {
		t.Errorf("first notification = %+v", got.Notifications[0])
	}
	if got.Notifications[0].DomainName != "domain-1" {
		t.Errorf("first notification domain = %q, want domain-1", got.Notifications[0].DomainName)
	}
	if got.Notifications[0].RackName != "rack-1" {
		t.Errorf("first notification rack = %q, want rack-1", got.Notifications[0].RackName)
	}
	if got.Notifications[1].Phase != "MRST" || len(got.Notifications[1].NodeHostnames) != 0 {
		t.Errorf("second notification = %+v", got.Notifications[1])
	}
	if got.Notifications[1].DomainName != "" || got.Notifications[1].RackName != "" {
		t.Errorf("legacy batch notification scope = (%q, %q), want empty", got.Notifications[1].DomainName, got.Notifications[1].RackName)
	}
}

func TestValidatePipelineNotificationScope(t *testing.T) {
	for _, test := range []struct {
		name       string
		domainName string
		rackName   string
		wantError  bool
	}{
		{name: "legacy scope"},
		{name: "domain scope", domainName: "domain-1"},
		{name: "rack scope", domainName: "domain-1", rackName: "rack-1"},
		{name: "rack without domain", rackName: "rack-1", wantError: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			err := validatePipelineNotificationScope(test.domainName, test.rackName)
			if (err != nil) != test.wantError {
				t.Errorf("validatePipelineNotificationScope(%q, %q) error = %v, wantError %t", test.domainName, test.rackName, err, test.wantError)
			}
		})
	}
}

func TestBuildScreenTestNotificationMessage_IncludesCompactHostlist(t *testing.T) {
	hosts := []string{
		"fixture-site-1-01", "fixture-site-1-02", "fixture-site-1-03",
		"fixture-site-1-04", "fixture-site-1-05",
	}
	msg, err := buildScreenTestNotificationMessage(
		t.Context(),
		ScreenTestRunStatusCompleted,
		"screen_test_v2.star", "screen_test_snst_phase",
		5, 5, 0, 0,
		"wf-abc", "https://temporal.example",
		"fixture-cluster", "https://maestro.example",
		"scheduled (screen_test_v2.star)",
		hosts,
		[]string{"snst", "e2e"},
	)
	if err != nil {
		t.Fatal(err)
	}

	wants := []string{
		"*Hosts:* `fixture-site-1-[01-05]`",
		"*Script:* `screen_test_v2.star` / `screen_test_snst_phase`",
		"*Nodes:* 5 total · 5 passed · 0 failed · 0 unknown",
		"FIXTURE-CLUSTER — *COMPLETED*",
		"*Tags:* `snst`, `e2e`",
		"<https://maestro.example/screen-test/status/wf-abc|Maestro>",
	}
	for _, w := range wants {
		if !strings.Contains(msg, w) {
			t.Errorf("expected message to contain %q, got:\n%s", w, msg)
		}
	}
	if strings.Contains(msg, "/screen-test/domains-summary") {
		t.Errorf("expected run notification not to link to the domains summary, got:\n%s", msg)
	}
}

func TestNotificationDomainNameRequiresSingleDomain(t *testing.T) {
	m := &Module{topologyProvider: &mockTopologyProvider{domainNameByHost: map[string]string{
		"fabric001-R01-T01": "fabric001",
		"fabric001-R02-T01": "fabric001",
		"fabric002-R01-T01": "fabric002",
	}}}

	if got := m.notificationDomainName(t.Context(), []string{"fabric001-R01-T01", "fabric001-R02-T01"}); got != "fabric001" {
		t.Fatalf("notification domain = %q, want fabric001", got)
	}
	if got := m.notificationDomainName(t.Context(), []string{"fabric001-R01-T01", "fabric002-R01-T01"}); got != "" {
		t.Fatalf("multi-domain notification domain = %q, want empty", got)
	}
}

func TestBuildPipelineNotificationMessage(t *testing.T) {
	msg, err := buildPipelineNotificationMessage(t.Context(), sendPipelineNotificationArgs{
		Status:         "NEEDS_ACTION",
		ScriptName:     "e2e_touchless_pipeline.star",
		EntrypointName: "main",
		PipelineRunID:  123,
		Phase:          "MNST",
		TestName:       "screen_test_multi_node",
		NodeHostnames:  []string{"fixture-site-1-01", "fixture-site-1-02"},
		Reason:         "MNST failed and needs a decision",
		Action:         "Review the failed result and choose pass/fail/retry.",
		WorkflowID:     "wf-pipeline",
	}, "fixture-cluster", "https://maestro.example", "https://temporal.example", "gpu-rack-b172")
	if err != nil {
		t.Fatal(err)
	}

	wants := []string{
		":warning: FIXTURE-CLUSTER — *NEEDS_ACTION*",
		"*Script:* `e2e_touchless_pipeline.star` / `main`",
		"*Pipeline run:* `123`",
		"*Phase:* `MNST`",
		"*Test:* `screen_test_multi_node`",
		"*Nodes:* 2 affected",
		"*Hosts:* `fixture-site-1-[01-02]`",
		"*Reason:* MNST failed and needs a decision",
		"*Action:* Review the failed result and choose pass/fail/retry.",
		"<https://maestro.example/screen-test/domain/gpu-rack-b172?tab=action-notifications|Maestro Domain Notifications>",
		"<https://temporal.example/workflows/wf-pipeline|Temporal>",
	}
	for _, w := range wants {
		if !strings.Contains(msg, w) {
			t.Errorf("expected message to contain %q, got:\n%s", w, msg)
		}
	}

	msg, err = buildPipelineNotificationMessage(t.Context(), sendPipelineNotificationArgs{
		Status:          "NEEDS_ACTION",
		ScriptName:      "e2e_touchless_pipeline.star",
		EntrypointName:  "pipeline_main",
		PipelineRunID:   123,
		Phase:           "MNST",
		TestName:        "screen_test_multi_node",
		NodeHostnames:   []string{"gpu-rack-b001-T01"},
		Reason:          "MNST failed and needs a decision",
		Action:          "Review the failed result and choose pass/fail/retry.",
		FooterLinkLabel: "Touchless pipeline",
		FooterLinkPath:  "/screen-test/pipeline/touchless",
	}, "local", "https://maestro.example", "", "gpu-rack-b001")
	if err != nil {
		t.Fatal(err)
	}

	for _, w := range []string{
		"<https://maestro.example/screen-test/domain/gpu-rack-b001?tab=action-notifications|Maestro Domain Notifications>",
		"<https://maestro.example/screen-test/pipeline/touchless|Touchless pipeline>",
	} {
		if !strings.Contains(msg, w) {
			t.Fatalf("expected message to contain %q, got:\n%s", w, msg)
		}
	}
}

func TestBuildPipelineNotificationMessagePipelineLinks(t *testing.T) {
	tenantUUID := uuid.NewString()
	ctx := tenantcontext.WithTenantUUIDInContext(t.Context(), tenantUUID)
	for _, registered := range pipeline.RegisteredPipelines() {
		for _, domain := range []string{"", "domain-01"} {
			t.Run(string(registered.ID)+"/"+domain, func(t *testing.T) {
				msg, err := buildPipelineNotificationMessage(ctx, sendPipelineNotificationArgs{
					ScriptName:      registered.Scope.ScriptName,
					EntrypointName:  registered.Scope.EntrypointName,
					FooterLinkPath:  "/screen-test/status/example-run?tab=details#results",
					FooterLinkLabel: "Details",
				}, "", "https://maestro.example", "", domain)
				if err != nil {
					t.Fatal(err)
				}
				want := "/screen-test/domains-summary?pipeline=" + string(registered.ID) + "&tenant=" + tenantUUID + "|Maestro Domains Summary>"
				if domain != "" {
					want = "/screen-test/domain/" + domain + "?pipeline=" + string(registered.ID) + "&tab=action-notifications&tenant=" + tenantUUID + "|Maestro Domain Notifications>"
				}
				if !strings.Contains(msg, want) {
					t.Errorf("message missing pipeline link %q: %s", want, msg)
				}
				if !strings.Contains(msg, "<https://maestro.example/screen-test/status/example-run?tab=details&tenant="+tenantUUID+"#results|Details>") {
					t.Errorf("custom footer link changed: %s", msg)
				}
			})
		}
	}
	for _, scope := range []pipeline.PipelineScope{
		{ScriptName: "other.star", EntrypointName: pipeline.TouchlessPipelineEntrypointName},
		{ScriptName: pipeline.TouchlessPipelineScriptName, EntrypointName: "other"},
		{},
	} {
		link := "https://maestro.example/screen-test/domains-summary"
		got := pipelineNotificationTopologyURL(link, sendPipelineNotificationArgs{ScriptName: scope.ScriptName, EntrypointName: scope.EntrypointName})
		if got != link {
			t.Errorf("unregistered scope %+v unexpectedly changed link to %q", scope, got)
		}
	}
}

func TestNotificationTenantURL(t *testing.T) {
	tenantUUID := uuid.NewString()
	ctx := tenantcontext.WithTenantUUIDInContext(t.Context(), tenantUUID)
	link := "https://maestro.example/screen-test/domain/domain-01?pipeline=touchless-spec-testing&tab=action-notifications&tenant=stale#details"
	got, err := notificationTenantURL(ctx, link)
	if err != nil {
		t.Fatal(err)
	}
	want := "https://maestro.example/screen-test/domain/domain-01?pipeline=touchless-spec-testing&tab=action-notifications&tenant=" + tenantUUID + "#details"
	if got != want {
		t.Errorf("notification link = %q, want %q", got, want)
	}
	for _, invalid := range []string{"https://maestro.example/%invalid", "https://maestro.example/?a=1&b=%zz"} {
		if _, err := notificationTenantURL(ctx, invalid); err == nil {
			t.Errorf("expected invalid URL %q to return an error", invalid)
		}
	}
	for _, explicitTenant := range []string{"", tenant.DefaultTenantUUID.String()} {
		ctx := t.Context()
		if explicitTenant != "" {
			ctx = tenantcontext.WithTenantUUIDInContext(ctx, explicitTenant)
		}
		link := "https://maestro.example/screen-test/domains-summary"
		want := link
		if explicitTenant != "" {
			want += "?tenant=" + explicitTenant
		}
		if got, err := notificationTenantURL(ctx, link); err != nil || got != want {
			t.Errorf("tenant %q: got %q, %v; want %q", explicitTenant, got, err, want)
		}
	}
}

func TestSendPipelineNotificationOmitsInvalidLinks(t *testing.T) {
	db := dbtest.NewMaestroTestDB(t)
	defer db.Close()
	for _, tc := range []struct {
		name, baseURL, footerPath string
	}{
		{"path", "https://maestro.example", "/screen-test/pipeline/50%off"},
		{"query", "https://maestro.example", "/screen-test/pipeline/touchless?a=1&b=%zz"},
		{"base", "https://maestro.example/%invalid", "/screen-test/pipeline/touchless"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			slack := &fakeSlackDirectSender{}
			m := &Module{pool: db, slackDirectSender: slack, logger: slogt.New(t), maestroURL: tc.baseURL, temporalUIBaseURL: "https://temporal.example"}
			args := sendPipelineNotificationArgs{
				Channel: "test-channel", ScriptName: pipeline.TouchlessPipelineScriptName,
				EntrypointName:  pipeline.TouchlessPipelineEntrypointName,
				NotificationKey: "invalid-link-" + tc.name, NodeHostnames: []string{"node-01"},
				Status: "NEEDS_ACTION", Reason: "Review the failed test", WorkflowID: "workflow-01",
				FooterLinkPath: tc.footerPath, FooterLinkLabel: "Custom details",
			}
			for range 2 {
				if err := m.sendPipelineNotification(t.Context(), args); err != nil {
					t.Fatal(err)
				}
			}
			if len(slack.sent) != 1 {
				t.Fatalf("sent %d messages, want 1 after deduplication", len(slack.sent))
			}
			msg := slack.sent[0].message
			for _, want := range []string{"*NEEDS_ACTION*", args.Reason, "<https://temporal.example/workflows/workflow-01|Temporal>"} {
				if !strings.Contains(msg, want) {
					t.Errorf("missing %q in %s", want, msg)
				}
			}
			if strings.Contains(msg, "Custom details") || strings.Contains(msg, "%invalid") {
				t.Errorf("invalid link was included: %s", msg)
			}
			if got := strings.Contains(msg, "Maestro Domains Summary"); got != (tc.name != "base") {
				t.Errorf("summary link present = %t: %s", got, msg)
			}
		})
	}
}

func TestSendPipelineNotification(t *testing.T) {
	slack := &fakeSlackDirectSender{}
	m := &Module{
		slackDirectSender: slack,
		datacenter:        "fixture-cluster",
		maestroURL:        "https://maestro.example",
		temporalUIBaseURL: "https://temporal.example",
		topologyProvider: &mockTopologyProvider{domainNameByHost: map[string]string{
			"fixture-site-1-01": "gpu-rack-b172",
			"fixture-site-1-02": "gpu-rack-b172",
		}},
	}

	tenantUUID := uuid.NewString()
	ctx := tenantcontext.WithTenantUUIDInContext(t.Context(), tenantUUID)
	err := m.sendPipelineNotification(ctx, sendPipelineNotificationArgs{
		Channel:        "touchless-channel",
		Status:         "NEEDS_ACTION",
		ScriptName:     "e2e_touchless_pipeline.star",
		EntrypointName: "main",
		PipelineRunID:  123,
		Phase:          "WLST",
		TestName:       "screen_test_wlst",
		NodeHostnames:  []string{"fixture-site-1-01", "fixture-site-1-02"},
		Reason:         "WLST failed and needs a decision",
		Action:         "Review the failed result and choose pass/fail/retry.",
		WorkflowID:     "wf-pipeline",
	})
	if err != nil {
		t.Fatalf("send pipeline notification: %v", err)
	}

	if len(slack.sent) != 1 {
		t.Fatalf("expected one Slack message, got %d", len(slack.sent))
	}
	if slack.sent[0].channel != "touchless-channel" {
		t.Fatalf("expected touchless channel, got %q", slack.sent[0].channel)
	}
	if !strings.Contains(slack.sent[0].message, "*Phase:* `WLST`") {
		t.Fatalf("expected phase in message, got:\n%s", slack.sent[0].message)
	}
	if !strings.Contains(slack.sent[0].message, "<https://maestro.example/screen-test/domain/gpu-rack-b172?tab=action-notifications&tenant="+tenantUUID+"|Maestro Domain Notifications>") {
		t.Fatalf("expected domain notification link, got:\n%s", slack.sent[0].message)
	}

	if len(slack.replies) != 1 {
		t.Fatalf("expected one Slack reply, got %d", len(slack.replies))
	}
	if slack.replies[0].threadTS != "thread-1" {
		t.Fatalf("expected reply to thread-1, got %q", slack.replies[0].threadTS)
	}
	if !strings.Contains(slack.replies[0].message, "*Affected nodes (2):* `fixture-site-1-[01-02]`") {
		t.Fatalf("expected affected-node detail reply, got:\n%s", slack.replies[0].message)
	}
}

func TestSendPipelineNotificationsContinuesAfterItemFailure(t *testing.T) {
	db := dbtest.NewMaestroTestDB(t)
	defer db.Close()

	slack := &fakeSlackDirectSender{sendErrByText: map[string]error{
		"*Phase:* `MNST`": errors.New("slack unavailable"),
	}}
	m := &Module{
		pool:              db,
		logger:            slogt.New(t),
		slackDirectSender: slack,
	}
	activities := &screentestActivities{module: m}
	args := sendPipelineNotificationsArgs{
		Channel:        "touchless-channel",
		ScriptName:     "e2e_touchless_pipeline.star",
		EntrypointName: "main",
		PipelineRunID:  123,
		WorkflowID:     "wf-pipeline",
		Notifications: []pipelineNotificationArgs{
			{
				Phase:           "MNST",
				TestName:        "screen_test_mnst",
				NodeHostnames:   []string{"node-1"},
				NotificationKey: "failure-cap:MNST:screen_test_mnst:domain-1",
			},
			{
				Phase:           "MRST",
				TestName:        "screen_test_mrst",
				NodeHostnames:   []string{"node-2"},
				NotificationKey: "failure-cap:MRST:screen_test_mrst:domain-1",
				DomainName:      "domain-1",
				RackName:        "rack-1",
			},
		},
	}

	if _, err := activities.sendPipelineNotifications(t.Context(), args); err != nil {
		t.Fatalf("send pipeline notifications: %v", err)
	}
	if len(slack.sent) != 1 {
		t.Fatalf("Slack messages = %d, want 1", len(slack.sent))
	}
	if !strings.Contains(slack.sent[0].message, "*Phase:* `MRST`") {
		t.Errorf("successful notification message = %q", slack.sent[0].message)
	}

	var storedKeys int
	if err := db.QueryRow(t.Context(), `
		SELECT COUNT(*)
		FROM screentest_pipeline_notification_state
		WHERE channel = @channel
			AND script_name = @script_name
			AND entrypoint_name = @entrypoint_name
	`, pgx.NamedArgs{
		"channel":         args.Channel,
		"script_name":     args.ScriptName,
		"entrypoint_name": args.EntrypointName,
	}).Scan(&storedKeys); err != nil {
		t.Fatalf("query notification state: %v", err)
	}
	if storedKeys != 1 {
		t.Errorf("stored notification states = %d, want 1", storedKeys)
	}

	var storedDomainName, storedRackName string
	if err := db.QueryRow(t.Context(), `
		SELECT domain_name, rack_name
		FROM screentest_pipeline_notification_state
		WHERE channel = @channel
			AND script_name = @script_name
			AND entrypoint_name = @entrypoint_name
	`, pgx.NamedArgs{
		"channel":         args.Channel,
		"script_name":     args.ScriptName,
		"entrypoint_name": args.EntrypointName,
	}).Scan(&storedDomainName, &storedRackName); err != nil {
		t.Fatalf("query notification scope: %v", err)
	}
	if storedDomainName != "domain-1" || storedRackName != "rack-1" {
		t.Errorf("stored notification scope = (%q, %q), want (domain-1, rack-1)", storedDomainName, storedRackName)
	}
}

func TestProcessPipelineNotificationsConcurrentlyBoundsConcurrency(t *testing.T) {
	notifications := make([]pipelineNotificationArgs, sendPipelineNotificationsMaxConcurrency+1)
	started := make(chan struct{}, len(notifications))
	release := make(chan struct{})
	done := make(chan struct{})
	var processed atomic.Int32

	go func() {
		processPipelineNotificationsConcurrently(t.Context(), notifications, func(pipelineNotificationArgs) {
			started <- struct{}{}
			<-release
			processed.Add(1)
		})
		close(done)
	}()

	for range sendPipelineNotificationsMaxConcurrency {
		<-started
	}
	select {
	case <-started:
		t.Fatalf("more than %d notifications were processed concurrently", sendPipelineNotificationsMaxConcurrency)
	default:
	}

	close(release)
	<-done
	if got := processed.Load(); got != int32(len(notifications)) {
		t.Fatalf("processed notifications = %d, want %d", got, len(notifications))
	}
}

func TestSendPipelineNotificationDeduplicatesAcrossRuns(t *testing.T) {
	ctx := t.Context()
	db := dbtest.NewMaestroTestDB(t)
	defer db.Close()

	slack := &fakeSlackDirectSender{}
	m := &Module{
		pool:              db,
		slackDirectSender: slack,
		datacenter:        "fixture-cluster",
	}
	args := sendPipelineNotificationArgs{
		Channel:         "touchless-channel",
		Status:          "NEEDS_ACTION",
		ScriptName:      "e2e_touchless_pipeline.star",
		EntrypointName:  "main",
		PipelineRunID:   123,
		Phase:           "WLST",
		TestName:        "screen_test_wlst",
		NodeHostnames:   []string{"node-2", "node-1"},
		Reason:          "retry limit reached",
		Action:          "Review the failed result.",
		NotificationKey: "failure-cap:WLST:screen_test_wlst",
	}

	if err := m.sendPipelineNotification(ctx, args); err != nil {
		t.Fatalf("first notification: %v", err)
	}
	args.PipelineRunID = 124
	args.WorkflowID = "different-workflow"
	args.NodeHostnames = []string{"node-1", "node-2"}
	args.DomainName = "domain-1"
	if err := m.sendPipelineNotification(ctx, args); err != nil {
		t.Fatalf("duplicate notification: %v", err)
	}
	if len(slack.sent) != 1 {
		t.Fatalf("duplicate notification sent %d messages, want 1", len(slack.sent))
	}
	var storedPipelineRunID int64
	var storedDomainName string
	if err := db.QueryRow(ctx, `
		SELECT pipeline_run_id, domain_name
		FROM screentest_pipeline_notification_state
		WHERE channel = @channel
			AND script_name = @script_name
			AND entrypoint_name = @entrypoint_name
			AND notification_key = @notification_key
	`, pgx.NamedArgs{
		"channel":          args.Channel,
		"script_name":      args.ScriptName,
		"entrypoint_name":  args.EntrypointName,
		"notification_key": args.NotificationKey,
	}).Scan(&storedPipelineRunID, &storedDomainName); err != nil {
		t.Fatalf("query duplicate notification state: %v", err)
	}
	if storedPipelineRunID != 124 {
		t.Fatalf("stored pipeline run ID = %d, want 124", storedPipelineRunID)
	}
	if storedDomainName != "domain-1" {
		t.Fatalf("stored domain = %q, want domain-1", storedDomainName)
	}

	args.PipelineRunID = 125
	args.NodeHostnames = []string{"node-1", "node-2", "node-3"}
	if err := m.sendPipelineNotification(ctx, args); err != nil {
		t.Fatalf("changed notification: %v", err)
	}
	if len(slack.sent) != 2 {
		t.Fatalf("changed notification sent %d messages, want 2", len(slack.sent))
	}

	args.PipelineRunID = 126
	args.NodeHostnames = nil
	if err := m.sendPipelineNotification(ctx, args); err != nil {
		t.Fatalf("clear notification state: %v", err)
	}
	if len(slack.sent) != 2 {
		t.Fatalf("empty notification sent %d messages, want 2", len(slack.sent))
	}

	args.PipelineRunID = 127
	args.NodeHostnames = []string{"node-1", "node-2"}
	if err := m.sendPipelineNotification(ctx, args); err != nil {
		t.Fatalf("notification after recovery: %v", err)
	}
	if len(slack.sent) != 3 {
		t.Fatalf("notification after recovery sent %d messages, want 3", len(slack.sent))
	}
}

func TestSendPipelineNotificationRejectsTopologyScopeCollision(t *testing.T) {
	ctx := t.Context()
	db := dbtest.NewMaestroTestDB(t)
	defer db.Close()

	slack := &fakeSlackDirectSender{}
	m := &Module{pool: db, slackDirectSender: slack}
	rackA := sendPipelineNotificationArgs{
		Channel:         "touchless-channel",
		Status:          "NEEDS_ACTION",
		ScriptName:      "e2e_touchless_pipeline.star",
		EntrypointName:  "main",
		PipelineRunID:   123,
		Phase:           "MNST",
		TestName:        "screen_test_mnst",
		NodeHostnames:   []string{"rack-a-node-1"},
		Reason:          "retry limit reached",
		Action:          "Review the failed result.",
		NotificationKey: "failure-cap:MNST:screen_test_mnst:shared-key",
		DomainName:      "domain-1",
		RackName:        "rack-a",
	}
	if err := m.sendPipelineNotification(ctx, rackA); err != nil {
		t.Fatalf("rack A notification: %v", err)
	}

	// The same identity remains idempotent when its topology scope is unchanged.
	rackA.PipelineRunID = 124
	if err := m.sendPipelineNotification(ctx, rackA); err != nil {
		t.Fatalf("duplicate rack A notification: %v", err)
	}
	if len(slack.sent) != 1 {
		t.Fatalf("duplicate rack A notification sent %d messages, want 1", len(slack.sent))
	}

	rackB := rackA
	rackB.PipelineRunID = 125
	rackB.RackName = "rack-b"
	rackB.NodeHostnames = []string{"rack-b-node-1"}
	if err := m.sendPipelineNotification(ctx, rackB); !errors.Is(err, errPipelineNotificationScopeCollision) {
		t.Fatalf("rack B notification error = %v, want scope collision", err)
	}
	rackB.NodeHostnames = nil
	if err := m.sendPipelineNotification(ctx, rackB); !errors.Is(err, errPipelineNotificationScopeCollision) {
		t.Fatalf("rack B clear error = %v, want scope collision", err)
	}
	if len(slack.sent) != 1 {
		t.Fatalf("scope collision sent %d messages, want 1", len(slack.sent))
	}

	var storedPipelineRunID int64
	var storedDomainName, storedRackName string
	var storedNodeHostnames []string
	var clearedAt *time.Time
	if err := db.QueryRow(ctx, `
		SELECT pipeline_run_id, domain_name, rack_name, node_hostnames, cleared_at
		FROM screentest_pipeline_notification_state
		WHERE channel = @channel
			AND script_name = @script_name
			AND entrypoint_name = @entrypoint_name
			AND notification_key = @notification_key
	`, pgx.NamedArgs{
		"channel":          rackA.Channel,
		"script_name":      rackA.ScriptName,
		"entrypoint_name":  rackA.EntrypointName,
		"notification_key": rackA.NotificationKey,
	}).Scan(&storedPipelineRunID, &storedDomainName, &storedRackName, &storedNodeHostnames, &clearedAt); err != nil {
		t.Fatalf("query notification after scope collision: %v", err)
	}
	if storedPipelineRunID != rackA.PipelineRunID || storedDomainName != rackA.DomainName || storedRackName != rackA.RackName {
		t.Fatalf("stored notification = run %d, domain %q, rack %q; want run %d, domain %q, rack %q",
			storedPipelineRunID, storedDomainName, storedRackName,
			rackA.PipelineRunID, rackA.DomainName, rackA.RackName)
	}
	if len(storedNodeHostnames) != 1 || storedNodeHostnames[0] != rackA.NodeHostnames[0] {
		t.Fatalf("stored nodes after scope collision = %v, want %v", storedNodeHostnames, rackA.NodeHostnames)
	}
	if clearedAt != nil {
		t.Fatalf("scope collision cleared original notification at %v", *clearedAt)
	}

	rackA.PipelineRunID = 126
	rackA.NodeHostnames = nil
	if err := m.sendPipelineNotification(ctx, rackA); err != nil {
		t.Fatalf("clear rack A notification: %v", err)
	}
	if err := db.QueryRow(ctx, `
		SELECT cleared_at
		FROM screentest_pipeline_notification_state
		WHERE channel = @channel
			AND script_name = @script_name
			AND entrypoint_name = @entrypoint_name
			AND notification_key = @notification_key
	`, pgx.NamedArgs{
		"channel":          rackA.Channel,
		"script_name":      rackA.ScriptName,
		"entrypoint_name":  rackA.EntrypointName,
		"notification_key": rackA.NotificationKey,
	}).Scan(&clearedAt); err != nil {
		t.Fatalf("query cleared rack A notification: %v", err)
	}
	if clearedAt == nil {
		t.Fatal("same-scope clear did not clear rack A notification")
	}
}

func TestSendPipelineNotificationRetriesAfterSendFailure(t *testing.T) {
	ctx := t.Context()
	db := dbtest.NewMaestroTestDB(t)
	defer db.Close()

	slack := &fakeSlackDirectSender{sendErr: errors.New("slack unavailable")}
	m := &Module{pool: db, slackDirectSender: slack}
	args := sendPipelineNotificationArgs{
		Channel:         "touchless-channel",
		ScriptName:      "e2e_touchless_pipeline.star",
		EntrypointName:  "main",
		PipelineRunID:   123,
		Phase:           "MNST",
		TestName:        "screen_test_mnst",
		NodeHostnames:   []string{"node-1"},
		NotificationKey: "failure-cap:MNST:screen_test_mnst",
	}

	if err := m.sendPipelineNotification(ctx, args); err == nil {
		t.Fatal("notification succeeded while Slack was unavailable")
	}
	slack.sendErr = nil
	if err := m.sendPipelineNotification(ctx, args); err != nil {
		t.Fatalf("retry notification: %v", err)
	}
	if len(slack.sent) != 1 {
		t.Fatalf("retry sent %d messages, want 1", len(slack.sent))
	}
}

func TestSendPipelineNotificationCommitsAfterThreadFailure(t *testing.T) {
	ctx := t.Context()
	db := dbtest.NewMaestroTestDB(t)
	defer db.Close()

	slack := &fakeSlackDirectSender{replyErr: errors.New("thread unavailable")}
	m := &Module{
		pool:              db,
		logger:            slogt.New(t),
		slackDirectSender: slack,
	}
	args := sendPipelineNotificationArgs{
		Channel:         "touchless-channel",
		ScriptName:      "e2e_touchless_pipeline.star",
		EntrypointName:  "main",
		PipelineRunID:   123,
		Phase:           "MNST",
		TestName:        "screen_test_mnst",
		NodeHostnames:   []string{"node-1"},
		NotificationKey: "failure-cap:MNST:screen_test_mnst",
	}

	if err := m.sendPipelineNotification(ctx, args); err != nil {
		t.Fatalf("notification with failed thread detail: %v", err)
	}
	if err := m.sendPipelineNotification(ctx, args); err != nil {
		t.Fatalf("duplicate notification after failed thread detail: %v", err)
	}
	if len(slack.sent) != 1 {
		t.Fatalf("main messages sent = %d, want 1", len(slack.sent))
	}
	if len(slack.replies) != 0 {
		t.Fatalf("thread replies sent = %d, want 0", len(slack.replies))
	}
}

func TestSendPipelineNotificationDeduplicationIsTenantScoped(t *testing.T) {
	db := dbtest.NewMaestroTestDB(t)
	defer db.Close()

	slack := &fakeSlackDirectSender{}
	m := &Module{pool: db, slackDirectSender: slack}
	args := sendPipelineNotificationArgs{
		Channel:         "touchless-channel",
		ScriptName:      "e2e_touchless_pipeline.star",
		EntrypointName:  "main",
		PipelineRunID:   123,
		NodeHostnames:   []string{"node-1"},
		NotificationKey: "failure-cap:MNST:screen_test_mnst",
	}

	ctxA := tenantcontext.WithTenantUUIDInContext(t.Context(), uuid.NewString())
	ctxB := tenantcontext.WithTenantUUIDInContext(t.Context(), uuid.NewString())
	if err := m.sendPipelineNotification(ctxA, args); err != nil {
		t.Fatalf("tenant A notification: %v", err)
	}
	if err := m.sendPipelineNotification(ctxB, args); err != nil {
		t.Fatalf("tenant B notification: %v", err)
	}
	if len(slack.sent) != 2 {
		t.Fatalf("tenant-scoped notifications sent %d messages, want 2", len(slack.sent))
	}
}

func TestSendCompletionNotificationV2_UsesV2Channel(t *testing.T) {
	tenantUUID := uuid.NewString()
	ctx := tenantcontext.WithTenantUUIDInContext(t.Context(), tenantUUID)
	db := dbtest.NewMaestroTestDB(t)
	defer db.Close()

	run := &ScreenTestRun{
		WorkflowID:       "wf-abc",
		RunID:            "run-abc",
		ScriptName:       "screen_test.star",
		EntrypointName:   "screen_test_snst_phase",
		NodeSelection:    &NodeSelectionConfig{},
		MaxParallelTests: 10,
		RequestedBy:      "user@fixture.example.com",
		CreatedAt:        time.Now(),
		UpdatedAt:        time.Now(),
		Tags:             []string{"dsv3"},
	}
	if err := Insert(ctx, db, run); err != nil {
		t.Fatalf("insert run: %v", err)
	}
	if err := AddNodesToRun(ctx, db, run.RunID, []string{"node-001", "node-002", "node-003", "node-004"}); err != nil {
		t.Fatalf("add nodes: %v", err)
	}

	converged, err := json.Marshal([]SimpleNodeGroup{{ID: "g1", Nodes: []string{"node-001", "node-002"}}})
	if err != nil {
		t.Fatalf("marshal converged: %v", err)
	}
	failSummaries, err := json.Marshal([]struct {
		Reason string
		Nodes  []string
	}{{Reason: "snst_validation", Nodes: []string{"node-003"}}})
	if err != nil {
		t.Fatalf("marshal fail summaries: %v", err)
	}

	status := ScreenTestRunStatusCompleted
	completedAt := time.Now()
	totalNodes := 4
	passedNodes := 2
	failedNodes := 1
	slack := &fakeSlackDirectSender{lookupByEmail: map[string]string{"user@fixture.example.com": "U123"}}
	m := &Module{
		config: &ModuleConfig{
			NotificationSlackChannelV2: "v2-channel",
		},
		pool:              db,
		logger:            slogt.New(t),
		slackDirectSender: slack,
		temporalUIBaseURL: "https://temporal.example",
		datacenter:        "fixture-cluster",
		maestroURL:        "https://maestro.example",
	}

	err = m.sendCompletionNotificationV2(ctx, checkpointScreentestRunArgs{
		RunID:           run.RunID,
		Status:          &status,
		CompletedAt:     &completedAt,
		NodeCount:       &totalNodes,
		PassedNodeCount: &passedNodes,
		FailedNodeCount: &failedNodes,
		ConvergedList:   converged,
		FailSummaries:   failSummaries,
	})
	if err != nil {
		t.Fatalf("send notification: %v", err)
	}

	if len(slack.sent) != 1 {
		t.Fatalf("expected one Slack message, got %d", len(slack.sent))
	}
	if slack.sent[0].channel != "v2-channel" {
		t.Fatalf("expected v2 channel, got %q", slack.sent[0].channel)
	}
	for _, want := range []string{
		"FIXTURE-CLUSTER — *COMPLETED_WITH_FAILURES*",
		"*Nodes:* 4 total · 2 passed · 1 failed · 1 unknown",
		"Triggered by: <@U123>",
		"*Tags:* `dsv3`",
		"<https://maestro.example/screen-test/status/wf-abc?tenant=" + tenantUUID + "|Maestro>",
		"<https://temporal.example/workflows/wf-abc|Temporal>",
	} {
		if !strings.Contains(slack.sent[0].message, want) {
			t.Errorf("expected message to contain %q, got:\n%s", want, slack.sent[0].message)
		}
	}

	if len(slack.replies) != 1 {
		t.Fatalf("expected one Slack reply, got %d", len(slack.replies))
	}
	if slack.replies[0].channel != "v2-channel" {
		t.Fatalf("expected v2 reply channel, got %q", slack.replies[0].channel)
	}
	if !strings.Contains(slack.replies[0].message, "*Failed - snst_validation (1):* `node-003`") {
		t.Fatalf("expected failed-node detail reply, got:\n%s", slack.replies[0].message)
	}
	t.Run("invalid link does not prevent completion delivery", func(t *testing.T) {
		m.maestroURL = "https://maestro.example/%invalid"
		if err := m.sendCompletionNotificationV2(ctx, checkpointScreentestRunArgs{
			RunID: run.RunID, Status: &status, CompletedAt: &completedAt,
		}); err != nil {
			t.Fatal(err)
		}
		if len(slack.sent) != 2 {
			t.Fatalf("sent %d messages, want 2", len(slack.sent))
		}
		msg := slack.sent[1].message
		if !strings.Contains(msg, "*COMPLETED*") || !strings.Contains(msg, "<https://temporal.example/workflows/wf-abc|Temporal>") || strings.Contains(msg, "|Maestro>") {
			t.Errorf("expected completion and Temporal link without invalid Maestro link: %s", msg)
		}
	})
}

func TestSendCompletionNotificationV2_SuppressesExcludedTag(t *testing.T) {
	ctx := context.Background()
	db := dbtest.NewMaestroTestDB(t)
	defer db.Close()

	run := &ScreenTestRun{
		WorkflowID:       "wf-no-notify",
		RunID:            "run-no-notify",
		ScriptName:       "screen_test.star",
		EntrypointName:   "screen_test_snst_phase",
		NodeSelection:    &NodeSelectionConfig{},
		MaxParallelTests: 1,
		RequestedBy:      "automated",
		CreatedAt:        time.Now(),
		UpdatedAt:        time.Now(),
		Tags:             []string{"No-Notify"},
	}
	if err := Insert(ctx, db, run); err != nil {
		t.Fatalf("insert run: %v", err)
	}
	status := ScreenTestRunStatusCompleted
	completedAt := time.Now()
	slack := &fakeSlackDirectSender{}
	m := &Module{
		config: &ModuleConfig{
			NotificationSlackChannelV2: "v2-channel",
			NotificationExcludedTags:   []string{"no-notify"},
		},
		pool:              db,
		slackDirectSender: slack,
	}
	if err := m.sendCompletionNotificationV2(ctx, checkpointScreentestRunArgs{
		RunID:       run.RunID,
		Status:      &status,
		CompletedAt: &completedAt,
	}); err != nil {
		t.Fatalf("send notification: %v", err)
	}
	if len(slack.sent) != 0 || len(slack.replies) != 0 {
		t.Fatalf("excluded run sent %d messages and %d replies", len(slack.sent), len(slack.replies))
	}
}

func TestShouldSendCompletionNotification(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name         string
		runTags      []string
		excludedTags []string
		want         bool
	}{
		{name: "empty exclusions allow all", runTags: []string{"no-notify"}, want: true},
		{name: "nonmatching tag is allowed", runTags: []string{"qualification"}, excludedTags: []string{"no-notify"}, want: true},
		{name: "excluded tag matches", runTags: []string{"no-notify"}, excludedTags: []string{"no-notify"}, want: false},
		{name: "matching is case insensitive", runTags: []string{"No-Notify"}, excludedTags: []string{"no-notify"}, want: false},
		{name: "one of multiple tags matches", runTags: []string{"qualification", "No-Notify", "nightly"}, excludedTags: []string{"manual", "no-notify"}, want: false},
		{name: "multiple tags without a match are allowed", runTags: []string{"qualification", "nightly"}, excludedTags: []string{"manual", "no-notify"}, want: true},
	}
	for _, tt := range tests {
		tt := tt
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			if got := shouldSendCompletionNotification(tt.runTags, tt.excludedTags); got != tt.want {
				t.Errorf("shouldSendCompletionNotification() = %v, want %v", got, tt.want)
			}
		})
	}
}

func TestSendCompletionNotificationV2_SkipsWhenV2ChannelMissing(t *testing.T) {
	status := ScreenTestRunStatusCompleted
	completedAt := time.Now()
	slack := &fakeSlackDirectSender{}
	m := &Module{
		config:            &ModuleConfig{},
		slackDirectSender: slack,
	}

	err := m.sendCompletionNotificationV2(context.Background(), checkpointScreentestRunArgs{
		RunID:       "run-abc",
		Status:      &status,
		CompletedAt: &completedAt,
	})
	if !errors.Is(err, errCompletionNotificationV2Skipped) {
		t.Fatalf("expected skip error, got %v", err)
	}
	if len(slack.sent) != 0 {
		t.Fatalf("expected no Slack messages, got %d", len(slack.sent))
	}
}

func TestSendCompletionNotificationV2_ErrorsWhenSenderMissing(t *testing.T) {
	status := ScreenTestRunStatusCompleted
	completedAt := time.Now()
	m := &Module{
		config: &ModuleConfig{NotificationSlackChannelV2: "v2-channel"},
	}

	err := m.sendCompletionNotificationV2(context.Background(), checkpointScreentestRunArgs{
		RunID:       "run-abc",
		Status:      &status,
		CompletedAt: &completedAt,
	})
	if err == nil {
		t.Fatal("expected error")
	}
	if !strings.Contains(err.Error(), "Slack direct sender is unavailable") {
		t.Fatalf("expected Slack direct sender error, got %v", err)
	}
}

func TestBuildScreenTestNotificationMessage_OmitsHostLineWhenEmpty(t *testing.T) {
	msg, err := buildScreenTestNotificationMessage(
		t.Context(),
		ScreenTestRunStatusCompleted,
		"screen_test_v2.star", "screen_test_snst_phase",
		0, 0, 0, 0,
		"wf-abc", "https://temporal.example",
		"fixture-cluster", "https://maestro.example",
		"scheduled (screen_test_v2.star)",
		nil,
		nil,
	)
	if err != nil {
		t.Fatal(err)
	}

	if strings.Contains(msg, "*Hosts:*") {
		t.Errorf("expected no Hosts line when host list is empty, got:\n%s", msg)
	}
}

func TestBuildScreenTestThreadDetail_CompactsPassedAndFailed(t *testing.T) {
	passed := []string{
		"fixture-site-1-01", "fixture-site-1-02", "fixture-site-1-03",
		"fixture-site-1-04",
	}
	failures := []failedNodeDetail{
		{
			Reason: "snst_validation",
			Nodes:  []string{"fixture-site-1-05", "fixture-site-1-06"},
			Count:  2,
		},
		{
			Reason: "bcm_status_check",
			Nodes:  []string{"fixture-site-1-09"},
			Count:  1,
		},
	}

	got := buildScreenTestThreadDetail(passed, failures)

	wantSubstrs := []string{
		"*Passed (4):* `fixture-site-1-[01-04]`",
		"*Failed - snst_validation (2):* `fixture-site-1-[05-06]`",
		"*Failed - bcm_status_check (1):* `fixture-site-1-09`",
	}
	for _, s := range wantSubstrs {
		if !strings.Contains(got, s) {
			t.Errorf("expected thread detail to contain %q, got:\n%s", s, got)
		}
	}
}

func TestBuildScreenTestThreadDetail_MixedPrefixes(t *testing.T) {
	passed := []string{
		"fixture-site-1-01", "fixture-site-1-02",
		"fixture-site-2-01", "fixture-site-2-02",
	}
	got := buildScreenTestThreadDetail(passed, nil)

	if !strings.Contains(got, "fixture-site-1-[01-02]") || !strings.Contains(got, "fixture-site-2-[01-02]") {
		t.Errorf("expected both prefix groups to be compacted, got:\n%s", got)
	}
}

func TestDetermineTriggeredBy_RequestedByMaestroSchedulerIsScheduledScript(t *testing.T) {
	t.Parallel()

	var run *ScreenTestRun
	var module *Module
	var got string
	var want string
	run = &ScreenTestRun{
		RequestedBy: "maestro-scheduler",
		ScriptName:  "screen_test_v2.star",
	}
	module = &Module{slackDirectSender: &fakeSlackDirectSender{}}
	got = module.determineTriggeredBy(context.Background(), checkpointScreentestRunArgs{}, run)
	want = "scheduled (screen_test_v2.star)"
	if got != want {
		t.Errorf("got %q, want %q", got, want)
	}
}

func TestDetermineTriggeredBy_ParentWorkflowIDIsAutomated(t *testing.T) {
	t.Parallel()

	var run *ScreenTestRun
	var args checkpointScreentestRunArgs
	var module *Module
	var got string
	var want string
	run = &ScreenTestRun{
		RequestedBy: "maestro-scheduler",
		ScriptName:  "screen_test_v2.star",
	}
	args = checkpointScreentestRunArgs{ParentWorkflowID: "parent-workflow-id"}
	module = &Module{slackDirectSender: &fakeSlackDirectSender{}}
	got = module.determineTriggeredBy(context.Background(), args, run)
	want = "automated (parent-workflow-id)"
	if got != want {
		t.Errorf("got %q, want %q", got, want)
	}
}

func TestDetermineTriggeredBy_RequestedByEmailIgnoresParentWorkflowID(t *testing.T) {
	t.Parallel()

	var run *ScreenTestRun
	var args checkpointScreentestRunArgs
	var module *Module
	var got string
	var want string
	run = &ScreenTestRun{
		RequestedBy: "requester@example.com",
		ScriptName:  "screen_test_v2.star",
	}
	args = checkpointScreentestRunArgs{ParentWorkflowID: "parent-workflow-id"}
	module = &Module{slackDirectSender: &fakeSlackDirectSender{lookupByEmail: map[string]string{"requester@example.com": "U456"}}}
	got = module.determineTriggeredBy(context.Background(), args, run)
	want = "<@U456>"
	if got != want {
		t.Errorf("got %q, want %q", got, want)
	}
}

func TestDetermineTriggeredBy_LookupUserByEmailErrorKeepsRequestedBy(t *testing.T) {
	t.Parallel()

	var run *ScreenTestRun
	var module *Module
	var got string
	var want string
	run = &ScreenTestRun{
		RequestedBy: "operator@example.com",
		ScriptName:  "screen_test_v2.star",
	}
	module = &Module{slackDirectSender: &fakeSlackDirectSender{lookupErr: errors.New("slack unavailable")}}
	got = module.determineTriggeredBy(context.Background(), checkpointScreentestRunArgs{}, run)
	want = "operator@example.com"
	if got != want {
		t.Errorf("got %q, want %q", got, want)
	}
}

func TestDetermineTriggeredBy_InvalidAddressWithAtSignIsScheduledScript(t *testing.T) {
	t.Parallel()

	var run *ScreenTestRun
	var module *Module
	var got string
	var want string
	run = &ScreenTestRun{
		RequestedBy: "not-an-email@",
		ScriptName:  "screen_test_v2.star",
	}
	module = &Module{slackDirectSender: &fakeSlackDirectSender{}}
	got = module.determineTriggeredBy(context.Background(), checkpointScreentestRunArgs{}, run)
	want = "scheduled (screen_test_v2.star)"
	if got != want {
		t.Errorf("got %q, want %q", got, want)
	}
}

// the deploy-safety pin for the delivery hash: a legacy-shaped payload — no
// Condition, no Group — must hash byte-identically to the encoding that
// predates those fields, or a deploy re-posts every standing condition
func TestPipelineNotificationPayloadHashStableForLegacyShapedPayloads(t *testing.T) {
	hash, err := pipelineNotificationPayloadHash(sendPipelineNotificationArgs{
		Status:          "FAILED",
		Phase:           "MNST",
		TestName:        "mnst-burnin",
		NodeHostnames:   []string{"node-b", "node-a", "node-b"},
		Reason:          "2 node(s) failed MNST",
		Action:          "review the failed nodes",
		FooterLinkLabel: "Open the pipeline",
		FooterLinkPath:  "/screentest/pipeline",
	})
	if err != nil {
		t.Fatalf("pipelineNotificationPayloadHash: %v", err)
	}
	const golden = "9f5b708988b8b372caa73af7bae6f3618d9902cf92e1764974e47c2c52ca2278"
	if hash != golden {
		t.Errorf("hash = %s, want the pre-omitempty golden %s: the encoding changed and standing conditions would re-post on deploy", hash, golden)
	}
}

// a batched condition renders its kind and group as the single send's does
func TestSendPipelineNotificationsCarriesConditionAndGroup(t *testing.T) {
	slack := &fakeSlackDirectSender{}
	activities := &screentestActivities{module: &Module{logger: slogt.New(t), slackDirectSender: slack}}
	_, err := activities.sendPipelineNotifications(t.Context(), sendPipelineNotificationsArgs{
		Channel: "touchless-channel",
		Notifications: []pipelineNotificationArgs{{
			Phase:         "SNST",
			NodeHostnames: []string{"node-1"},
			Condition:     "group_needs_review",
			Group:         "group-1",
		}},
	})
	if err != nil {
		t.Fatalf("send pipeline notifications: %v", err)
	}
	if len(slack.sent) != 1 {
		t.Fatalf("Slack messages = %d, want 1", len(slack.sent))
	}
	for _, want := range []string{"*Condition:* `group_needs_review`", "*Group:* `group-1`"} {
		if !strings.Contains(slack.sent[0].message, want) {
			t.Errorf("message missing %q:\n%s", want, slack.sent[0].message)
		}
	}
}

// batchRunLevelFields lists the fields a batch carries once for every item,
// which the item struct does not repeat
func batchRunLevelFields() map[string]bool {
	fields := map[string]bool{}
	batchType := reflect.TypeFor[sendPipelineNotificationsArgs]()
	for i := 0; i < batchType.NumField(); i++ {
		if field := batchType.Field(i); field.Type.Kind() != reflect.Slice {
			fields[field.Name] = true
		}
	}
	return fields
}

// fillDistinct sets each named field (every field when names is nil) to a
// distinct non-zero value of its kind
func fillDistinct(v reflect.Value, names map[string]bool) {
	for i := 0; i < v.NumField(); i++ {
		field := v.Type().Field(i)
		if names != nil && !names[field.Name] {
			continue
		}
		switch field.Type.Kind() {
		case reflect.String:
			v.Field(i).SetString("value-" + field.Name)
		case reflect.Int, reflect.Int64:
			v.Field(i).SetInt(int64(i) + 100)
		case reflect.Slice:
			v.Field(i).Set(reflect.ValueOf([]string{"item-" + field.Name}))
		default:
			panic("fillDistinct: unsupported kind " + field.Type.Kind().String() + " for " + field.Name)
		}
	}
}

func TestPipelineNotificationArgsCoverSingleSendFields(t *testing.T) {
	runLevel := batchRunLevelFields()
	itemType := reflect.TypeFor[pipelineNotificationArgs]()
	singleType := reflect.TypeFor[sendPipelineNotificationArgs]()
	for i := 0; i < singleType.NumField(); i++ {
		field := singleType.Field(i)
		if runLevel[field.Name] {
			continue
		}
		got, ok := itemType.FieldByName(field.Name)
		if !ok {
			t.Errorf("pipelineNotificationArgs is missing field %s of sendPipelineNotificationArgs", field.Name)
			continue
		}
		if got.Type != field.Type {
			t.Errorf("pipelineNotificationArgs.%s has type %s, want %s", field.Name, got.Type, field.Type)
		}
	}
}

func TestBatchedNotificationArgsCarriesEveryField(t *testing.T) {
	runLevel := batchRunLevelFields()
	var batch sendPipelineNotificationsArgs
	var item pipelineNotificationArgs
	fillDistinct(reflect.ValueOf(&batch).Elem(), runLevel)
	fillDistinct(reflect.ValueOf(&item).Elem(), nil)

	got := reflect.ValueOf(batchedNotificationArgs(batch, item))
	for i := 0; i < got.NumField(); i++ {
		name := got.Type().Field(i).Name
		src := reflect.ValueOf(item)
		if runLevel[name] {
			src = reflect.ValueOf(batch)
		}
		want := src.FieldByName(name)
		if !want.IsValid() {
			t.Errorf("sendPipelineNotificationArgs.%s has no source on the batch or its item", name)
			continue
		}
		if !reflect.DeepEqual(got.Field(i).Interface(), want.Interface()) {
			t.Errorf("batchedNotificationArgs dropped %s: got %v, want %v", name, got.Field(i).Interface(), want.Interface())
		}
	}
}
