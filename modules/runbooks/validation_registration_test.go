// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package runbooks

import (
	"reflect"
	"testing"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/featureflags"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/noderegistry"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/objectstore"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/commandtest"
	workerimpl "github.com/dsx-ai-factory/remediation-orchestrator/sdk/worker"
)

type validationRegistrationWorker struct {
	workerimpl.Worker
	activities map[string][]any
}

func (w *validationRegistrationWorker) RegisterActivity(name string, fn any) {
	w.activities[name] = append(w.activities[name], fn)
}

func TestValidationConstructorAndBindings(t *testing.T) {
	t.Parallel()
	for _, storage := range []*objectstore.Module{nil, {}} {
		w := &validationRegistrationWorker{Worker: workerimpl.NewMockWorker(), activities: map[string][]any{}}
		m, err := NewModule(&ModuleConfig{}, commandtest.NewMockCommandExecutor(nil), &noderegistry.MockNodeRegistry{}, &featureflags.Module{}, storage, nil, nil, "", w)
		if err != nil {
			t.Fatal(err)
		}
		functions := w.activities["runbooks/publish_dcgm_result"]
		if len(functions) != 1 {
			t.Fatalf("publication registrations=%d, storage present=%t", len(functions), storage != nil)
		}
		if reflect.TypeOf(functions[0]) != reflect.TypeOf((&runbookActivities{}).publishDCGMResult) {
			t.Fatalf("publication signature changed: %T", functions[0])
		}
		if m.objectstore != storage || m.ssh != nil || m.filetransfer != nil {
			t.Fatal("optional dependency identity changed")
		}
		bindings := m.ToStarDict()
		for _, name := range []string{"dcgm_validation", "single_node_validation", "mnst_iperf", "mnst_nvlink", "mnst_megatron"} {
			if bindings[name] == nil {
				t.Errorf("supported binding %s missing", name)
			}
		}
		for _, binding := range []struct {
			name      string
			got, want any
		}{
			{"dcgm", m.dcgmValidationImpl, dcgmValidationImpl},
			{"single", m.singleNodeValidationImpl, singleNodeValidationImpl},
			{"screen", m.snstValidationImpl, snstValidationImpl},
			{"screen test", m.snstTestImpl, snstTest},
			{"report", m.nvssvtValidationImpl, nvssvtValidationImpl},
			{"report test", m.nvssvtTestImpl, nvssvtTest},
			{"multi image", m.mnstIperfTestImpl, MNSTIperfTestImpl},
			{"multi scheduled", m.mnstNVLinkTestImpl, MNSTNVLinkTestImpl},
			{"multi model", m.mnstMegatronTestImpl, MNSTMegatronTestImpl},
		} {
			if reflect.ValueOf(binding.got).Pointer() != reflect.ValueOf(binding.want).Pointer() {
				t.Errorf("production binding %s changed", binding.name)
			}
		}
	}
}

func TestValidationNamedIdentities(t *testing.T) {
	t.Parallel()
	for _, value := range []any{DcgmValidationArgs{}, DcgmValidationResult{}, DCGMExecutionEvidence{}, dcgmPublicationArgs{}, dcgmPublicationResult{}, dcgmPublicationError{}, dcgmResultUnavailableError{}, SingleNodeValidationArgs{}, SingleNodeValidationResult{}, SnstTestArgs{}, SnstTestResult{}, SnstValidationArgs{}, SnstValidationResult{}, NvssvtTestArgs{}, NvssvtTestResult{}, NvssvtValidationArgs{}, NvssvtValidationResult{}, MNSTIperfArgs{}, MNSTIperfConfig{}, MNSTNVLinkArgs{}, MNSTNVLinkConfig{}, MNSTMegatronArgs{}, MNSTMegatronConfig{}} {
		typ := reflect.TypeOf(value)
		if typ.PkgPath() != "github.com/dsx-ai-factory/remediation-orchestrator/modules/runbooks" {
			t.Errorf("type identity moved: %v", typ)
		}
	}
}
