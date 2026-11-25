// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package jira

import "github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"

// ServiceManagementNamespace provides the jira.sm namespace for Jira Service Management functionality.
type ServiceManagementNamespace struct{}

func (sn *ServiceManagementNamespace) Attrs() scriptrt.StarDict {
	return scriptrt.StarDict{
		"legacy": scriptrt.MakeStarValue(
			"jirasm-compatible interface. DEPRECATED: Use jira.open() for new code. See migration guide in README.",
			&ServiceManagementLegacyNamespace{},
		),
	}
}
