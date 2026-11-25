// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package common_test

import (
	"math"
	"strings"
	"testing"
	"time"

	"github.com/neilotoole/slogt"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/nico/common"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/third_party/starlark-go/starlark"
)

func TestNewRetryPolicy(t *testing.T) {
	policy, err := common.NewRetryPolicy(4, 2*time.Second, 1.5, 30*time.Second)
	if err != nil {
		t.Fatalf("NewRetryPolicy() error = %v", err)
	}
	if policy.MaximumAttempts != 4 {
		t.Errorf("MaximumAttempts = %d, expected 4", policy.MaximumAttempts)
	}
	if policy.InitialInterval != 2*time.Second {
		t.Errorf("InitialInterval = %s, expected 2s", policy.InitialInterval)
	}
	if policy.BackoffCoefficient != 1.5 {
		t.Errorf("BackoffCoefficient = %f, expected 1.5", policy.BackoffCoefficient)
	}
	if policy.MaximumInterval != 30*time.Second {
		t.Errorf("MaximumInterval = %s, expected 30s", policy.MaximumInterval)
	}
}

func TestNewRetryPolicyAcceptsTemporalDefaults(t *testing.T) {
	policy, err := common.NewRetryPolicy(1, 0, 0, 0)
	if err != nil {
		t.Fatalf("NewRetryPolicy() error = %v", err)
	}
	if policy.MaximumAttempts != 1 || policy.InitialInterval != 0 || policy.BackoffCoefficient != 0 || policy.MaximumInterval != 0 {
		t.Errorf("NewRetryPolicy() = %+v, expected one attempt with Temporal interval defaults", policy)
	}
}

func TestNewRetryPolicyRejectsInvalidValues(t *testing.T) {
	tests := map[string]struct {
		maximumAttempts    int64
		initialInterval    time.Duration
		backoffCoefficient float64
		maximumInterval    time.Duration
		wantError          string
	}{
		"zero attempts": {
			maximumAttempts: 0,
			wantError:       "use retry_until_timeout",
		},
		"negative attempts": {
			maximumAttempts: -1,
			wantError:       "maximum_attempts",
		},
		"attempts overflow": {
			maximumAttempts: int64(math.MaxInt32) + 1,
			wantError:       "maximum_attempts",
		},
		"negative initial interval": {
			maximumAttempts: 1,
			initialInterval: -time.Second,
			wantError:       "initial_interval",
		},
		"backoff below one": {
			maximumAttempts:    2,
			backoffCoefficient: 0.5,
			wantError:          "backoff_coefficient",
		},
		"NaN backoff": {
			maximumAttempts:    2,
			backoffCoefficient: math.NaN(),
			wantError:          "backoff_coefficient",
		},
		"infinite backoff": {
			maximumAttempts:    2,
			backoffCoefficient: math.Inf(1),
			wantError:          "backoff_coefficient",
		},
		"negative maximum interval": {
			maximumAttempts: 2,
			maximumInterval: -time.Second,
			wantError:       "maximum_interval",
		},
		"maximum interval below initial interval": {
			maximumAttempts: 2,
			initialInterval: 2 * time.Second,
			maximumInterval: time.Second,
			wantError:       "maximum_interval cannot be less than initial_interval",
		},
	}

	for name, test := range tests {
		t.Run(name, func(t *testing.T) {
			_, err := common.NewRetryPolicy(
				test.maximumAttempts,
				test.initialInterval,
				test.backoffCoefficient,
				test.maximumInterval,
			)
			if err == nil || !strings.Contains(err.Error(), test.wantError) {
				t.Fatalf("NewRetryPolicy() error = %v, expected error containing %q", err, test.wantError)
			}
		})
	}
}

func TestNewRetryPolicyFromStarlark(t *testing.T) {
	policy, err := common.NewRetryPolicy(4, 2*time.Second, 1.5, 30*time.Second)
	if err != nil {
		t.Fatalf("NewRetryPolicy() error = %v", err)
	}
	value := retryPolicyStarValue(t, policy)

	converted, err := common.NewRetryPolicyFromStarlark(value)
	if err != nil {
		t.Fatalf("NewRetryPolicyFromStarlark() error = %v", err)
	}
	if converted != policy {
		t.Errorf("NewRetryPolicyFromStarlark() = %p, expected %p", converted, policy)
	}

	converted, err = common.NewRetryPolicyFromStarlark(starlark.None)
	if err != nil || converted != nil {
		t.Errorf("NewRetryPolicyFromStarlark(None) = (%+v, %v), expected (nil, nil)", converted, err)
	}

	_, err = common.NewRetryPolicyFromStarlark(nil)
	if err == nil || !strings.Contains(err.Error(), "cannot be nil") {
		t.Errorf("NewRetryPolicyFromStarlark(nil) error = %v, expected nil-value error", err)
	}

	_, err = common.NewRetryPolicyFromStarlark(starlark.String("invalid"))
	if err == nil || !strings.Contains(err.Error(), "policy from nico.grpc or nico.rest") {
		t.Errorf("NewRetryPolicyFromStarlark(invalid) error = %v, expected type error", err)
	}
}

func TestActivityOptionsFromStarlark(t *testing.T) {
	policy, err := common.NewRetryPolicy(3, time.Second, 2, 10*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	value := retryPolicyStarValue(t, policy)

	for _, test := range []struct {
		name         string
		value        starlark.Value
		wantAttempts int32
		wantOptions  int
	}{
		{name: "omitted policy", value: starlark.None, wantAttempts: 7},
		{name: "explicit policy", value: value, wantAttempts: 3, wantOptions: 1},
	} {
		t.Run(test.name, func(t *testing.T) {
			options, err := common.ActivityOptionsFromStarlark(test.value)
			if err != nil {
				t.Fatal(err)
			}
			if len(options) != test.wantOptions {
				t.Fatalf("option count = %d, want %d", len(options), test.wantOptions)
			}
			activityOptions := workflow.ActivityOptions{RetryPolicy: &temporal.RetryPolicy{MaximumAttempts: 7}}
			for _, option := range options {
				option(&activityOptions)
			}
			if activityOptions.RetryPolicy.MaximumAttempts != test.wantAttempts {
				t.Fatalf("retry policy = %+v", activityOptions.RetryPolicy)
			}
		})
	}
}

func TestRetryPolicyAsTemporalPolicy(t *testing.T) {
	policy := &common.RetryPolicy{
		InitialInterval:    2 * time.Second,
		BackoffCoefficient: 1.5,
		MaximumInterval:    30 * time.Second,
		MaximumAttempts:    4,
	}

	temporalPolicy := policy.AsTemporalPolicy()
	if temporalPolicy.InitialInterval != policy.InitialInterval ||
		temporalPolicy.BackoffCoefficient != policy.BackoffCoefficient ||
		temporalPolicy.MaximumInterval != policy.MaximumInterval ||
		temporalPolicy.MaximumAttempts != policy.MaximumAttempts {
		t.Fatalf("AsTemporalPolicy() = %+v, expected fields from %+v", temporalPolicy, policy)
	}

	temporalPolicy.MaximumAttempts = 10
	if policy.MaximumAttempts != 4 {
		t.Errorf("mutating Temporal policy changed RetryPolicy.MaximumAttempts to %d", policy.MaximumAttempts)
	}
}

func TestStarlarkRetryPolicyParam(t *testing.T) {
	param := common.StarlarkRetryPolicyParam()
	if param.Name != "retry" {
		t.Errorf("Name = %q, expected retry", param.Name)
	}
	if !param.Optional {
		t.Errorf("Optional = false, expected true")
	}
	if param.Default != starlark.None {
		t.Errorf("Default = %v, expected None", param.Default)
	}
}

func retryPolicyStarValue(t *testing.T, policy *common.RetryPolicy) starlark.Value {
	t.Helper()
	runtime := scriptrt.NewRuntimeWithModules(slogt.New(t), scriptrt.NewModules(scriptrt.WithModule("nico",
		scriptrt.ModuleFunc("NICo retry policies.", func() scriptrt.StarDict {
			return common.StarlarkRetryPolicyBindings()
		}, common.StarlarkRetryPolicyType()),
	)))
	value, err := scriptrt.MakeStarValue("test retry policy", policy).ToStarValue(runtime, "retry")
	if err != nil {
		t.Fatalf("ToStarValue() error = %v", err)
	}

	return value
}
