// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package replserver

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/workflow"

	"github.com/neilotoole/slogt"

	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/identity"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/store/mockstore"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/worker"
)

func setupREPLTest(t *testing.T) (*testsuite.TestWorkflowEnvironment, string) {
	ts := testsuite.WorkflowTestSuite{}
	env := ts.NewTestWorkflowEnvironment()
	mockWorker := worker.NewMockWorker()
	rt := scriptrt.NewRuntimeWithModules(slogt.New(t), scriptrt.NewModules())
	ms := mockstore.NewMockStore(mockstore.MockStoreData{})

	runner := NewREPLRunner(rt, mockWorker, ms, nil)
	wf := GetREPLWorkflow(runner)
	env.RegisterWorkflowWithOptions(wf, workflow.RegisterOptions{Name: replWorkflowName})

	userID := "test-user"
	args := REPLWorkflowArgs{UserID: userID}
	env.ExecuteWorkflow(replWorkflowName, args)

	return env, userID
}

// signalMessage sends a message signal with sender tracking.
func signalMessage(env *testsuite.TestWorkflowEnvironment, message string, senderID string) {
	env.SignalWorkflow(messageSignalName, MessageSignal{
		Message:  message,
		SenderID: senderID,
	})
}

func TestREPLWorkflow_BasicCommands(t *testing.T) {
	env, _ := setupREPLTest(t)

	// Test code execution
	signalMessage(env, "print('hello')", "test-user")

	env.RegisterDelayedCallback(func() {
		var messages []ChatMessage
		env.QueryWorkflow("messages", &messages)

		if len(messages) != 2 {
			t.Fatalf("expected 2 messages (user + output), got %d", len(messages))
		}
		if messages[0].Kind != MessageKindUser {
			t.Errorf("expected messages[0].Kind = %v, got %v", MessageKindUser, messages[0].Kind)
		}
		if messages[1].Kind != MessageKindExecutionOutput {
			t.Errorf("expected messages[1].Kind = %v, got %v", MessageKindExecutionOutput, messages[1].Kind)
		}
		if messages[0].Content != "print('hello')" {
			t.Errorf("expected messages[0].Content = %q, got %q", "print('hello')", messages[0].Content)
		}

		signalMessage(env, "!help", "test-user")
	}, time.Millisecond*100)

	env.RegisterDelayedCallback(func() {
		var messages []ChatMessage
		env.QueryWorkflow("messages", &messages)
		lastMsg := messages[len(messages)-1]
		if lastMsg.Kind != MessageKindREPL {
			t.Errorf("expected lastMsg.Kind = %v, got %v", MessageKindREPL, lastMsg.Kind)
		}
		if !strings.Contains(lastMsg.Content, "Available commands") {
			t.Errorf("expected lastMsg.Content to contain %q, got %q", "Available commands", lastMsg.Content)
		}

		signalMessage(env, "exit", "test-user")
	}, time.Millisecond*200)

	env.RegisterDelayedCallback(func() {
		var messages []ChatMessage
		env.QueryWorkflow("messages", &messages)
		lastMsg := messages[len(messages)-1]
		if lastMsg.Kind != MessageKindREPL {
			t.Errorf("expected lastMsg.Kind = %v, got %v", MessageKindREPL, lastMsg.Kind)
		}
		if !strings.Contains(lastMsg.Content, "remain active until") {
			t.Errorf("expected lastMsg.Content to contain %q, got %q", "remain active until", lastMsg.Content)
		}
	}, time.Millisecond*300)

	env.AssertExpectations(t)
}

func TestREPLWorkflow_ErrorHandling(t *testing.T) {
	env, _ := setupREPLTest(t)

	// Test invalid Python syntax
	signalMessage(env, "print('unclosed string", "test-user")

	env.RegisterDelayedCallback(func() {
		var messages []ChatMessage
		env.QueryWorkflow("messages", &messages)
		lastMsg := messages[len(messages)-1]
		if lastMsg.Kind != MessageKindExecutionOutput {
			t.Errorf("expected lastMsg.Kind = %v, got %v", MessageKindExecutionOutput, lastMsg.Kind)
		}
		if !strings.Contains(lastMsg.Content, "SyntaxError") {
			t.Errorf("expected lastMsg.Content to contain %q, got %q", "SyntaxError", lastMsg.Content)
		}
	}, time.Millisecond*100)

	// Test unknown command
	signalMessage(env, "!unknown", "test-user")

	env.RegisterDelayedCallback(func() {
		var messages []ChatMessage
		env.QueryWorkflow("messages", &messages)
		lastMsg := messages[len(messages)-1]
		if lastMsg.Kind != MessageKindREPL {
			t.Errorf("expected lastMsg.Kind = %v, got %v", MessageKindREPL, lastMsg.Kind)
		}
		if !strings.Contains(lastMsg.Content, "Unknown command") {
			t.Errorf("expected lastMsg.Content to contain %q, got %q", "Unknown command", lastMsg.Content)
		}
	}, time.Millisecond*200)

	env.AssertExpectations(t)
}

func TestREPLWorkflow_EnvironmentCommands(t *testing.T) {
	env, _ := setupREPLTest(t)

	// Test setting and viewing environment variables
	signalMessage(env, "x = 42", "test-user")
	signalMessage(env, "!env", "test-user")

	env.RegisterDelayedCallback(func() {
		var messages []ChatMessage
		env.QueryWorkflow("messages", &messages)
		lastMsg := messages[len(messages)-1]
		if lastMsg.Kind != MessageKindREPL {
			t.Errorf("expected lastMsg.Kind = %v, got %v", MessageKindREPL, lastMsg.Kind)
		}
		if !strings.Contains(lastMsg.Content, "x") {
			t.Errorf("expected lastMsg.Content to contain %q, got %q", "x", lastMsg.Content)
		}
	}, time.Millisecond*100)

	// Test clear command
	signalMessage(env, "!clear", "test-user")
	signalMessage(env, "!env", "test-user")

	env.RegisterDelayedCallback(func() {
		var messages []ChatMessage
		env.QueryWorkflow("messages", &messages)
		lastMsg := messages[len(messages)-1]
		if lastMsg.Kind != MessageKindREPL {
			t.Errorf("expected lastMsg.Kind = %v, got %v", MessageKindREPL, lastMsg.Kind)
		}
		if strings.Contains(lastMsg.Content, "x") {
			t.Errorf("expected lastMsg.Content to NOT contain %q, got %q", "x", lastMsg.Content)
		}
	}, time.Millisecond*200)

	env.AssertExpectations(t)
}

func TestREPLWorkflow_Commands(t *testing.T) {
	tests := []struct {
		name           string
		command        string
		expectedKind   MessageKind
		expectedStatus ExecutionStatus
		contains       []string
		notContains    []string
	}{
		{
			name:         "help command",
			command:      "!help",
			expectedKind: MessageKindREPL,
			contains:     []string{"Available commands", "!help", "!clear", "!exit", "!env"},
		},
		{
			name:         "unknown command",
			command:      "!unknown",
			expectedKind: MessageKindREPL,
			contains:     []string{"Unknown command", "Type !help"},
		},
		{
			name:         "clear command",
			command:      "!clear",
			expectedKind: MessageKindREPL,
			contains:     []string{"Environment has been reset", "cleared"},
		},
		{
			name:         "exit command",
			command:      "!exit",
			expectedKind: MessageKindREPL,
			contains:     []string{"Goodbye", "ending"},
		},
		{
			name:         "env command - empty",
			command:      "!env",
			expectedKind: MessageKindREPL,
			contains:     []string{"Environment variables"},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			env, _ := setupREPLTest(t)

			signalMessage(env, tt.command, "test-user")

			env.RegisterDelayedCallback(func() {
				var messages []ChatMessage
				env.QueryWorkflow("messages", &messages)
				lastMsg := messages[len(messages)-1]
				if lastMsg.Kind != tt.expectedKind {
					t.Errorf("expected lastMsg.Kind = %v, got %v", tt.expectedKind, lastMsg.Kind)
				}
				for _, expected := range tt.contains {
					if !strings.Contains(lastMsg.Content, expected) {
						t.Errorf("expected lastMsg.Content to contain %q, got %q", expected, lastMsg.Content)
					}
				}
				for _, notExpected := range tt.notContains {
					if strings.Contains(lastMsg.Content, notExpected) {
						t.Errorf("expected lastMsg.Content to NOT contain %q, got %q", notExpected, lastMsg.Content)
					}
				}
			}, time.Millisecond*100)

			env.AssertExpectations(t)
		})
	}
}

func TestREPLWorkflow_CodeExecution(t *testing.T) {
	tests := []struct {
		name           string
		code           string
		expectedKind   MessageKind
		expectedStatus ExecutionStatus
		contains       []string
		notContains    []string
	}{
		{
			name:           "simple print statement",
			code:           "print('hello')",
			expectedKind:   MessageKindExecutionOutput,
			expectedStatus: ExecutionStatusExecuted,
			contains:       []string{"hello"},
		},
		{
			name:           "syntax error",
			code:           "print('unclosed string",
			expectedKind:   MessageKindExecutionOutput,
			expectedStatus: ExecutionStatusFailed,
			contains:       []string{"SyntaxError"},
		},
		{
			name:           "multiple statements",
			code:           "x = 1\ny = 2\nprint(x + y)",
			expectedKind:   MessageKindExecutionOutput,
			expectedStatus: ExecutionStatusExecuted,
			contains:       []string{"3"},
		},
		{
			name:           "function definition and call",
			code:           "def add(a, b): return a + b\nprint(add(5, 3))",
			expectedKind:   MessageKindExecutionOutput,
			expectedStatus: ExecutionStatusExecuted,
			contains:       []string{"8"},
		},
		{
			name:           "sleep operation",
			code:           "sleep('1s')",
			expectedKind:   MessageKindExecutionOutput,
			expectedStatus: ExecutionStatusExecuted,
		},
		{
			name:           "invalid sleep duration",
			code:           "sleep('invalid')",
			expectedKind:   MessageKindExecutionOutput,
			expectedStatus: ExecutionStatusFailed,
			contains:       []string{"invalid duration"},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			env, _ := setupREPLTest(t)

			signalMessage(env, tt.code, "test-user")

			env.RegisterDelayedCallback(func() {
				var messages []ChatMessage
				env.QueryWorkflow("messages", &messages)
				lastMsg := messages[len(messages)-1]
				if lastMsg.Kind != tt.expectedKind {
					t.Errorf("expected lastMsg.Kind = %v, got %v", tt.expectedKind, lastMsg.Kind)
				}
				if tt.expectedStatus != "" && lastMsg.ExecutionStatus != tt.expectedStatus {
					t.Errorf("expected lastMsg.ExecutionStatus = %v, got %v", tt.expectedStatus, lastMsg.ExecutionStatus)
				}
				for _, expected := range tt.contains {
					if !strings.Contains(lastMsg.Content, expected) {
						t.Errorf("expected lastMsg.Content to contain %q, got %q", expected, lastMsg.Content)
					}
				}
				for _, notExpected := range tt.notContains {
					if strings.Contains(lastMsg.Content, notExpected) {
						t.Errorf("expected lastMsg.Content to NOT contain %q, got %q", notExpected, lastMsg.Content)
					}
				}
			}, time.Millisecond*100)

			env.AssertExpectations(t)
		})
	}
}

func TestREPLWorkflow_EnvironmentState(t *testing.T) {
	tests := []struct {
		name         string
		setup        []string
		command      string
		expectedKind MessageKind
		contains     []string
		notContains  []string
	}{
		{
			name:         "env shows defined variables",
			setup:        []string{"x = 42", "y = 'test'"},
			command:      "!env",
			expectedKind: MessageKindREPL,
			contains:     []string{"x", "y"},
		},
		{
			name:         "clear removes variables",
			setup:        []string{"x = 42", "y = 'test'"},
			command:      "!clear",
			expectedKind: MessageKindREPL,
			contains:     []string{"cleared"},
		},
		{
			name:         "env after clear is empty",
			setup:        []string{"x = 42", "!clear"},
			command:      "!env",
			expectedKind: MessageKindREPL,
			notContains:  []string{"x"},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			env, _ := setupREPLTest(t)

			// Run setup commands
			for _, cmd := range tt.setup {
				signalMessage(env, cmd, "test-user")
			}

			// Run the actual test command
			signalMessage(env, tt.command, "test-user")

			env.RegisterDelayedCallback(func() {
				var messages []ChatMessage
				env.QueryWorkflow("messages", &messages)
				lastMsg := messages[len(messages)-1]
				if lastMsg.Kind != tt.expectedKind {
					t.Errorf("expected lastMsg.Kind = %v, got %v", tt.expectedKind, lastMsg.Kind)
				}
				for _, expected := range tt.contains {
					if !strings.Contains(lastMsg.Content, expected) {
						t.Errorf("expected lastMsg.Content to contain %q, got %q", expected, lastMsg.Content)
					}
				}
				for _, notExpected := range tt.notContains {
					if strings.Contains(lastMsg.Content, notExpected) {
						t.Errorf("expected lastMsg.Content to NOT contain %q, got %q", notExpected, lastMsg.Content)
					}
				}
			}, time.Millisecond*100)

			env.AssertExpectations(t)
		})
	}
}

func TestREPLWorkflow_SessionTimeout(t *testing.T) {
	env, _ := setupREPLTest(t)

	// Wait for session timeout
	env.RegisterDelayedCallback(func() {
		var messages []ChatMessage
		env.QueryWorkflow("messages", &messages)
		lastMsg := messages[len(messages)-1]
		if lastMsg.Kind != MessageKindREPL {
			t.Errorf("expected lastMsg.Kind = %v, got %v", MessageKindREPL, lastMsg.Kind)
		}
		if !strings.Contains(lastMsg.Content, "Session timed out") {
			t.Errorf("expected lastMsg.Content to contain %q, got %q", "Session timed out", lastMsg.Content)
		}
	}, sessionTimeout+time.Millisecond*100)

	// Verify we can continue after timeout
	signalMessage(env, "print('continuing after timeout')", "test-user")

	env.RegisterDelayedCallback(func() {
		var messages []ChatMessage
		env.QueryWorkflow("messages", &messages)
		lastMsg := messages[len(messages)-1]
		if lastMsg.Kind != MessageKindExecutionOutput {
			t.Errorf("expected lastMsg.Kind = %v, got %v", MessageKindExecutionOutput, lastMsg.Kind)
		}
		if !strings.Contains(lastMsg.Content, "continuing after timeout") {
			t.Errorf("expected lastMsg.Content to contain %q, got %q", "continuing after timeout", lastMsg.Content)
		}
	}, time.Millisecond*100)

	env.AssertExpectations(t)
}

func TestREPLWorkflow_Cancellation(t *testing.T) {
	env, _ := setupREPLTest(t)

	// Start a long-running operation
	signalMessage(env, "sleep('30s')", "test-user")

	// Wait for the executing message to be added
	env.RegisterDelayedCallback(func() {
		var messages []ChatMessage
		env.QueryWorkflow("messages", &messages)
		executingMsg := messages[len(messages)-1]
		if executingMsg.Kind != MessageKindExecutionOutput {
			t.Errorf("expected executingMsg.Kind = %v, got %v", MessageKindExecutionOutput, executingMsg.Kind)
		}
		if executingMsg.ExecutionStatus != ExecutionStatusPending {
			t.Errorf("expected executingMsg.ExecutionStatus = %v, got %v", ExecutionStatusPending, executingMsg.ExecutionStatus)
		}

		// Send cancel signal
		env.SignalWorkflow(cancelSignalName, CancelSignal{MessageID: executingMsg.ID})

		// Wait for cancellation to complete
		env.RegisterDelayedCallback(func() {
			var messages []ChatMessage
			env.QueryWorkflow("messages", &messages)
			lastMsg := messages[len(messages)-1]
			if lastMsg.Kind != MessageKindExecutionOutput {
				t.Errorf("expected lastMsg.Kind = %v, got %v", MessageKindExecutionOutput, lastMsg.Kind)
			}
			if lastMsg.ExecutionStatus != ExecutionStatusCancelled {
				t.Errorf("expected lastMsg.ExecutionStatus = %v, got %v", ExecutionStatusCancelled, lastMsg.ExecutionStatus)
			}
			if !strings.Contains(lastMsg.Content, "Operation cancelled") {
				t.Errorf("expected lastMsg.Content to contain %q, got %q", "Operation cancelled", lastMsg.Content)
			}
		}, time.Millisecond*100)
	}, time.Millisecond*100)

	env.AssertExpectations(t)
}

// setupREPLTestWithActivityTracking creates a test environment that tracks activity calls.
// It returns the environment, user ID, and a tracker for verifying activity calls.
func setupREPLTestWithActivityTracking(t *testing.T, args REPLWorkflowArgs) (*testsuite.TestWorkflowEnvironment, *activityCallTracker) {
	ts := testsuite.WorkflowTestSuite{}
	env := ts.NewTestWorkflowEnvironment()
	env.SetContextPropagators([]workflow.ContextPropagator{identity.NewPropagator()})
	mockWorker := worker.NewMockWorker()
	rt := scriptrt.NewRuntimeWithModules(slogt.New(t), scriptrt.NewModules())
	ms := mockstore.NewMockStore(mockstore.MockStoreData{})

	tracker := &activityCallTracker{}

	runner := NewREPLRunner(rt, mockWorker, ms, nil)
	wf := GetREPLWorkflow(runner)
	env.RegisterWorkflowWithOptions(wf, workflow.RegisterOptions{Name: replWorkflowName})

	// Register mock activities that track their calls
	env.RegisterActivityWithOptions(func(ctx context.Context, args insertREPLSessionArgs) (*insertREPLSessionResult, error) {
		tracker.insertCalls = append(tracker.insertCalls, args)
		tracker.insertIdentities = append(tracker.insertIdentities, identity.FromContext(ctx))
		return &insertREPLSessionResult{SessionID: 1}, nil
	}, activity.RegisterOptions{Name: "replserver/insert_repl_session"})

	env.RegisterActivityWithOptions(func(args updateREPLSessionStatusArgs) (*updateREPLSessionStatusResult, error) {
		tracker.updateCalls = append(tracker.updateCalls, args)
		return &updateREPLSessionStatusResult{}, nil
	}, activity.RegisterOptions{Name: "replserver/update_repl_session_status"})

	env.ExecuteWorkflow(replWorkflowName, args)

	return env, tracker
}

// activityCallTracker tracks calls to session tracking activities.
type activityCallTracker struct {
	insertCalls      []insertREPLSessionArgs
	insertIdentities []identity.Identity
	updateCalls      []updateREPLSessionStatusArgs
}

func TestREPLWorkflow_FallsBackToArgsUserIDForEmptyIdentity(t *testing.T) {
	args := REPLWorkflowArgs{UserID: "fallback-user"}
	env, tracker := setupREPLTestWithActivityTracking(t, args)

	signalMessage(env, "!exit", args.UserID)

	env.RegisterDelayedCallback(func() {
		if len(tracker.insertCalls) != 1 {
			t.Fatalf("expected 1 insert call, got %d", len(tracker.insertCalls))
		}
		if len(tracker.insertIdentities) != 1 {
			t.Fatalf("expected 1 insert identity, got %d", len(tracker.insertIdentities))
		}
		want := identity.ForUser(args.UserID, tracker.insertCalls[0].WorkflowID)
		if got := tracker.insertIdentities[0]; got != want {
			t.Errorf("identity = %+v, want %+v", got, want)
		}
	}, time.Millisecond*100)

	env.AssertExpectations(t)
}

func TestREPLWorkflow_InvalidPropagatedIdentityFails(t *testing.T) {
	ts := testsuite.WorkflowTestSuite{}
	env := ts.NewTestWorkflowEnvironment()
	mockWorker := worker.NewMockWorker()
	rt := scriptrt.NewRuntimeWithModules(slogt.New(t), scriptrt.NewModules())
	ms := mockstore.NewMockStore(mockstore.MockStoreData{})

	runner := NewREPLRunner(rt, mockWorker, ms, nil)
	wf := GetREPLWorkflow(runner)
	env.RegisterWorkflowWithOptions(func(ctx workflow.Context, args REPLWorkflowArgs) error {
		ctx = identity.WithIdentityInWorkflow(ctx, identity.Identity{
			Type:      identity.TypeUser,
			SessionID: "repl_invalid",
		})
		return wf(ctx, args)
	}, workflow.RegisterOptions{Name: replWorkflowName})

	env.ExecuteWorkflow(replWorkflowName, REPLWorkflowArgs{UserID: "fallback-user"})
	if !env.IsWorkflowCompleted() {
		t.Fatal("workflow did not complete")
	}
	err := env.GetWorkflowError()
	if err == nil {
		t.Fatal("expected workflow error")
	}
	if !strings.Contains(err.Error(), "invalid propagated identity for REPL workflow") {
		t.Fatalf("workflow error = %v, want invalid propagated identity", err)
	}
}

func TestREPLWorkflow_SessionTrackingInsert(t *testing.T) {
	args := REPLWorkflowArgs{
		UserID:       "test-user-123",
		ClusterID:    "cluster-abc",
		DatacenterID: "dc-west",
		SessionName:  "my-test-session",
	}
	env, tracker := setupREPLTestWithActivityTracking(t, args)

	// Send exit command to complete workflow
	signalMessage(env, "!exit", args.UserID)

	env.RegisterDelayedCallback(func() {
		// Verify insert activity was called with correct args
		if len(tracker.insertCalls) != 1 {
			t.Fatalf("expected 1 insert call, got %d", len(tracker.insertCalls))
		}
		insert := tracker.insertCalls[0]
		if insert.UserID != args.UserID {
			t.Errorf("expected UserID = %q, got %q", args.UserID, insert.UserID)
		}
		if insert.ClusterID != args.ClusterID {
			t.Errorf("expected ClusterID = %q, got %q", args.ClusterID, insert.ClusterID)
		}
		if insert.DatacenterID != args.DatacenterID {
			t.Errorf("expected DatacenterID = %q, got %q", args.DatacenterID, insert.DatacenterID)
		}
		if insert.SessionName != args.SessionName {
			t.Errorf("expected SessionName = %q, got %q", args.SessionName, insert.SessionName)
		}
		if !strings.HasPrefix(insert.WorkflowID, "repl_") {
			t.Errorf("expected WorkflowID to start with 'repl_', got %q", insert.WorkflowID)
		}
		if insert.RunID == "" {
			t.Error("expected RunID to be non-empty")
		}
	}, time.Millisecond*100)

	env.AssertExpectations(t)
}

func TestREPLWorkflow_SessionTrackingCompleted(t *testing.T) {
	args := REPLWorkflowArgs{UserID: "test-user"}
	env, tracker := setupREPLTestWithActivityTracking(t, args)

	// Send exit command to complete workflow
	signalMessage(env, "!exit", args.UserID)

	env.RegisterDelayedCallback(func() {
		// Verify update activity was called with COMPLETED status
		if len(tracker.updateCalls) != 1 {
			t.Fatalf("expected 1 update call, got %d", len(tracker.updateCalls))
		}
		update := tracker.updateCalls[0]
		if update.Status != SessionStatusCompleted {
			t.Errorf("expected Status = %q, got %q", SessionStatusCompleted, update.Status)
		}
		if update.CompletedAt == nil {
			t.Error("expected CompletedAt to be set")
		}
	}, time.Millisecond*100)

	env.AssertExpectations(t)
}

func TestREPLWorkflow_SessionTrackingTimedOut(t *testing.T) {
	args := REPLWorkflowArgs{UserID: "test-user"}
	env, tracker := setupREPLTestWithActivityTracking(t, args)

	// Wait for session timeout
	env.RegisterDelayedCallback(func() {
		// After timeout, verify update activity was called with TIMED_OUT status
		if len(tracker.updateCalls) != 1 {
			t.Fatalf("expected 1 update call, got %d", len(tracker.updateCalls))
		}
		update := tracker.updateCalls[0]
		if update.Status != SessionStatusTimedOut {
			t.Errorf("expected Status = %q, got %q", SessionStatusTimedOut, update.Status)
		}
		if update.CompletedAt == nil {
			t.Error("expected CompletedAt to be set")
		}
	}, sessionTimeout+time.Millisecond*100)

	env.AssertExpectations(t)
}

func TestREPLWorkflow_SessionTrackingMultipleMessages(t *testing.T) {
	args := REPLWorkflowArgs{
		UserID:       "multi-msg-user",
		ClusterID:    "test-cluster",
		DatacenterID: "test-dc",
	}
	env, tracker := setupREPLTestWithActivityTracking(t, args)

	// Execute multiple commands before exit
	signalMessage(env, "x = 42", args.UserID)
	signalMessage(env, "print(x)", args.UserID)
	signalMessage(env, "!help", args.UserID)
	signalMessage(env, "!exit", args.UserID)

	env.RegisterDelayedCallback(func() {
		// Insert should only be called once at start
		if len(tracker.insertCalls) != 1 {
			t.Fatalf("expected 1 insert call, got %d", len(tracker.insertCalls))
		}

		// Update should only be called once at end
		if len(tracker.updateCalls) != 1 {
			t.Fatalf("expected 1 update call, got %d", len(tracker.updateCalls))
		}
		if tracker.updateCalls[0].Status != SessionStatusCompleted {
			t.Errorf("expected Status = %q, got %q", SessionStatusCompleted, tracker.updateCalls[0].Status)
		}
	}, time.Millisecond*200)

	env.AssertExpectations(t)
}

func TestREPLWorkflow_SessionTrackingCancelled(t *testing.T) {
	args := REPLWorkflowArgs{UserID: "test-user"}
	env, tracker := setupREPLTestWithActivityTracking(t, args)

	// Cancel the workflow externally (simulates Temporal cancellation)
	env.RegisterDelayedCallback(func() {
		env.CancelWorkflow()
	}, time.Millisecond*100)

	env.RegisterDelayedCallback(func() {
		if len(tracker.updateCalls) != 1 {
			t.Fatalf("expected 1 update call, got %d", len(tracker.updateCalls))
		}
		update := tracker.updateCalls[0]
		if update.Status != SessionStatusCancelled {
			t.Errorf("expected Status = %q, got %q", SessionStatusCancelled, update.Status)
		}
		if update.CompletedAt == nil {
			t.Error("expected CompletedAt to be set")
		}
	}, time.Millisecond*200)

	env.AssertExpectations(t)
}

func TestREPLWorkflow_MessageSenderTracking(t *testing.T) {
	env, _ := setupREPLTest(t)

	// Send a message from a different user than the session owner
	signalMessage(env, "print('hello')", "other-user")

	env.RegisterDelayedCallback(func() {
		var messages []ChatMessage
		env.QueryWorkflow("messages", &messages)

		// Find the user message
		var userMsg *ChatMessage
		for i := range messages {
			if messages[i].Kind == MessageKindUser {
				userMsg = &messages[i]
				break
			}
		}
		if userMsg == nil {
			t.Fatal("expected a user message")
		}
		if userMsg.UserID != "other-user" {
			t.Errorf("expected UserID = %q, got %q", "other-user", userMsg.UserID)
		}
		if userMsg.UserID == "test-user" {
			t.Error("message should not be attributed to session owner")
		}
	}, time.Millisecond*100)

	env.AssertExpectations(t)
}

// newTenantREPLEnv creates a workflow test environment with a tenant RuntimeBuilder
// that ignores the TOML and always returns a runtime containing the provided modules.
func newTenantREPLEnv(t *testing.T, modules map[string]scriptrt.Module) (*testsuite.TestWorkflowEnvironment, REPLWorkflowArgs) {
	t.Helper()
	ts := testsuite.WorkflowTestSuite{}
	env := ts.NewTestWorkflowEnvironment()
	mockWorker := worker.NewMockWorker()
	logger := slogt.New(t)
	rt := scriptrt.NewRuntimeWithModules(logger, scriptrt.NewModules())
	ms := mockstore.NewMockStore(mockstore.MockStoreData{})

	rb := RuntimeBuilder(func(_ string) (*scriptrt.Runtime, error) {
		moduleOpts := make([]scriptrt.ModuleOptions, 0, len(modules))
		for name, mod := range modules {
			moduleOpts = append(moduleOpts, scriptrt.WithModule(name, mod))
		}
		tenantRT := scriptrt.NewRuntime(logger)
		tenantRT.LoadModules(scriptrt.NewModules(moduleOpts...))
		return tenantRT, nil
	})
	runner := NewREPLRunner(rt, mockWorker, ms, rb)
	wf := GetREPLWorkflow(runner)
	env.RegisterWorkflowWithOptions(wf, workflow.RegisterOptions{Name: replWorkflowName})

	args := REPLWorkflowArgs{
		UserID:      "test-user",
		ConfigTOML:  "[module.test]\n", // non-empty triggers module constructor
		IsMTSession: true,
	}
	env.ExecuteWorkflow(replWorkflowName, args)
	return env, args
}

// fakeTenantModule returns a module exposing a single "greeting" function returning a fixed string.
func fakeTenantModule(response string) scriptrt.Module {
	return scriptrt.ModuleFunc(
		"A test tenant module.",
		func() scriptrt.StarDict {
			return scriptrt.StarDict{
				"greeting": scriptrt.MakeStarFn(
					"Returns a greeting.",
					[]scriptrt.Param{},
					[]scriptrt.Return{{Name: "result", Doc: "The greeting string."}},
					func(_ workflow.Context) (string, error) {
						return response, nil
					},
				),
			}
		},
	)
}

// TestREPLWorkflow_TenantModuleLoaded verifies that a module provided via ConfigTOML +
// RuntimeBuilder is accessible in Starlark and included in completions.
func TestREPLWorkflow_TenantModuleLoaded(t *testing.T) {
	const moduleName = "mymod"
	const greeting = "hello from tenant"

	env, _ := newTenantREPLEnv(t, map[string]scriptrt.Module{
		moduleName: fakeTenantModule(greeting),
	})

	signalMessage(env, fmt.Sprintf("print(%s.greeting())", moduleName), "test-user")

	env.RegisterDelayedCallback(func() {
		var messages []ChatMessage
		env.QueryWorkflow("messages", &messages)
		lastMsg := messages[len(messages)-1]
		if lastMsg.Kind != MessageKindExecutionOutput {
			t.Errorf("expected execution output, got %v", lastMsg.Kind)
		}
		if !strings.Contains(lastMsg.Content, greeting) {
			t.Errorf("expected output to contain %q, got %q", greeting, lastMsg.Content)
		}

		// Completions must include the tenant module.
		var completions string
		env.QueryWorkflow("completions", &completions)
		if !strings.Contains(completions, moduleName) {
			t.Errorf("expected completions to include %q", moduleName)
		}
	}, time.Millisecond*100)

	env.AssertExpectations(t)
}

// TestREPLWorkflow_TenantRuntimeBuildFails verifies that a RuntimeBuilder error
// terminates the workflow instead of falling back to a degraded session.
func TestREPLWorkflow_TenantRuntimeBuildFails(t *testing.T) {
	ts := testsuite.WorkflowTestSuite{}
	env := ts.NewTestWorkflowEnvironment()
	mockWorker := worker.NewMockWorker()
	rt := scriptrt.NewRuntimeWithModules(slogt.New(t), scriptrt.NewModules())
	ms := mockstore.NewMockStore(mockstore.MockStoreData{})

	rb := RuntimeBuilder(func(_ string) (*scriptrt.Runtime, error) {
		return nil, fmt.Errorf("ssh module failed to configure: missing host")
	})
	runner := NewREPLRunner(rt, mockWorker, ms, rb)
	wf := GetREPLWorkflow(runner)
	env.RegisterWorkflowWithOptions(wf, workflow.RegisterOptions{Name: replWorkflowName})

	env.RegisterActivityWithOptions(func(args updateREPLSessionStatusArgs) (*updateREPLSessionStatusResult, error) {
		return &updateREPLSessionStatusResult{}, nil
	}, activity.RegisterOptions{Name: "replserver/update_repl_session_status"})

	args := REPLWorkflowArgs{UserID: "test-user", ConfigTOML: "[module.ssh]\n", IsMTSession: true}
	env.ExecuteWorkflow(replWorkflowName, args)

	if !env.IsWorkflowCompleted() {
		t.Fatal("workflow did not complete")
	}
	err := env.GetWorkflowError()
	if err == nil {
		t.Fatal("expected workflow error from RuntimeBuilder failure")
	}
	if !strings.Contains(err.Error(), "failed to build tenant runtime") {
		t.Fatalf("workflow error = %v, want failed to build tenant runtime", err)
	}
	if !strings.Contains(err.Error(), "ssh module failed to configure") {
		t.Fatalf("workflow error = %v, want wrapped builder error", err)
	}
}
