// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package history

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/google/uuid"
)

// TestEveryDeclaredEventTypeCanBeWritten writes one record of every declared event type.
//
// The schema decides what can be stored, not this package, so a type declared without the matching
// migration is rejected on every read and write. The canary and the slow-node pipeline shipped that
// way and ran for weeks with no record of their own decisions.
func TestEveryDeclaredEventTypeCanBeWritten(t *testing.T) {
	ctx := t.Context()
	mod, err := NewModuleForTest(t)
	if err != nil {
		t.Fatalf("couldn't instantiate module: %v", err)
	}

	runID := uuid.New().String()
	for _, eventType := range EventTypes() {
		t.Run(eventType, func(t *testing.T) {
			err := mod.BatchInsert(ctx, []*NodeHistory{
				{
					Hostname:   "xpu-h100-0000",
					RunID:      runID,
					WorkflowID: "wf-" + eventType,
					EventType:  eventType,
				},
			})
			if err != nil {
				t.Fatalf("%s is declared but the database will not store it, so every read and write of it fails: %v", eventType, err)
			}
		})
	}
}

// TestEveryEnumValueHasAGoConstant is the other direction, so the two really do agree.
//
// A value added to the enum by a migration but never declared here is invisible: nothing writes it,
// and ValidateEventType turns it away, so a script filtering on a name the database accepts is told
// it does not exist.
func TestEveryEnumValueHasAGoConstant(t *testing.T) {
	ctx := t.Context()
	mod, err := NewModuleForTest(t)
	if err != nil {
		t.Fatalf("couldn't instantiate module: %v", err)
	}

	// Unfiltered, unlike DistinctEventTypes, which only returns values that have rows and so would
	// find nothing on a fresh database.
	rows, err := mod.pool.Query(ctx, `SELECT unnest(enum_range(NULL::node_history_event_type))::text`)
	if err != nil {
		t.Fatalf("couldn't read the enum: %v", err)
	}
	defer rows.Close()

	for rows.Next() {
		var eventType string
		if err := rows.Scan(&eventType); err != nil {
			t.Fatalf("couldn't scan an enum value: %v", err)
		}
		if !eventTypes[eventType] {
			t.Errorf("the database accepts %s but no Go constant declares it, so it can never be written or read", eventType)
		}
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("couldn't read the enum: %v", err)
	}
}

// TestCanaryEventsCarryNoBreakfixID writes the canary and slow-node events for a node that has been
// through breakfix before.
//
// insert assigns a breakfix_id to anything it does not recognise, either the node's last one or a
// fresh sequence value. Neither fits these events: the canary and the slow-node pipeline run
// outside breakfix, so one would file them under a breakfix that closed long ago and the other
// would invent a breakfix with a single event in it, which the integrity check reports as orphaned.
func TestCanaryEventsCarryNoBreakfixID(t *testing.T) {
	ctx := t.Context()
	mod, err := NewModuleForTest(t)
	if err != nil {
		t.Fatalf("couldn't instantiate module: %v", err)
	}

	const hostname = "xpu-h100-0001"
	canaryEvents := []string{
		ROUTED_TO_POOR_PERFORMERS,
		SLOW_NODES_TESTING,
		SLOW_NODES_RELEASED,
		SLOW_NODES_TEST_FAILED,
		SLOW_NODES_TEST_DISCARDED,
		SLOW_NODES_REVIEW_PENDING,
	}

	records := []*NodeHistory{{Hostname: hostname, EventType: ENTERED_BREAKFIX, WorkflowID: "wf-breakfix"}}
	for _, eventType := range canaryEvents {
		records = append(records, &NodeHistory{Hostname: hostname, EventType: eventType, WorkflowID: "wf-canary"})
	}
	if err = mod.BatchInsert(ctx, records); err != nil {
		t.Fatalf("couldn't insert: %v", err)
	}

	_, stored, err := mod.Query(ctx, QueryConditions{Limit: 100})
	if err != nil {
		t.Fatalf("couldn't query: %v", err)
	}

	seen := 0
	for _, record := range stored {
		if record.EventType == ENTERED_BREAKFIX {
			if record.BreakfixID == 0 {
				t.Fatal("the breakfix event got no breakfix ID, so this test proves nothing")
			}
			continue
		}
		seen++
		if record.BreakfixID != 0 {
			t.Errorf("%s was filed under breakfix %d; it belongs to no breakfix", record.EventType, record.BreakfixID)
		}
	}
	if seen != len(canaryEvents) {
		t.Errorf("checked %d events, expected %d", seen, len(canaryEvents))
	}
}

// TestValidateEventType covers the guard record_v2 and last_event call before they schedule an
// activity.
func TestValidateEventType(t *testing.T) {
	if err := ValidateEventType(ENTERED_BREAKFIX); err != nil {
		t.Fatalf("a declared event type was rejected: %v", err)
	}

	err := ValidateEventType("SLOW_NODES_TYPOED")
	if err == nil {
		t.Fatal("an undeclared event type was accepted, so it would fail in the database instead")
	}
	// The message has to name the value and say what is missing: the caller is usually a script
	// author who has no reason to know the column is an enum.
	for _, want := range []string{"SLOW_NODES_TYPOED", "migration"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("error message is missing %q: %v", want, err)
		}
	}

	if err := ValidateEventTypes([]string{ENTERED_BREAKFIX, "SLOW_NODES_TYPOED"}); err == nil {
		t.Fatal("a filter list containing an undeclared event type was accepted")
	}
}

// TestEveryDeclaredEventTypeIsExposedToStarlark pins the Starlark bindings to the declared types.
//
// ToStarDict is written out by hand beside the declarations, so a new type is easy to declare and
// forget to bind. Scripts reach for these as history.<TYPE>, and a missing one is an attribute
// error at run time rather than a build failure.
func TestEveryDeclaredEventTypeIsExposedToStarlark(t *testing.T) {
	exposed := (&Module{}).ToStarDict()
	for _, eventType := range EventTypes() {
		if _, ok := exposed[eventType]; !ok {
			t.Errorf("%s is declared but not in ToStarDict, so history.%s is undefined in scripts", eventType, eventType)
		}
	}
}

// TestParseArgsChecksEventTypeFilters covers the query-string filters on the listing endpoints.
//
// Both lists reach the database inside an event_type IN clause, so a typo used to come back as a
// Postgres enum error and a 500. The caller sent a bad request, so it should read as one.
func TestParseArgsChecksEventTypeFilters(t *testing.T) {
	parse := func(query string) error {
		_, err := apiParseArgs(httptest.NewRequest(http.MethodGet, "/api/v1/history/query?"+query, nil))
		return err
	}

	// Lower case is legal, so the check has to run after the upper-casing.
	if err := parse("event_types=exited_breakfix&excluded_event_types=seen"); err != nil {
		t.Fatalf("declared event types were rejected: %v", err)
	}
	if err := parse(""); err != nil {
		t.Fatalf("no filter at all was rejected: %v", err)
	}

	for _, query := range []string{
		"event_types=SLOW_NODES_TYPOED",
		"excluded_event_types=SLOW_NODES_TYPOED",
	} {
		if err := parse(query); err == nil {
			t.Errorf("%s was accepted, so it would fail in the database instead", query)
		}
	}
}

// TestEventsByTypeOverTimeChecksEventTypeFilters covers the same filter on the charting endpoint.
//
// The listing endpoints upper-case before checking, which is what makes a lower-case query string
// legal there. This endpoint has to agree, or the same filter reads one way on the chart and
// another on the table. The requested window is empty, so no bucket is built and the check is all
// that runs.
func TestEventsByTypeOverTimeChecksEventTypeFilters(t *testing.T) {
	mod := newModuleWithoutDB(t)
	status := func(eventTypes string) int {
		target := "/api/v1/history/events_by_type_over_time" +
			"?from=2023-01-01T12:00:00Z&to=2023-01-01T12:00:00Z&event_types=" + eventTypes
		recorder := httptest.NewRecorder()
		mod.apiEventsByTypeOverTime(recorder, httptest.NewRequest(http.MethodGet, target, nil))
		return recorder.Code
	}

	if got := status("exited_breakfix,seen"); got != http.StatusOK {
		t.Errorf("lower-case event types answered %d, want %d, so a filter the listing endpoints accept fails here", got, http.StatusOK)
	}
	if got := status("SLOW_NODES_TYPOED"); got != http.StatusBadRequest {
		t.Errorf("an undeclared event type answered %d, want %d", got, http.StatusBadRequest)
	}
}
