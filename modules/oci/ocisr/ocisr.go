// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package ocisr

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/oracle/oci-go-sdk/v65/cims"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/log"
	"go.temporal.io/sdk/workflow"

	"github.com/dsx-ai-factory/remediation-orchestrator/third_party/starlark-go/starlark"

	"github.com/dsx-ai-factory/remediation-orchestrator/modules/oci"
	"github.com/dsx-ai-factory/remediation-orchestrator/modules/signalstore"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/scriptrt"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/temporalutil"
	"github.com/dsx-ai-factory/remediation-orchestrator/sdk/worker"
)

const (
	ModuleName = "ocisr"
)

// ModuleConfig configures the OCI support request module.
//
//moduleforms:title OCI Support Requests
//moduleforms:summary Opens, closes and tracks OCI support requests
type ModuleConfig struct {
	oci.BaseModuleConfig

	// CimsAPIEndpointOverride sends support request calls to this URL instead
	// of the OCI endpoint. Tests set it.
	CimsAPIEndpointOverride string `toml:"cims_api_endpoint_override" form:"-"`

	// CustomerSupportID is the customer support identifier (CSI) that support
	// requests are filed under.
	CustomerSupportID string `toml:"customer_support_id" form:"required,label=Customer Support ID"`
}

// Dependencies lets onboarding reject an ocisr table without signalstore,
// which holds the signals of the support request poller.
func (ModuleConfig) Dependencies() []string {
	return []string{"signalstore"}
}

func (mc ModuleConfig) Validate() error {
	if err := mc.BaseModuleConfig.Validate(); err != nil {
		return err
	}

	if mc.CustomerSupportID == "" {
		return errors.New("customer support id is required")
	}

	return nil
}

type Module struct {
	store Store

	observeTerminationFn         temporalutil.ExecuteActivityFunc[observeTerminationArgs, observeTerminationResult]
	createIncidentFn             temporalutil.ExecuteActivityFunc[createIncidentArgs, createIncidentResult]
	closeIncidentFn              temporalutil.ExecuteActivityFunc[closeIncidentArgs, closeIncidentResult]
	fetchIncidentsFromOciFn      temporalutil.ExecuteActivityFunc[fetchIncidentsFromOciArgs, fetchIncidentsFromOciResult]
	fetchIncidentsFromDatabaseFn temporalutil.ExecuteActivityFunc[fetchIncidentsFromDatabaseArgs, fetchIncidentsFromDatabaseResult]
	updateIncidentsInDatabaseFn  temporalutil.ExecuteActivityFunc[updateIncidentsInDatabaseArgs, updateIncidentsInDatabaseResult]

	srPollerReg      *signalstore.PollerRegistration
	createSrSignalFn signalstore.CreatePollerSignalFunc
	removeSrSignalFn signalstore.RemovePollerSignalFunc
}

func NewModule(mc *ModuleConfig, w worker.Worker, sig *signalstore.Module, pool *pgxpool.Pool) (*Module, error) {
	if mc == nil {
		return nil, nil
	}

	s, err := NewStore(pool)
	if err != nil {
		return nil, fmt.Errorf("failed to create oci sr store: %w", err)
	}

	activities := &ocisrActivities{
		getIncidentClient: newOCIIncidentClientGetter(mc.BaseModuleConfig, mc.CimsAPIEndpointOverride),
		store:             s,
		tenancyID:         mc.TenancyOCID,
		userID:            mc.UserOCID,
		region:            mc.Region,
		customerSupportID: mc.CustomerSupportID,
	}

	m := &Module{
		store: s,
	}

	m.observeTerminationFn = temporalutil.RegisterActivity(w, ModuleName, "observe_termination", (&terminationObservationStore{pool: pool}).Observe, temporalutil.DefaultFastTimeout)
	m.createIncidentFn = temporalutil.RegisterActivity(w, ModuleName, "create_incident", activities.createIncident, temporalutil.DefaultFastTimeout)
	m.closeIncidentFn = temporalutil.RegisterActivity(w, ModuleName, "close_incident", activities.closeIncident, temporalutil.DefaultFastTimeout)
	m.fetchIncidentsFromOciFn = temporalutil.RegisterActivity(w, ModuleName, "fetch_incidents_from_oci", activities.fetchIncidentsFromOci, temporalutil.Timeout{
		StartToClose:    activityFetchIncidentsStartToCloseTimeout,
		ScheduleToClose: activityFetchIncidentsScheduleToCloseTimeout,
	})
	m.fetchIncidentsFromDatabaseFn = temporalutil.RegisterActivity(w, ModuleName, "fetch_incidents_from_database", activities.fetchIncidentsFromDatabase, temporalutil.DefaultFastTimeout)
	m.updateIncidentsInDatabaseFn = temporalutil.RegisterActivity(w, ModuleName, "update_incidents_in_database", activities.updateIncidentsInDatabase, temporalutil.DefaultFastTimeout)

	m.createSrPoller(w, sig)

	return m, nil
}

func (m *Module) Doc() string {
	return "This module provides utilities for interacting with OCI support requests."
}

func (m *Module) ScheduleSpecs(taskQueue string) []client.ScheduleOptions {
	return []client.ScheduleOptions{m.srPollerReg.ScheduleOptions(taskQueue)}
}

func (m *Module) StarTypes() []scriptrt.StarType {
	return []scriptrt.StarType{
		scriptrt.MakeStarType("A struct that represents an OCI support request or incident.", &supportRequest{}),
		scriptrt.MakeStarType("A struct that represents the state of an OCI support request or incident at some point in time.", &incidentState{}),
		scriptrt.MakeStarType("A struct that represents a change in the state of an OCI support request or incident.", &incidentChangeEvent{}),
	}
}

func (m *Module) ToStarDict() scriptrt.StarDict {
	return scriptrt.StarDict{
		"observe_termination": scriptrt.MakeStarFn(
			"Persist a verified lifecycle observation and measure the uninterrupted observed termination period.",
			[]scriptrt.Param{{Name: "instance_id", Doc: "The verified immutable instance identity."}, {Name: "state", Doc: "The verified lifecycle, or UNKNOWN for an unavailable read."}, {Name: "observed_at", Doc: "The observation timestamp in RFC3339 format."}},
			[]scriptrt.Return{{Name: "observation", Doc: "The first observation time and observed elapsed seconds."}},
			func(ctx workflow.Context, instanceID, state, observedAt string) (map[string]any, error) {
				r, err := m.observeTerminationFn(ctx, observeTerminationArgs{InstanceID: instanceID, State: state, ObservedAt: observedAt}).Get(ctx)
				if err != nil {
					return nil, err
				}
				return map[string]any{"elapsed_seconds": r.ElapsedSeconds, "first_seen": r.FirstSeen}, nil
			},
		),
		"create_request": scriptrt.MakeStarFn(
			"Create a new OCI support request.",
			[]scriptrt.Param{
				{Name: "title", Doc: "The title of the support request."},
				{Name: "description", Doc: "The description of the support request."},
				{Name: "severity", Doc: "The severity of the support request."},
			},
			[]scriptrt.Return{
				{Name: "request", Doc: "The created support request reference."},
			},
			func(t *starlark.Thread, title, description, severity string) (*supportRequest, error) {
				s, err := scriptrt.SessionFromThread(t)
				if err != nil {
					return nil, err
				}
				ctx, ok := scriptrt.TemporalWorkflowContextFromThread(t)
				if !ok {
					return nil, errors.New("cannot call create_request from outside temporal workflow")
				}

				severityEnum, ok := cims.GetMappingCreateTicketDetailsSeverityEnum(severity)
				if !ok {
					return nil, errors.New("invalid severity passed, expected either 'HIGHEST', 'HIGH', 'MEDIUM', 'LOW'")
				}

				result, err := m.createIncidentFn(ctx, createIncidentArgs{
					Title:       title,
					Description: description,
					Severity:    severityEnum,
				}).Get(ctx)
				if err != nil {
					return nil, fmt.Errorf("failed to create OCI service request: %w", err)
				}

				// Create a SupportRequest object with the incident and closeIncidentFn
				return &supportRequest{
					incident:              result.Incident,
					closeIncidentFn:       m.closeIncidentFn,
					createSrSignalFn:      m.createSrSignalFn,
					removeSrSignalFn:      m.removeSrSignalFn,
					rt:                    s.Runtime(),
					onIncidentEventErrors: make([]error, 0),
				}, nil
			},
		),
	}
}

type ocisrActivities struct {
	getIncidentClient func() (ociIncidentClient, error)
	store             Store
	tenancyID         string
	userID            string
	region            string
	customerSupportID string
}

type (
	createIncidentArgs struct {
		Title       string
		Description string
		Severity    cims.CreateTicketDetailsSeverityEnum
	}
	createIncidentResult struct {
		Incident cims.Incident
	}
)

const (
	// this was provided to us by the OCI support team
	contextualDataPayload = "{\"Service Group\":\"Compute\",\"Service\":\"Compute\",\"Service Category\":\"Bare Metal\",\"Subcategory\":\"API Errors (4xx 5xx)\"}"
)

func (a *ocisrActivities) createIncident(ctx context.Context, args createIncidentArgs) (*createIncidentResult, error) {
	l := activity.GetLogger(ctx)

	if args.Title == "" {
		return nil, fmt.Errorf("title is required")
	}

	if args.Description == "" {
		return nil, fmt.Errorf("description is required")
	}

	if args.Severity == "" {
		return nil, fmt.Errorf("severity is required")
	}

	l.Info("Creating incident")
	client, err := a.getIncidentClient()
	if err != nil {
		return nil, err
	}

	payload := contextualDataPayload
	req := cims.CreateIncidentRequest{
		CreateIncidentDetails: cims.CreateIncident{
			CompartmentId: &a.tenancyID,
			Ticket: &cims.CreateTicketDetails{
				Severity:    args.Severity,
				Title:       &args.Title,
				Description: &args.Description,
				ContextualData: &cims.ContextualData{
					Payload: &payload,
				},
			},
			ProblemType: "TECH",
			Csi:         &a.customerSupportID,
		},
		Ocid:       &a.userID,
		Homeregion: &a.region,
	}

	resp, err := client.CreateIncident(ctx, req)
	if err != nil {
		return nil, fmt.Errorf("failed to create oci incident: %w", err)
	}

	i := resp.Incident
	key := *i.Key
	l.Info("Incident created successfully", "IncidentKey", key)

	l.Info("Adding incident to db", "IncidentKey", key)
	tkt := i.Ticket
	var timeCreated, timeUpdated time.Time
	if tkt.TimeCreated != nil {
		timeCreated = time.Unix(int64(*tkt.TimeCreated), 0)
	}
	if tkt.TimeUpdated != nil {
		timeUpdated = time.Unix(int64(*tkt.TimeUpdated), 0)
	}
	if err := a.store.Create(ctx, key, *tkt.Title, i.ProblemType, tkt.LifecycleState, tkt.LifecycleDetails, timeCreated, timeUpdated); err != nil {
		l.Error("failed to add incident to db", "error", err)
		return nil, fmt.Errorf("failed to add incident to db: %w", err)
	}
	l.Info("Incident added to db successfully")

	return &createIncidentResult{
		Incident: i,
	}, nil
}

type (
	closeIncidentArgs struct {
		IncidentKey string
		Comment     string
	}
	closeIncidentResult struct {
		Incident cims.Incident
	}
)

func (a *ocisrActivities) closeIncident(ctx context.Context, args closeIncidentArgs) (*closeIncidentResult, error) {
	l := activity.GetLogger(ctx)
	l = log.With(l, "IncidentKey", args.IncidentKey)

	if args.IncidentKey == "" {
		return nil, fmt.Errorf("incidentKey is required")
	}

	var urd interface{} = cims.UpdateResourceDetails{
		Item: cims.UpdateActivityItemDetails{
			Comments:     &args.Comment,
			ActivityType: cims.UpdateActivityItemDetailsActivityTypeClose,
		},
	}

	l.Info("Updating incident to request closing it")
	client, err := a.getIncidentClient()
	if err != nil {
		return nil, err
	}

	resp, err := client.UpdateIncident(ctx, cims.UpdateIncidentRequest{
		IncidentKey: &args.IncidentKey,
		UpdateIncidentDetails: cims.UpdateIncident{
			Ticket: &cims.UpdateTicketDetails{
				Resource: &urd,
			},
		},
		CompartmentId: &a.tenancyID,
		Ocid:          &a.userID,
		Homeregion:    &a.region,
	})
	if err != nil {
		return nil, fmt.Errorf("failed to close oci incident: %w", err)
	}

	l.Info("Updated incident successfully", "Incident", resp.Incident)
	return &closeIncidentResult{
		Incident: resp.Incident,
	}, nil
}
