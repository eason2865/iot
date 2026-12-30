package main

import (
	"database/sql"
	"fmt"
	"net/url"
	"testing"
	"time"

	"iot/internal/contracts"
	"iot/internal/device"
	"iot/internal/pgstore"
	"iot/internal/pgtest"
	"iot/internal/pipeline"
)

func TestAckReplayWithDMLOnlyRole(t *testing.T) {
	fixture := pgtest.Isolated(t)
	admin, schema := fixture.DB, fixture.Schema
	role := schema + "_dml"
	if _, err := admin.Exec("CREATE ROLE " + role + " LOGIN PASSWORD 'regression-only'"); err != nil {
		t.Fatal(err)
	}
	defer func() { _, _ = admin.Exec("DROP OWNED BY " + role); _, _ = admin.Exec("DROP ROLE " + role) }()
	ownerURL, err := url.Parse(fixture.DSN)
	if err != nil {
		t.Fatal(err)
	}
	owner, err := pgstore.OpenPostgresStore(ownerURL.String(), time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	defer owner.Close()
	if _, err = owner.CreateTenantContext(t.Context(), device.Tenant{ID: "t", Name: "test"}); err != nil {
		t.Fatal(err)
	}
	if _, err = owner.CreateDeviceContext(t.Context(), device.Device{TenantID: "t", DeviceID: "d", ProductID: "p", Secret: "example-device-secret"}); err != nil {
		t.Fatal(err)
	}
	command, err := owner.CreateCommandWithKey(t.Context(), "t", "d", "", nil)
	if err != nil {
		t.Fatal(err)
	}
	for _, query := range []string{
		"GRANT USAGE ON SCHEMA " + schema + " TO " + role,
		"GRANT SELECT,INSERT,UPDATE ON commands,command_ack,command_events TO " + role,
		"GRANT USAGE ON SEQUENCE command_ack_id_seq,command_events_id_seq TO " + role,
	} {
		if _, err = admin.Exec(query); err != nil {
			t.Fatal(err)
		}
	}
	ownerURL.User = url.UserPassword(role, "regression-only")
	businessDSN := ownerURL.String()
	store, err := openAckReplayStore(businessDSN)
	if err != nil {
		t.Fatalf("open replay store with DML privileges: %v", err)
	}
	defer store.Close()
	item := pipeline.DeadLetter{SourceTopic: "tenant/t/device/d/ack", Stage: contracts.StageCommandAck}
	payload := []byte(fmt.Sprintf(`{"status":"acked","commandId":%q,"tenantId":"t","deviceId":"d"}`, command.ID))
	if err = replayAck(t.Context(), item, payload, store); !pipeline.IsPermanentAckError(err) {
		t.Fatalf("replay without delivery should be rejected permanently: %v", err)
	}
	{
		notices, err := owner.ClaimCommandsForDispatchContext(t.Context(), 1, time.Minute)
		if err != nil || len(notices) != 1 || notices[0].ID != command.ID {
			t.Fatal(notices, err)
		}
		command = notices[0]
	}
	if _, err = owner.AdmitCommandDelivery(t.Context(), command, time.Minute); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 2; i++ {
		if err = replayAck(t.Context(), item, payload, store); err != nil {
			t.Fatal(err)
		}
	}
	failedCommand, err := owner.CreateCommandWithKey(t.Context(), "t", "d", "", nil)
	if err != nil {
		t.Fatal(err)
	}
	{
		notices, err := owner.ClaimCommandsForDispatchContext(t.Context(), 1, time.Minute)
		if err != nil || len(notices) != 1 || notices[0].ID != failedCommand.ID {
			t.Fatal(notices, err)
		}
		failedCommand = notices[0]
	}
	if _, err = owner.AdmitCommandDelivery(t.Context(), failedCommand, time.Minute); err != nil {
		t.Fatal(err)
	}
	failedPayload := []byte(fmt.Sprintf(`{"status":"failed","commandId":%q,"tenantId":"t","deviceId":"d","errorCode":"BLOCKED","payload":{"reason":"jammed"}}`, failedCommand.ID))
	for i := 0; i < 2; i++ {
		if err = replayAck(t.Context(), item, failedPayload, store); err != nil {
			t.Fatal(err)
		}
	}
	recovered, err := owner.GetCommandContext(t.Context(), failedCommand.ID)
	if err != nil || recovered.Status != contracts.CommandStatusFailed || recovered.Result == nil || recovered.Result.ErrorCode != "BLOCKED" {
		t.Fatalf("failed ACK replay lost result: %+v", recovered)
	}
	got, err := owner.GetCommandContext(t.Context(), command.ID)
	if err != nil || got.Status != contracts.CommandStatusAcked {
		t.Fatalf("ACK not recovered: %+v", got)
	}
	check, err := sql.Open("pgx", businessDSN)
	if err != nil {
		t.Fatal(err)
	}
	defer check.Close()
	if _, err = check.Exec("CREATE TABLE " + schema + ".forbidden (id int)"); err == nil {
		t.Fatal("test role has DDL permission")
	}
	var count int
	if err = check.QueryRow("SELECT COUNT(*) FROM "+schema+".command_events WHERE event_type='acked' AND command_id=$1", command.ID).Scan(&count); err != nil || count != 1 {
		t.Fatalf("audit count=%d err=%v", count, err)
	}
}
