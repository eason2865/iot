package console

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/sha256"
	"database/sql"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/types/known/emptypb"

	"iot/internal/contracts"
	inventory "iot/internal/device"
	"iot/internal/ota"
	"iot/internal/pgstore"
	"iot/internal/productmodel"
	pb "iot/proto/core/v1"
)

func TestBatchedOTA(t *testing.T) {
	db, dsn := isolatedConsoleDB(t)
	store, err := pgstore.OpenPostgresStore(dsn, time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	ctx := t.Context()
	_, err = store.CreateTenantContext(ctx, inventory.Tenant{ID: "t", Name: "Tests"})
	if err != nil {
		t.Fatal(err)
	}
	pub, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	pub64 := base64.StdEncoding.EncodeToString(pub)
	keys, _ := json.Marshal(map[string]map[string]string{"t": {productmodel.VehicleProduct: pub64, productmodel.StorageProduct: pub64, "field-gateway": pub64}, "other": {"field-gateway": pub64}})
	service, err := ota.New(store.OTA(), string(keys), store.AuthenticateDeviceContext, store.NotifyOTA)
	if err != nil {
		t.Fatal(err)
	}
	conn := testCoreConnection(t, store, func(gs *grpc.Server) { pb.RegisterOTAServiceServer(gs, service) })
	runctx, stop := context.WithCancel(ctx)
	done := make(chan struct{})
	go func() { defer close(done); service.Run(runctx) }()
	defer func() { stop(); <-done }()
	g := gateway{mux: http.NewServeMux(), deviceMux: http.NewServeMux(), ota: pb.NewOTAServiceClient(conn), fleet: pb.NewFleetServiceClient(conn), db: db}
	g.registerFleet()
	g.registerOTA()
	g.registerOTADevices()
	grant := Grant{Write: true, RegisterDevices: true}
	secret := "test-only-device-secret"
	call := func(method, path, data string, want int) string {
		t.Helper()
		actor := person{name: "tester", account: account{Access: Access{Tenants: map[string]Grant{"t": grant}}}}
		req := httptest.NewRequestWithContext(context.WithValue(ctx, personKey{}, actor), method, path, strings.NewReader(data))
		w := httptest.NewRecorder()
		if strings.HasPrefix(path, "/device-api") {
			req.SetBasicAuth("t", secret)
			g.deviceMux.ServeHTTP(w, req)
		} else {
			g.mux.ServeHTTP(w, req)
		}
		if w.Code != want {
			t.Fatalf("%s %s: got %d want %d: %s", method, path, w.Code, want, w.Body.String())
		}
		return w.Body.String()
	}
	const base = "/console/api/tenants/t/fleet/ota"
	poll := func(d, v string, want int) *pb.OTAAssignment {
		t.Helper()
		raw := call("POST", "/device-api/v1/tenants/t/devices/"+d+"/ota/poll", fmt.Sprintf(`{"hardware":"H1","version":%q}`, v), want)
		a := new(pb.OTAAssignment)
		if want == 200 {
			if err := protojson.Unmarshal([]byte(raw), a); err != nil {
				t.Fatal(err)
			}
		}
		return a
	}
	report := func(d, j, body string, want int) {
		t.Helper()
		call("POST", "/device-api/v1/tenants/t/devices/"+d+"/ota/jobs/"+j+"/report", body, want)
	}
	detail := func(j string) *pb.RolloutDetail {
		t.Helper()
		v := new(pb.RolloutDetail)
		if err := protojson.Unmarshal([]byte(call("GET", base+"/jobs/"+j, "", 200)), v); err != nil {
			t.Fatal(err)
		}
		return v
	}
	signedManifest := func(tenant, p string) *pb.Firmware {
		t.Helper()
		sum := sha256.Sum256([]byte("sample"))
		f := &pb.Firmware{Product: p, Hardware: "H1", FromVersion: "1.0", Version: "2.0", Url: "https://firmware.example/immutable.bin", Size: 6, Sha256: hex.EncodeToString(sum[:])}
		f.Signature = base64.StdEncoding.EncodeToString(ed25519.Sign(priv, ota.SigningBytes(tenant, f)))
		return f
	}
	release := func(p string) string {
		t.Helper()
		f := signedManifest("t", p)
		b, _ := protojson.Marshal(f)
		call("POST", base+"/firmware", strings.Replace(string(b), "H1", "H2", 1), 422)
		call("POST", base+"/firmware", string(b), 204)
		h := sha256.Sum256(ota.SigningBytes("t", f))
		return hex.EncodeToString(h[:])
	}
	evID, batteryID := release(productmodel.VehicleProduct), release(productmodel.StorageProduct)
	t.Run("identical retry and conflicting signature after rotation", func(t *testing.T) {
		list, err := service.ListFirmware(ctx, &pb.OTAListRequest{Tenant: "t"})
		if err != nil {
			t.Fatal(err)
		}
		var f *pb.Firmware
		for _, item := range list.Items {
			if item.Id == evID {
				f = item.Firmware
			}
		}
		if f == nil {
			t.Fatal("missing vehicle firmware")
		}
		req := &pb.PublishFirmwareRequest{Tenant: "t", Firmware: f}
		if _, err := service.PublishFirmware(ctx, req); err != nil {
			t.Fatal(err)
		}
		pubB, privB, err := ed25519.GenerateKey(rand.Reader)
		if err != nil {
			t.Fatal(err)
		}
		keysB, _ := json.Marshal(map[string]map[string]string{"t": {f.Product: base64.StdEncoding.EncodeToString(pubB)}})
		rotated, err := ota.New(store.OTA(), string(keysB), store.AuthenticateDeviceContext, store.NotifyOTA)
		if err != nil {
			t.Fatal(err)
		}
		f.Signature = base64.StdEncoding.EncodeToString(ed25519.Sign(privB, ota.SigningBytes("t", f)))
		if _, err := rotated.PublishFirmware(ctx, req); status.Code(err) != codes.Aborted {
			t.Fatalf("different signature: %v", err)
		}
		var saved string
		if err := db.QueryRow(`SELECT manifest->>'signature' FROM ota_firmware WHERE tenant='t' AND id=$1`, evID).Scan(&saved); err != nil {
			t.Fatal(err)
		}
		f.Signature = saved
		if err := ota.VerifyManifest("t", f, pub); err != nil {
			t.Fatal(err)
		}
	})

	for _, d := range []string{"car-a", "car-b", "car-c", "battery-a", "battery-b"} {
		p := productmodel.VehicleProduct
		if strings.HasPrefix(d, "battery") {
			p = productmodel.StorageProduct
		}
		err = store.ImportFleetDevices(ctx, "t", []inventory.Registration{{DeviceID: d, ProductID: p, Secret: secret, SiteID: "depot"}})
		if err != nil {
			t.Fatal(err)
		}
		if poll(d, "1.0", 200).JobId != "" {
			t.Fatal("unexpected assignment")
		}
	}
	secret = "incorrect-secret"
	poll("car-a", "1.0", 401)
	secret = "test-only-device-secret"
	newJob := func(f string, devices []string, size int, want int) string {
		t.Helper()
		id := uuid.NewString()
		b, _ := json.Marshal(map[string]any{"id": id, "firmwareId": f, "devices": devices, "batchSize": size, "failureLimit": 1, "batchTimeoutMinutes": 60})
		call("POST", base+"/jobs", string(b), want)
		if want == 204 {
			call("POST", base+"/jobs", string(b), 204)
		}
		return id
	}
	grant.RegisterDevices = false
	newJob(evID, []string{"car-a"}, 1, 403)
	grant.RegisterDevices = true
	newJob(evID, []string{"car-a", "battery-a"}, 1, 409)
	t.Run("inventory changes before creation acquires its lock", func(t *testing.T) {
		run, cancel := context.WithTimeout(ctx, 4*time.Second)
		defer cancel()
		tx, err := db.BeginTx(run, nil)
		if err != nil {
			t.Fatal(err)
		}
		defer tx.Rollback()
		var pid int
		if err := tx.QueryRowContext(run, `UPDATE ota_inventory SET version='1.1' WHERE tenant='t' AND device='car-a' RETURNING pg_backend_pid()`).Scan(&pid); err != nil {
			t.Fatal(err)
		}
		done := make(chan error, 1)
		go func() {
			_, err := g.ota.CreateRollout(run, &pb.CreateRolloutRequest{Tenant: "t", Id: uuid.NewString(), FirmwareId: evID, Devices: []string{"car-a"}, BatchSize: 1, FailureLimit: 1, BatchTimeoutMinutes: 60})
			done <- err
		}()
		for {
			var blocked bool
			if err := db.QueryRowContext(run, `SELECT EXISTS (SELECT 1 FROM pg_stat_activity WHERE $1=ANY(pg_blocking_pids(pid)) AND query LIKE '%ota_inventory%')`, pid).Scan(&blocked); err != nil {
				t.Fatal(err)
			}
			if blocked {
				break
			}
			select {
			case err := <-done:
				t.Fatalf("creation bypassed inventory lock: %v", err)
			case <-time.After(10 * time.Millisecond):
			}
		}
		if err := tx.Commit(); err != nil {
			t.Fatal(err)
		}
		if err := <-done; status.Code(err) != codes.Aborted {
			t.Fatalf("expected version conflict: %v", err)
		}
	})
	poll("car-a", "1.0", 200)
	ev := newJob(evID, []string{"car-b", "car-a", "car-c"}, 1, 204)
	bat := newJob(batteryID, []string{"battery-b", "battery-a"}, 1, 204)
	newJob(evID, []string{"car-a"}, 1, 409)
	waitUntil := func(check func() bool) {
		t.Helper()
		until := time.Now().Add(15 * time.Second)
		for time.Now().Before(until) {
			if check() {
				return
			}
			time.Sleep(100 * time.Millisecond)
		}
		t.Fatal("timed out")
	}
	waitUntil(func() bool {
		var n int
		err := db.QueryRow(`SELECT count(*) FROM commands WHERE payload->>'action'='ota.check'`).Scan(&n)
		return err == nil && n == 2
	})
	if poll("car-a", "1.0", 200).JobId != "" || poll("car-b", "1.0", 200).JobId != ev || poll("car-b", "1.0", 200).JobId != ev || poll("battery-b", "1.0", 200).JobId != bat {
		t.Fatal("batch/claim mismatch")
	}
	report("car-b", ev, `{"status":"failed","detail":"signature rejected"}`, 204)
	report("car-b", ev, `{"status":"failed","detail":"signature rejected"}`, 204)
	if detail(ev).Rollout.Status != "paused" || poll("car-a", "1.0", 200).JobId != "" {
		t.Fatal("failed batch did not pause")
	}
	control := func(id, action string, rev int32, want int) {
		t.Helper()
		call("POST", base+"/jobs/"+id+"/control", fmt.Sprintf(`{"action":%q,"revision":%d}`, action, rev), want)
	}
	control(ev, "resume", 1, 409)
	control(ev, "resume", detail(ev).Rollout.Revision, 204)
	if poll("car-a", "1.0", 200).JobId != ev {
		t.Fatal("second batch not released")
	}
	success := func(d, j string) {
		t.Helper()
		report(d, j, `{"status":"succeeded","runningVersion":"2.0","selfTestPassed":true}`, 409)
		report(d, j, `{"status":"installing"}`, 409)
		report(d, j, `{"status":"installing","installReady":true}`, 204)
		report(d, j, `{"status":"succeeded","runningVersion":"1.0","selfTestPassed":true}`, 409)
		report(d, j, `{"status":"succeeded","runningVersion":"2.0","selfTestPassed":true}`, 204)
		report(d, j, `{"status":"succeeded","runningVersion":"2.0","selfTestPassed":true}`, 204)
	}
	success("car-a", ev)
	if poll("car-c", "1.1", 200).JobId != "" || detail(ev).Rollout.Status != "paused" {
		t.Fatal("late incompatible source version accepted")
	}
	control(ev, "resume", detail(ev).Rollout.Revision, 204)
	if detail(ev).Rollout.Status != "completed_with_failures" {
		t.Fatal(detail(ev))
	}
	success("battery-b", bat)
	control(bat, "pause", detail(bat).Rollout.Revision, 204)
	if poll("battery-a", "1.0", 200).JobId != "" {
		t.Fatal("paused job claimed")
	}
	control(bat, "resume", detail(bat).Rollout.Revision, 204)
	if poll("battery-a", "1.0", 200).JobId != bat {
		t.Fatal("missing storage batch")
	}
	success("battery-a", bat)
	if detail(bat).Rollout.Status != "completed" {
		t.Fatal(detail(bat))
	}
	expired := newJob(evID, []string{"car-b"}, 1, 204)
	_, err = db.Exec(`UPDATE ota_targets SET deadline=now()-interval '1 second' WHERE job=$1`, expired)
	if err != nil {
		t.Fatal(err)
	}
	waitUntil(func() bool { return detail(expired).Rollout.Status == "paused" })
	control(expired, "cancel", detail(expired).Rollout.Revision, 204)
	// A confirmation covers the target outcomes in the detail the operator reviewed.
	for _, outcome := range []string{"failed", "expired"} {
		devices := []string{outcome + "-a", outcome + "-b", outcome + "-c"}
		for _, device := range devices {
			if err := store.ImportFleetDevices(ctx, "t", []inventory.Registration{{DeviceID: device, ProductID: productmodel.VehicleProduct, Secret: secret, SiteID: "depot"}}); err != nil {
				t.Fatal(err)
			}
			poll(device, "1.0", 200)
		}
		job := newJob(evID, devices, 2, 204)
		for _, d := range devices[:2] {
			if poll(d, "1.0", 200).JobId != job {
				t.Fatal("first batch was not claimed")
			}
		}
		const failure = `{"status":"failed","detail":"install failed"}`
		report(devices[0], job, failure, 204)
		reviewed := detail(job).Rollout
		if reviewed.Status != "paused" {
			t.Fatalf("first failure: %v", reviewed)
		}
		if outcome == "failed" {
			report(devices[1], job, failure, 204)
		} else {
			if _, err := db.Exec(`UPDATE ota_targets SET deadline=now()-interval '1 second' WHERE job=$1 AND device=$2`, job, devices[1]); err != nil {
				t.Fatal(err)
			}
			waitUntil(func() bool { return detail(job).Targets[1].Status == "expired" })
		}
		control(job, "resume", reviewed.Revision, 409)
		current := detail(job)
		if current.Rollout.Status != "paused" || current.Rollout.Revision <= reviewed.Revision || current.Targets[1].Status != outcome || poll(devices[2], "1.0", 200).JobId != "" {
			t.Fatalf("stale confirmation changed batch: %v", current)
		}
		// A duplicate of the first failure must not invalidate the fresh review.
		report(devices[0], job, failure, 204)
		control(job, "resume", current.Rollout.Revision, 204)
		if poll(devices[2], "1.0", 200).JobId != job {
			t.Fatal("reviewed batch not released")
		}
	}
	t.Run("download deadline passes while waiting for the target lock", func(t *testing.T) {
		const device = "car-download-deadline"
		if err := store.ImportFleetDevices(ctx, "t", []inventory.Registration{{DeviceID: device, ProductID: productmodel.VehicleProduct, Secret: secret, SiteID: "depot"}}); err != nil {
			t.Fatal(err)
		}
		poll(device, "1.0", 200)
		job := newJob(evID, []string{device}, 1, 204)
		checkOTAAfterLockWait(t, db, g.deviceMux, job, device, secret, "download")
	})
	t.Run("installation deadline passes while waiting for the rollout lock", func(t *testing.T) {
		const device = "car-deadline"
		if err := store.ImportFleetDevices(ctx, "t", []inventory.Registration{{DeviceID: device, ProductID: productmodel.VehicleProduct, Secret: secret, SiteID: "depot"}}); err != nil {
			t.Fatal(err)
		}
		poll(device, "1.0", 200)
		job := newJob(evID, []string{device}, 1, 204)
		if poll(device, "1.0", 200).JobId != job {
			t.Fatal("missing OTA assignment")
		}
		checkOTAAfterLockWait(t, db, g.deviceMux, job, device, secret, "install")
	})
	// Two concurrent operators select the same terminal. Exactly one job can claim it.
	type attempt struct {
		id  string
		err error
	}
	start := make(chan struct{})
	attempts := make(chan attempt, 2)
	for range 2 {
		go func() {
			<-start
			id := uuid.NewString()
			_, err := g.ota.CreateRollout(ctx, &pb.CreateRolloutRequest{Tenant: "t", Id: id, FirmwareId: evID, Devices: []string{"car-b"}, BatchSize: 1, FailureLimit: 1, BatchTimeoutMinutes: 60})
			attempts <- attempt{id, err}
		}()
	}
	close(start)
	winner := ""
	conflicts := 0
	for range 2 {
		a := <-attempts
		switch status.Code(a.err) {
		case codes.OK:
			winner = a.id
		case codes.Aborted:
			conflicts++
		default:
			t.Fatal(a.err)
		}
	}
	if conflicts != 1 || winner == "" || poll("car-b", "1.0", 200).JobId != winner {
		t.Fatal("overlapping concurrent OTA jobs")
	}
	control(winner, "cancel", detail(winner).Rollout.Revision, 204)
	newJob(evID, []string{"car-b"}, 1, 409)
	report("car-b", winner, `{"status":"failed","detail":"取消后报告现场回滚"}`, 204)
	newJob(evID, []string{"car-b"}, 1, 204)
	call("GET", "/console/api/tenants/other/fleet/ota/jobs", "", 403)

	// The same custom product has devices bound to different immutable versions.
	const product = "field-gateway"
	const models = "/console/api/tenants/t/fleet/models"
	publishModel := func(version int, capability string) {
		t.Helper()
		call("POST", models, fmt.Sprintf(`{"id":"field-gateway","label":"现场网关","version":%d,%s"metrics":[{"key":"temperature","label":"温度","min":0,"max":100}]}`, version, capability), 204)
	}
	enroll := func(device string) {
		t.Helper()
		if err := store.ImportFleetDevices(ctx, "t", []inventory.Registration{{DeviceID: device, ProductID: product, Secret: secret, SiteID: "depot"}}); err != nil {
			t.Fatal(err)
		}
	}
	publishModel(1, "")
	enroll("gateway-old")
	f, err := protojson.Marshal(signedManifest("t", product))
	if err != nil {
		t.Fatal(err)
	}
	call("POST", base+"/firmware", string(f), 422)
	publishModel(2, `"supportsOta":true,`)
	enroll("gateway-a")
	enroll("gateway-b")
	enroll("retire-canary")
	enroll("retire-next")
	enroll("retire-later")
	publishModel(3, `"supportsOta":false,`)
	enroll("gateway-new")
	definition := call("GET", models+"/"+product+"/versions/2", "", 200)
	var model productmodel.Model
	if err := json.Unmarshal([]byte(definition), &model); err != nil || !model.SupportsOTA {
		t.Fatalf("missing capability in published definition: %s", definition)
	}
	if _, err := service.PublishFirmware(ctx, &pb.PublishFirmwareRequest{Tenant: "other", Firmware: signedManifest("other", product)}); status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("another tenant could use this tenant's model: %v", err)
	}
	custom := release(product)
	poll("gateway-old", "1.0", 422)
	poll("gateway-new", "1.0", 422)
	poll("gateway-a", "1.0", 200)
	poll("gateway-b", "1.0", 200)
	if _, err := db.Exec(`INSERT INTO ota_inventory(tenant,device,hardware,version) VALUES('t','gateway-old','H1','1.0')`); err != nil {
		t.Fatal(err)
	}
	inventory := call("GET", base+"/inventory", "", 200)
	if strings.Contains(inventory, "gateway-old") || !strings.Contains(inventory, "gateway-a") {
		t.Fatalf("inventory ignored bound model version: %s", inventory)
	}
	call("GET", "/console/api/tenants/t/fleet/devices/gateway-old/firmware", "", 404)
	call("GET", "/console/api/tenants/t/fleet/devices/gateway-a/firmware", "", 200)
	for _, tc := range []struct {
		query string
		a, b  bool
	}{
		{custom, true, true}, {custom + "&after=gateway-a", false, true}, {custom + "&devicePrefix=gateway-b", false, true}, {batteryID, false, false}, {"missing", false, false},
	} {
		got := call("GET", base+"/inventory?firmwareId="+tc.query, "", 200)
		if strings.Contains(got, "gateway-a") != tc.a || strings.Contains(got, "gateway-b") != tc.b || strings.Contains(got, "gateway-old") {
			t.Fatalf("filter %s: %s", tc.query, got)
		}
	}
	// Unrelated hardware must not consume a slot in either filtered page.
	if _, err := db.Exec(`WITH registered AS (
 INSERT INTO devices(tenant_id,device_id,product_id,model_version,secret_hash)
 SELECT tenant_id,'candidate-'||lpad(i::text,3,'0'),product_id,model_version,secret_hash
 FROM devices CROSS JOIN generate_series(1,102)i WHERE tenant_id='t' AND device_id='gateway-a'
 RETURNING tenant_id,device_id)
 INSERT INTO ota_inventory(tenant,device,hardware,version)
 SELECT tenant_id,device_id,case when right(device_id,1)::int%2=0 then 'H1' else 'H2' end,'1.0' FROM registered`); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		after, next, first string
		size               int
	}{
		{"", "candidate-100", "candidate-002", 50},
		{"candidate-002", "", "candidate-004", 50},
		{"candidate-100", "", "candidate-102", 1},
	} {
		var page struct {
			Items []struct{ Device string }
			Next  string
		}
		raw := call("GET", base+"/inventory?firmwareId="+custom+"&devicePrefix=candidate-&after="+tc.after, "", 200)
		if err := json.Unmarshal([]byte(raw), &page); err != nil || len(page.Items) != tc.size || page.Next != tc.next || page.Items[0].Device != tc.first {
			t.Fatalf("filtered inventory after %q: %s", tc.after, raw)
		}
	}
	newJob(custom, []string{"gateway-a", "gateway-old"}, 1, 409)
	job := newJob(custom, []string{"gateway-b", "gateway-a"}, 1, 204)
	if got := call("GET", base+"/inventory?firmwareId="+custom, "", 200); strings.Contains(got, "gateway-") {
		t.Fatal("active targets remained selectable", got)
	}
	if poll("gateway-a", "1.0", 200).JobId != "" || poll("gateway-b", "1.0", 200).JobId != job {
		t.Fatal("wrong custom product canary")
	}
	modbus := contracts.AccessProfile{ProductID: product, Protocol: contracts.ProtocolModbusTCP, UnitID: 1, Registers: []contracts.RegisterMapping{{Metric: "temperature", Table: "input", Encoding: "uint16", Scale: 1}}}
	for _, device := range []string{"gateway-a", "gateway-b"} {
		if err := store.SetDeviceAccess(ctx, "t", device, modbus); !errors.Is(err, contracts.ErrConfigConflict) || !strings.Contains(err.Error(), job) {
			t.Fatalf("OTA %s accepted switch or missed job: %v", device, err)
		}
	}
	success("gateway-b", job)
	if poll("gateway-a", "1.0", 200).JobId != job {
		t.Fatal("second custom product batch was not released")
	}
	success("gateway-a", job)
	if detail(job).Rollout.Status != "completed" {
		t.Fatal(detail(job))
	}

	if err := store.SetDeviceAccess(ctx, "t", "gateway-b", modbus); err != nil {
		t.Fatalf("switch after OTA completion: %v", err)
	}
	for _, id := range []string{"retire-canary", "retire-next", "retire-later"} {
		poll(id, "1.0", 200)
	}
	retiring := newJob(custom, []string{"retire-canary", "retire-next", "retire-later"}, 1, 204)
	retire := func(device string) {
		t.Helper()
		call("PATCH", "/console/api/tenants/t/fleet/devices/"+device, `{"revision":1,"lifecycle":"retired"}`, 204)
	}
	retire("retire-later")
	retire("retire-canary")
	if detail(retiring).Rollout.Status != "paused" {
		t.Fatal(detail(retiring))
	}
	control(retiring, "resume", detail(retiring).Rollout.Revision, 204)
	if poll("retire-next", "1.0", 200).JobId != retiring {
		t.Fatal("second batch blocked after retirement")
	}
	report("retire-next", retiring, `{"status":"installing","installReady":true}`, 204)
	retire("retire-next")
	control(retiring, "resume", detail(retiring).Rollout.Revision, 204)
	result := detail(retiring)
	if result.Rollout.Status != "completed_with_failures" || result.Targets[0].Status != "failed" || result.Targets[1].Status != "failed" || result.Targets[2].Status != "cancelled" {
		t.Fatal(result)
	}
}

func checkOTAAfterLockWait(t *testing.T, db *sql.DB, handler http.Handler, job, device, secret, action string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	var pid int
	base := "/device-api/v1/tenants/t/devices/" + device + "/ota"
	path, body := base+"/jobs/"+job+"/report", `{"status":"installing","installReady":true}`
	lock := `SELECT pg_backend_pid() FROM ota_rollouts WHERE tenant='t' AND id=$1 FOR UPDATE`
	pattern := "%FOR UPDATE OF r%"
	if action == "download" {
		lock = `SELECT pg_backend_pid() FROM ota_targets WHERE tenant='t' AND job=$1 FOR UPDATE`
		pattern = "%ota_targets%"
		path, body = base+"/poll", `{"hardware":"H1","version":"1.0"}`
	}
	if err := tx.QueryRowContext(ctx, lock, job).Scan(&pid); err != nil {
		t.Fatal(err)
	}
	req := httptest.NewRequestWithContext(ctx, "POST", path, strings.NewReader(body))
	req.SetBasicAuth("t", secret)
	done := make(chan *httptest.ResponseRecorder, 1)
	go func() {
		w := httptest.NewRecorder()
		handler.ServeHTTP(w, req)
		done <- w
	}()
	// Move the deadline only once PostgreSQL confirms the report is waiting.
	for {
		var blocked bool
		if err := db.QueryRowContext(ctx, `SELECT EXISTS (SELECT 1 FROM pg_stat_activity WHERE $1=ANY(pg_blocking_pids(pid)) AND query LIKE $2)`, pid, pattern).Scan(&blocked); err != nil {
			t.Fatal(err)
		}
		if blocked {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if _, err := tx.ExecContext(ctx, `UPDATE ota_targets SET deadline=clock_timestamp() WHERE tenant='t' AND job=$1 AND device=$2`, job, device); err != nil {
		t.Fatal(err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	select {
	case w := <-done:
		if action == "download" {
			var assignment pb.OTAAssignment
			if w.Code != 200 || protojson.Unmarshal(w.Body.Bytes(), &assignment) != nil || assignment.JobId != "" || assignment.Firmware != nil {
				t.Fatalf("expired download returned HTTP %d: %s", w.Code, w.Body)
			}
		} else if w.Code != http.StatusConflict {
			t.Fatalf("expired installation: got HTTP %d: %s", w.Code, w.Body.String())
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	var phase string
	if err := db.QueryRowContext(ctx, `SELECT status FROM ota_targets WHERE tenant='t' AND job=$1 AND device=$2`, job, device).Scan(&phase); err != nil {
		t.Fatal(err)
	}
	wantPhase := "downloading"
	if action == "download" {
		wantPhase = "ready"
	}
	if phase != wantPhase && phase != "expired" {
		t.Fatalf("expired OTA request changed target to %q", phase)
	}
}

type capturedRollout struct {
	pb.OTAServiceClient
	requests []*pb.CreateRolloutRequest
}

func (c *capturedRollout) CreateRollout(_ context.Context, req *pb.CreateRolloutRequest, _ ...grpc.CallOption) (*emptypb.Empty, error) {
	c.requests = append(c.requests, req)
	return &emptypb.Empty{}, nil
}

func TestRolloutRequestBudget(t *testing.T) {
	db, _ := isolatedConsoleDB(t)
	ids := make([]string, 500)
	for i := range ids {
		ids[i] = fmt.Sprintf("%s%04d", strings.Repeat("x", 60), i)
	}
	raw, _ := json.Marshal(map[string]any{"id": "upgrade", "devices": ids})
	escaped := strings.ReplaceAll(string(raw), "x", `\u0078`)
	exact := escaped + strings.Repeat(" ", rolloutRequestLimit-len(escaped))
	for _, store := range []*sql.DB{nil, db} {
		client := new(capturedRollout)
		g := gateway{mux: http.NewServeMux(), db: store, ota: client}
		g.registerOTA()
		actor := person{name: "release", account: account{Access: Access{Tenants: map[string]Grant{"t": {Permissions: []string{"ota:publish"}}}}}}
		for _, body := range []string{string(raw), escaped, exact, exact + " "} {
			r := httptest.NewRequestWithContext(context.WithValue(t.Context(), personKey{}, actor), "POST", "/console/api/tenants/t/fleet/ota/jobs", strings.NewReader(body))
			w := httptest.NewRecorder()
			g.mux.ServeHTTP(w, r)
			want := http.StatusNoContent
			if len(body) > rolloutRequestLimit {
				want = http.StatusRequestEntityTooLarge
			}
			if w.Code != want {
				t.Fatalf("audit=%v body size=%d got %d want %d: %s", store != nil, len(body), w.Code, want, w.Body)
			}
		}
		if len(client.requests) != 3 {
			t.Fatal(len(client.requests))
		}
		for _, in := range client.requests {
			if in.Tenant != "t" || in.Id != "upgrade" || len(in.Devices) != 500 || in.Devices[499] != ids[499] {
				t.Fatal("rollout request changed")
			}
		}
	}
	var n int
	if err := db.QueryRow(`SELECT count(*) FROM console_audit WHERE action='ota.rollout.create' AND target='upgrade' AND tenant='t' AND actor='release' AND http_status=204`).Scan(&n); err != nil || n != 3 {
		t.Fatal(n, err)
	}
}
