package platform

import (
	"bytes"
	"encoding/json"
	"testing"
	"time"

	telemetrypg "iot/internal/telemetry/postgres"
)

func TestTelemetryArchiveWindow(t *testing.T) {
	s := isolatedPostgresStore(t)
	ctx := t.Context()
	from := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	to := from.Add(24 * time.Hour)
	_, err := s.db.ExecContext(ctx, `INSERT INTO telemetry_records (tenant_id,device_id,msg_id,ts,type,version,payload,received_at,tdengine_written,tdengine_rejection,backfill)
 SELECT tenant,'d',msg,1,'sample','v1','{"n":9007199254740993}',at_time,written,reason,true FROM (VALUES
 ('t','start',$1::timestamptz,true,NULL), ('t','end',$2::timestamptz,true,NULL),
 ('other','other',$1,true,NULL), ('t','waiting',$1,false,NULL), ('t','invalid',$1,false,'invalid_field')
 ) AS v(tenant,msg,at_time,written,reason)`, from, to)
	if err != nil {
		t.Fatal(err)
	}
	var buf bytes.Buffer
	stats, err := telemetrypg.ExportWindow(ctx, s.db, "t", from, to, &buf)
	if err != nil || stats.Exported != 1 || stats.Skipped != 2 {
		t.Fatal(stats, err)
	}
	var row struct {
		MsgID      string
		ReceivedAt time.Time
		Backfill   bool
		Payload    struct{ N int64 }
	}
	if err := json.Unmarshal(buf.Bytes(), &row); err != nil || row.MsgID != "start" || !row.ReceivedAt.Equal(from) || !row.Backfill || row.Payload.N != 9007199254740993 {
		t.Fatal(buf.String(), err)
	}
	var count int
	if err := s.db.QueryRowContext(ctx, "SELECT count(*) FROM telemetry_records").Scan(&count); err != nil || count != 5 {
		t.Fatal(count, err)
	}
}
