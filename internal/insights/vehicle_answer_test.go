package insights

import (
	"strings"
	"testing"

	pb "iot/proto/core/v1"
)

func TestVehicleAnswerUsesCalculatedCharge(t *testing.T) {
	report := &pb.VehicleReportResult{
		Date: "2026-12-08", ReservePct: 20,
		Estimate: &pb.VehicleChargeEstimate{PlannedKm: 100, HistoryKm: 20,
			StartingSoc: new(float64(60)), StartingAt: "2026-12-08T08:30:00Z",
			FinishPct: new(float64(10)), BelowReserve: true},
	}
	for _, content := range []string{
		`{"topics":["trip"],"answer":"预计剩余 20%"}`,
		"预计剩余 20%，可以出发。",
	} {
		answer := renderVehicleAnswer(report, "Asia/Shanghai", content, "zh-CN")
		for _, want := range []string{"最近实测电量 60%", "16:30 +08:00", "预计剩余约 10%", "备用电量为 20%", "建议出发前补能"} {
			if !strings.Contains(answer, want) {
				t.Fatalf("missing %q in %q", want, answer)
			}
		}
		if strings.Contains(answer, "预计剩余 20%") {
			t.Fatal(answer)
		}
	}
	report.Estimate.FinishPct = nil
	report.Estimate.Reason = "缺少最近 15 分钟的电量读数"
	if answer := renderVehicleAnswer(report, "Asia/Shanghai", `{"topics":["trip"]}`, "zh-CN"); !strings.Contains(answer, report.Estimate.Reason) || strings.Contains(answer, "预计剩余") {
		t.Fatal(answer)
	}
}

func TestVehicleAlarmClosureDoesNotImplyRetirement(t *testing.T) {
	report := &pb.VehicleReportResult{Alarms: []*pb.VehicleAlarmEvent{{Metric: "speedKmh", Opened: "2026-12-11T01:00:00Z", Retired: "2026-12-11T02:00:00Z"}}}
	answer := renderVehicleAnswer(report, "Asia/Shanghai", `{"topics":["alarms"]}`, "zh-CN")
	if strings.Contains(answer, "退役") || !strings.Contains(answer, "关闭于 12-11 10:00 +08:00") {
		t.Fatal(answer)
	}
}

func TestVehicleEnglishRepeatedHour(t *testing.T) {
	report := &pb.VehicleReportResult{Date: "2026-11-01", Alarms: []*pb.VehicleAlarmEvent{{Metric: "speedKmh", Opened: "2026-11-01T08:30:00Z", Recovered: "2026-11-01T09:30:00Z"}}}
	got := renderVehicleAnswer(report, "America/Los_Angeles", `{"topics":["alarms"]}`, "en")
	for _, part := range []string{"Vehicle report", "01:30 -07:00", "01:30 -08:00", "resolved"} {
		if !strings.Contains(got, part) {
			t.Fatal(got)
		}
	}
}
