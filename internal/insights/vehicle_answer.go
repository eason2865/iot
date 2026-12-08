package insights

import (
	"encoding/json"
	"fmt"
	"strconv"
	"strings"
	"time"

	pb "iot/proto/core/v1"
)

const vehicleQuestionPrompt = `为当前单车问题选择有助于回答的日报字段。只返回 JSON，例如 {"topics":["mileage","speed"]}。可选值：mileage 当日行驶里程，speed 车速，battery 电池电量，fuel 油量，lowCharge 低电量时长，alarms 告警，trip 下一趟里程、剩余电量和补能建议。可选多个。涉及其他车辆、日期或无法从报告回答时返回 {"topics":[]}。`

func vehicleNumber(v float64) string {
	return strings.TrimRight(strings.TrimRight(strconv.FormatFloat(v, 'f', 2, 64), "0"), ".")
}

func vehicleTripAnswer(r *pb.VehicleReportResult, stamp func(string) string) string {
	e := r.Estimate
	if e == nil {
		return "填写下次行程里程并查询日报后，即可估算行程结束电量。"
	}
	prefix := "本次计划行驶 " + vehicleNumber(e.PlannedKm) + " km。"
	if e.FinishPct == nil || e.StartingSoc == nil {
		return prefix + e.Reason + "，暂无法估算行程结束电量。"
	}
	advice := "预计达到备用电量要求。"
	if *e.FinishPct == 0 {
		advice = "预计电量耗尽，建议出发前补能。"
	} else if e.BelowReserve {
		advice = "预计低于备用电量，建议出发前补能。"
	}
	return fmt.Sprintf("%s最近实测电量 %s%%（%s）。按近 7 天有效行驶 %s km 的耗电估算，到达时预计剩余约 %s%%，备用电量为 %s%%。%s", prefix,
		vehicleNumber(*e.StartingSoc), stamp(e.StartingAt), vehicleNumber(e.HistoryKm), vehicleNumber(*e.FinishPct), vehicleNumber(r.ReservePct), advice)
}

// The model selects topics. All values and advice shown to the operator come
// from the same report returned as evidence, including when the model emits prose.
func renderVehicleAnswer(r *pb.VehicleReportResult, offset int32, content string) string {
	var selected struct {
		Topics []string `json:"topics"`
	}
	validSelection := json.Unmarshal([]byte(content), &selected) == nil && selected.Topics != nil
	if validSelection && len(selected.Topics) == 0 {
		return "当前报告只覆盖所选车辆、日报日期以及表单中的计划行程。可以查询观测里程、车速、电量、油量、低电量时长、告警或补能估算。"
	}
	topics := []string{"mileage", "speed", "battery", "fuel", "lowCharge", "alarms", "trip"}
	wanted := make(map[string]bool)
	for _, key := range selected.Topics {
		wanted[key] = true
	}
	zone := time.FixedZone("", int(offset)*60)
	stamp := func(raw string) string {
		at, err := time.Parse(time.RFC3339Nano, raw)
		if err != nil {
			return raw
		}
		return at.In(zone).Format("01-02 15:04 -07:00")
	}
	metric := func(key, label, unit string) string {
		m := r.Metrics[key]
		if m == nil {
			return label + "当日无读数。"
		}
		return fmt.Sprintf("%s最近一次为 %s%s（%s），当日范围 %s 至 %s%s，共 %d 次采样。", label, vehicleNumber(m.Last), unit, stamp(m.LastAt), vehicleNumber(m.Minimum), vehicleNumber(m.Maximum), unit, m.Samples)
	}
	lines := []string{}
	for _, key := range topics {
		if validSelection && !wanted[key] && !(key == "trip" && r.Estimate != nil) {
			continue
		}
		var line string
		switch key {
		case "mileage":
			line = "相邻有效里程读数不足，无法计算当日观测里程。"
			if r.ObservedKm != nil {
				line = fmt.Sprintf("当日观测里程 %s km，记录到 %d 次断档、%d 次里程回退。", vehicleNumber(*r.ObservedKm), r.OdometerGaps, r.OdometerResets)
			}
		case "speed":
			line = metric("speedKmh", "车速", " km/h")
		case "battery":
			line = metric("tractionBatterySocPct", "动力电池电量", "%")
		case "fuel":
			line = metric("fuelLevelPct", "燃油余量", "%")
		case "lowCharge":
			line = "当日缺少连续电量读数，无法确定低电量持续时间。"
			if r.SocCoveredMinutes > 0 {
				line = fmt.Sprintf("电量连续采样覆盖 %s 分钟，低于 %s%% 的已观测时长为 %s 分钟，共发现 %d 段低电量记录。", vehicleNumber(r.SocCoveredMinutes), vehicleNumber(r.ReservePct), vehicleNumber(r.LowSocMinutes), r.LowSocEpisodes)
			}
		case "alarms":
			line = fmt.Sprintf("与当日重叠的告警有 %d 条。", len(r.Alarms))
			if r.MoreAlarms {
				line = "与当日重叠的告警超过 50 条，日报展示最近 50 条。"
			}
			if len(r.Alarms) > 0 {
				a := r.Alarms[0]
				line += "最近一条为 " + a.Metric + "，触发于 " + stamp(a.Opened)
				if a.Retired != "" {
					line += "，因设备退役关闭于 " + stamp(a.Retired)
				} else if a.Recovered != "" {
					line += "，恢复于 " + stamp(a.Recovered)
				} else {
					line += "，尚未恢复"
				}
				line += "。"
			}
		case "trip":
			line = vehicleTripAnswer(r, stamp)
		}
		lines = append(lines, line)
	}
	if len(lines) == 0 {
		return "当前报告没有与问题匹配的测点。"
	}
	prefix := r.Date + " 车辆日报"
	if !validSelection {
		prefix += "（未识别问题主题，列出可核对的数据）"
	}
	return prefix + "\n" + strings.Join(lines, "\n")
}
