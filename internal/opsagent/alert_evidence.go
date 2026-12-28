package opsagent

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"time"

	"iot/internal/contracts"
)

type ruleSpec struct{ title, service, metric, filters, measure, unit string }

var alertRules = map[string]ruleSpec{
	"iot-management-api-http-5xx":    {"Management API HTTP 5xx 持续出现", "management-api", "iot_http_requests_total", `status="5xx"`, "HTTP 5xx", "次/秒"},
	"iot-management-api-healthz-qps": {"Management API healthz QPS 超过 1", "management-api", "iot_http_requests_total", `route="/healthz",status="2xx"`, "healthz 2xx", "次/秒"},
	"iot-dlq-writes":                 {"DLQ 正在产生死信", "iot-pipeline", "iot_dlq_publish_total", `result="ok"`, "成功写入死信", "次/秒"},
	"iot-dlq-write-failures":         {"死信写入失败（消息未保全）", "iot-pipeline", "iot_dlq_publish_total", `result="error"`, "写入死信失败", "次/秒"},
	"iot-storage-sample":             {"遥测存储采样异常", "iot-core", "iot_telemetry_storage_sample_up", "", "采样异常副本数", ""},
	"iot-storage-unavailable":        {"遥测存储快照不可用", "iot-core", "iot_telemetry_storage_snapshot_timestamp_seconds", "", "无可用存储快照", ""},
	"iot-archive-overdue":            {"遥测归档积压", "iot-core", "iot_telemetry_archive_overdue_seconds", "", "最早可归档样本超期时长", "秒"},
	"iot-archive-stale":              {"遥测归档任务未按时完成", "iot-core", "iot_telemetry_archive_last_finished_timestamp_seconds", "", "归档任务超期标记", ""},
	"iot-archive-failed":             {"遥测归档失败", "iot-core", "iot_telemetry_archive_failed", "", "最近一次归档失败标记", ""},
	"iot-partition-overflow":         {"遥测进入默认分区", "iot-core", "iot_telemetry_overflow_records", "", "默认分区记录数（上限 10001）", "条"},
	"iot-storage-growth":             {"遥测在线存储增长过快", "iot-core", "iot_telemetry_storage_bytes", "", "过去一小时原文、回执和模型拒收表净增长", "GiB"},
	"iot-command-backlog":            {"设备命令等待下发超时", "iot-core", "iot_backlog_oldest_seconds", "queue=\"command\"", "最早待下发命令", "秒"},
	"iot-offline-backlog":            {"离线告警扫描积压", "iot-core", "iot_backlog_oldest_seconds", "queue=\"offline\"", "超出离线阈值的最长时间", "秒"},
	"iot-tdengine-rejected":          {"时序写入隔离", "iot-core", "iot_backlog_records", "queue=\"tdengine_rejected\"", "隔离遥测", "条"},
	"iot-tdengine-backlog":           {"时序写入积压", "iot-core", "iot_backlog_oldest_seconds", "queue=\"tdengine\"", "最早待写遥测", "秒"},
	"iot-webhook-backlog":            {"业务通知投递积压", "iot-core", "iot_backlog_oldest_seconds", "queue=\"webhook\"", "最早待投递通知", "秒"},
	"iot-webhook-exhausted":          {"业务通知重试耗尽", "iot-core", "iot_backlog_records", "queue=\"webhook_exhausted\"", "未送达通知", "条"},
	"iot-kafka-setup":                {"Kafka 主题初始化异常", "iot-pipeline", "iot_kafka_setup_issue", "", "初始化状态（0 正常，1 等待，2 配置冲突）", ""},
	"iot-kafka-sample":               {"Kafka 位点采样失败", "device-worker", "iot_kafka_lag_sample_up", "", "采样失败标记", ""},
	"iot-kafka-broker":               {"Kafka Broker 不可达", "device-worker", "iot_kafka_broker_reachable", "", "Broker 不可达标记", ""},
	"iot-kafka-fetch":                {"Kafka 连续拉取失败", "device-worker", "iot_kafka_consecutive_fetch_errors", "", "连续拉取失败次数", "次"},
	"iot-kafka-partition-stalled":    {"Kafka 分区提交停滞", "device-worker", "iot_kafka_partition_stall_seconds", "", "分区最长停滞时长", "秒"},
	"iot-kafka-stalled":              {"Kafka 积压且消费停滞", "device-worker", "iot_kafka_consumer_lag", "", "停滞消费组最大积压", "条"},
	"iot-kafka-lag":                  {"Kafka 消费积压", "device-worker", "iot_kafka_consumer_lag", "", "最大消费组积压", "条"},
}
var ruleByTitle = func() map[string]string {
	m := make(map[string]string)
	for id, spec := range alertRules {
		m[spec.title] = id
		m[englishRules[id].title] = id
	}
	return m
}()
var pipelineJobs = []string{"device-worker", "telemetry-ingestor"}
var pipelineStages = contracts.DeadLetterStages()

func makeEvent(rule string, a grafanaAlert) alertEvent {
	e := alertEvent{Rule: rule, Service: alertRules[rule].service, Status: a.Status, At: a.StartsAt.UTC()}
	if e.Status == "resolved" {
		e.At = a.EndsAt.UTC()
	}
	if e.Service == "iot-pipeline" {
		if job := a.Labels["job"]; slices.Contains(pipelineJobs, job) {
			e.Service = job
		}
		if stage := a.Labels["stage"]; slices.Contains(pipelineStages, stage) {
			e.Stage = stage
		}
	}
	return e
}

func (e alertEvent) selectors() (prom, trace string) {
	prom = "job=" + strconv.Quote(e.Service)
	trace = "resource.service.name = " + strconv.Quote(e.Service)
	if services := contracts.DiagnosticServices(e.Rule, e.Service); len(services) > 1 {
		pattern := strconv.Quote(strings.Join(services, "|"))
		trace = "resource.service.name =~ " + pattern
		if e.Service == "iot-pipeline" {
			prom = "job=~" + pattern
		}
	}
	spec := alertRules[e.Rule]
	filters := prom
	if spec.filters != "" {
		filters += "," + spec.filters
	}
	const fresh = `((iot_telemetry_storage_snapshot_timestamp_seconds{job="iot-core"} > time() - 120) and (iot_telemetry_storage_sample_up{job="iot-core"} == 1))`
	const latest = "topk(1, " + fresh + ")"
	switch e.Rule {
	case "iot-storage-sample":
		return `count(iot_telemetry_storage_sample_up{job="iot-core"} unless ` + fresh + ") or vector(0)", "{ " + trace + " && status = error }"
	case "iot-storage-unavailable":
		return "1 - ((count(" + fresh + ") or vector(0)) > bool 0)", "{ " + trace + " && status = error }"
	case "iot-storage-growth":
		return `max((sum by (instance) (delta(iot_telemetry_storage_bytes{job="iot-core",store=~"records|receipts|rejections"}[1h])) and on(instance) ` + latest + ")) / 1073741824", "{ " + trace + " && status = error }"
	}
	if strings.HasSuffix(spec.metric, "_total") {
		if e.Stage != "" {
			filters += ",stage=" + strconv.Quote(e.Stage)
		}
		return "sum(rate(" + spec.metric + "{" + filters + "}[5m]))", "{ " + trace + " && status = error }"
	}
	series := spec.metric + "{" + filters + "}"
	switch e.Rule {
	case "iot-archive-stale":
		prom = `max(((time() - iot_telemetry_archive_last_finished_timestamp_seconds{job="iot-core"} > bool iot_telemetry_archive_stale_after_seconds{job="iot-core"}) * (iot_telemetry_archive_stale_after_seconds{job="iot-core"} > bool 0) and on(instance) ` + latest + "))"
	case "iot-archive-failed", "iot-archive-overdue", "iot-partition-overflow":
		prom = "max((" + series + " and on(instance) " + latest + "))"
	case "iot-kafka-sample", "iot-kafka-broker":
		prom = "max(1 - " + series + ")"
	case "iot-kafka-fetch":
		prom = "max(" + series + " and (changes(" + series + "[2m]) > 0)) or vector(0)"
	case "iot-kafka-partition-stalled":
		prom = "max(" + series + ") or vector(0)"
	case "iot-kafka-stalled":
		prom = "max((max by (kind) (" + series + ") > 0) unless on (kind) (max by (kind) (iot_kafka_last_fetch_timestamp_seconds{" + filters + "}) > time() - 60)) or vector(0)"
	default:
		prom = "max(" + series + ")"
	}
	return prom, "{ " + trace + " && status = error }"
}

func (s *Server) alertMetric(ctx context.Context, query string, at time.Time, unit string) string {
	v := url.Values{"query": {query}, "time": {at.Format(time.RFC3339Nano)}}
	var result struct {
		Status string
		Data   struct {
			ResultType string
			Result     []struct{ Value []json.RawMessage }
		}
	}
	_, err := s.fetch(ctx, http.MethodGet, s.prometheus, "/api/v1/query?"+v.Encode(), "", nil, &result, 4*time.Second)
	if err != nil || result.Status != "success" || result.Data.ResultType != "vector" {
		return "查询失败"
	}
	if len(result.Data.Result) == 0 {
		return "无样本"
	}
	if len(result.Data.Result) != 1 || len(result.Data.Result[0].Value) != 2 {
		return "响应无效"
	}
	var raw string
	if json.Unmarshal(result.Data.Result[0].Value[1], &raw) != nil {
		return "响应无效"
	}
	n, err := strconv.ParseFloat(raw, 64)
	if err != nil || math.IsNaN(n) || math.IsInf(n, 0) || n < 0 {
		return "无有效样本"
	}
	return fmt.Sprintf("%.4g %s", n, unit)
}

func (s *Server) alertTraces(ctx context.Context, query string, start, end time.Time) string {
	if s.tempo == "" {
		return "未配置"
	}
	const limit = 5
	v := url.Values{"q": {query}, "start": {strconv.FormatInt(start.Unix(), 10)}, "end": {strconv.FormatInt(end.Unix(), 10)}, "limit": {strconv.Itoa(limit)}, "spss": {"1"}}
	var result struct{ Traces []struct{ TraceID string } }
	_, err := s.fetch(ctx, http.MethodGet, s.tempo, "/api/search?"+v.Encode(), "", nil, &result, 4*time.Second)
	if err != nil {
		return "查询失败"
	}
	count := len(result.Traces)
	if count >= limit {
		return "至少 5 条已采样错误链路"
	}
	return fmt.Sprintf("%d 条已采样错误链路", count)
}

// Evidence is stored separately from model advice. Only observed data
// (never prior suggestions) is passed to the follow-up model.
type alertEvidence struct {
	Start   time.Time `json:"start"`
	End     time.Time `json:"end"`
	Measure string    `json:"measure"`
	Metric  string    `json:"metric"`
	Traces  string    `json:"traces"`
}

type alertAnalysis struct {
	Evidence    alertEvidence `json:"evidence"`
	ModelStatus string        `json:"modelStatus"`
	Advice      string        `json:"advice,omitempty"`
}

func (s *Server) collectAlertEvidence(ctx context.Context, e alertEvent) alertEvidence {
	start := e.At.Add(-5 * time.Minute)
	prom, trace := e.selectors()
	spec := alertRules[e.Rule]
	return alertEvidence{Start: start, End: e.At, Measure: spec.measure,
		Metric: s.alertMetric(ctx, prom, e.At, spec.unit), Traces: s.alertTraces(ctx, trace, start, e.At)}
}

func (a alertEvidence) text() string { return a.format(false) }
func (a alertEvidence) format(en bool) string {
	if en {
		return fmt.Sprintf("%s to %s (UTC)\nPrometheus · %s: %s\nTempo: %s", a.Start.UTC().Format(time.DateTime), a.End.UTC().Format(time.DateTime), a.Measure, a.Metric, a.Traces)
	}
	return fmt.Sprintf("%s 至 %s (UTC)\nPrometheus · %s：%s\nTempo：%s", a.Start.UTC().Format(time.DateTime), a.End.UTC().Format(time.DateTime), a.Measure, a.Metric, a.Traces)
}

func (s *Server) analyzeAlert(ctx context.Context, e alertEvent) alertAnalysis {
	report := alertAnalysis{Evidence: s.collectAlertEvidence(ctx, e)}
	status, advice := s.modelSummary(ctx, "用中文提出一个可验证的可能原因及一个具体的只读核查步骤。原因必须标为假设。未配置、无样本或查询失败的来源不能证明服务健康或异常；零个已采样错误链路不能排除故障。仅使用给定的服务和时间窗。", map[string]any{"alert": e, "evidence": report.Evidence})

	report.ModelStatus = status
	if status == "ok" {
		runes := []rune(strings.TrimSpace(advice))
		if len(runes) > 900 {
			runes = append(runes[:900], '…')
		}
		report.Advice = string(runes)
	}
	return report
}
