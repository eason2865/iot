package opsagent

import (
	"context"
	"fmt"
	"net/http"
	"os"
	"strings"

	"iot/internal/contracts"
)

type languageKey struct{}

func english(ctx context.Context) bool {
	if en, ok := ctx.Value(languageKey{}).(bool); ok {
		return en
	}
	return os.Getenv("OPS_LANGUAGE") == "en"
}

func withLanguage(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if header := strings.ToLower(r.Header.Get("Accept-Language")); header != "" {
			r = r.WithContext(context.WithValue(r.Context(), languageKey{}, strings.HasPrefix(header, "en")))
		}
		next.ServeHTTP(w, r)
	})
}

var englishFindings = map[contracts.CommandStatus]string{
	contracts.CommandStatusCreated:   "Command created. No confirmed Kafka publish yet.",
	contracts.CommandStatusPublished: "Kafka publication recorded. No MQTT acknowledgement yet.",
	contracts.CommandStatusSent:      "MQTT publication recorded. Waiting for a device response.",
	contracts.CommandStatusAcked:     "Device success acknowledgement persisted.",
	contracts.CommandStatusFailed:    "Command failed. Check the device response and dispatch traces.",
	contracts.CommandStatusExpired:   "No delivery lease was acquired before expiry. Dispatch stopped.",
	contracts.CommandStatusTimeout:   "Command timed out. Check MQTT confirmation and device responses. Delivery cannot be inferred from timeout alone.",
}

var englishRules = map[string]struct{ title, measure string }{
	"iot-management-api-http-5xx":    {"Persistent Management API HTTP 5xx", "HTTP 5xx"},
	"iot-management-api-healthz-qps": {"Management API healthz QPS above 1", "healthz 2xx"},
	"iot-dlq-writes":                 {"Messages entering DLQ", "Dead letters written"},
	"iot-dlq-write-failures":         {"DLQ writes failed (message not preserved)", "Failed DLQ writes"},
	"iot-storage-sample":             {"Telemetry storage sampling degraded", "Unhealthy storage samplers"},
	"iot-storage-unavailable":        {"Telemetry storage snapshot unavailable", "No fresh storage snapshot"},
	"iot-archive-overdue":            {"Telemetry archive backlog", "Oldest eligible sample past retention"},
	"iot-archive-stale":              {"Telemetry archive job overdue", "Archive job overdue flag"},
	"iot-archive-failed":             {"Telemetry archive failed", "Last completed archive failed"},
	"iot-partition-overflow":         {"Telemetry default partition in use", "Default partition rows (capped at 10001)"},
	"iot-storage-growth":             {"Rapid telemetry storage growth", "Raw, receipt and rejection table growth over one hour"},
	"iot-command-backlog":            {"Device command backlog", "Oldest pending command"},
	"iot-offline-backlog":            {"Offline alarm backlog", "Longest time past offline threshold"},
	"iot-tdengine-rejected":          {"Time series write quarantine", "Quarantined samples"},
	"iot-tdengine-backlog":           {"Time series write backlog", "Oldest pending sample"},
	"iot-webhook-backlog":            {"Notification backlog", "Oldest pending notification"},
	"iot-webhook-exhausted":          {"Notification retries exhausted", "Undelivered notifications"},
	"iot-kafka-setup":                {"Kafka topic initialization issue", "Setup (0 ready, 1 waiting, 2 conflict)"},
	"iot-kafka-sample":               {"Kafka offset sampling failed", "Offset sample failure"},
	"iot-kafka-broker":               {"Kafka broker unreachable", "Broker unreachable"},
	"iot-kafka-fetch":                {"Repeated Kafka fetch failures", "Consecutive fetch failures"},
	"iot-kafka-partition-stalled":    {"Kafka partition commits stalled", "Longest partition stall"},
	"iot-kafka-stalled":              {"Kafka backlog without fetch progress", "Maximum stalled group lag"},
	"iot-kafka-lag":                  {"Kafka consumer lag", "Maximum group lag"},
}

func alertTitle(rule string, en bool) string {
	if en {
		return englishRules[rule].title
	}
	return alertRules[rule].title
}

// Only the fixed evidence vocabulary is localized. Never transform model
// output, service identifiers or user input.
func (e alertEvidence) localized(rule string, en bool) alertEvidence {
	if en {
		e.Measure = englishRules[rule].measure
		e.Metric = englishEvidence.Replace(e.Metric)
		e.Traces = englishEvidence.Replace(e.Traces)
	}
	return e
}

var englishEvidence = strings.NewReplacer("无有效样本", "No valid samples", "无样本", "No samples", "未配置", "Not configured", "响应无效", "Invalid response", "查询失败", "Query failed", "次/秒", "/s", "秒", "s", "至少 ", "At least ", "条已采样错误链路", "sampled error traces", "条", "records")

func (a alertAnalysis) englishNotification(e alertEvent, scope string) string {
	phase := "Firing"
	if e.Status == "resolved" {
		phase = "Resolved"
	}
	summary := fmt.Sprintf("IoT alert analysis · %s\n%s\nScope: %s\nWindow: %s", phase, alertTitle(e.Rule, true), scope, a.Evidence.localized(e.Rule, true).format(true))
	switch a.ModelStatus {
	case "ok":
		return summary + "\nModel suggestion (unverified): " + a.Advice
	case "disabled":
		return summary + "\nModel not configured"
	default:
		return summary + "\nModel unavailable"
	}
}
