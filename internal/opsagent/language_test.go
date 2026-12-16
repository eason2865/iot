package opsagent

import (
	"strings"
	"testing"
)

func TestEnglishReport(t *testing.T) {
	t.Setenv("OPS_LANGUAGE", "en")
	for rule := range alertRules {
		spec := englishRules[rule]
		if spec.measure == "" || ruleByTitle[spec.title] != rule {
			t.Fatal(rule)
		}
	}
	report := alertAnalysis{Evidence: alertEvidence{Metric: "2 条", Traces: "无样本"}, ModelStatus: "disabled"}
	got := report.notification(alertEvent{Rule: "iot-kafka-lag", Service: "device-worker"})
	for _, part := range []string{"Kafka consumer lag", "2 records", "No samples", "Model not configured"} {
		if !strings.Contains(got, part) {
			t.Fatal(got)
		}
	}
}
