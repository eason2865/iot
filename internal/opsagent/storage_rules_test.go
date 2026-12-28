package opsagent

import (
	"encoding/json"
	"os"
	"testing"
)

func TestStorageEvidenceUsesProvisionedQuery(t *testing.T) {
	for _, name := range []string{"archive-failed", "archive-stale", "archive-overdue", "storage-sample", "storage-unavailable", "storage-growth", "partition-overflow"} {
		b, err := os.ReadFile("../../monitoring/grafana/alerts/" + name + ".json")
		if err != nil {
			t.Fatal(err)
		}
		var rule struct {
			Data []struct{ Model struct{ Expr string } }
		}
		if err = json.Unmarshal(b, &rule); err != nil {
			t.Fatal(err)
		}
		query, _ := (alertEvent{Rule: "iot-" + name, Service: "iot-core"}).selectors()
		if query != rule.Data[0].Model.Expr {
			t.Errorf("%s query %q want %q", name, query, rule.Data[0].Model.Expr)
		}
	}
}
