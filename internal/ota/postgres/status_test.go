package postgres

import (
	"os"
	"strings"
	"testing"
)

func TestAssignmentAndExpiryPredicatesMatchIndexes(t *testing.T) {
	ddl, err := os.ReadFile("../../../migrations/004_ota.sql")
	if err != nil {
		t.Fatal(err)
	}
	for name, states := range map[string]string{"ota_one_assignment": assignedStatuses, "ota_expiry": timedStatuses} {
		_, after, ok := strings.Cut(string(ddl), name+" ON ")
		stmt, _, _ := strings.Cut(after, ";")
		if !ok || !strings.Contains(stmt, "WHERE status IN "+states) {
			t.Errorf("index %s must cover %s", name, states)
		}
	}
}
