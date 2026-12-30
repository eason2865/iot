package postgres

import (
	"strings"
	"testing"

	"iot/db"
)

func TestAssignmentAndExpiryPredicatesMatchIndexes(t *testing.T) {
	for name, states := range map[string]string{"ota_one_assignment": assignedStatuses, "ota_expiry": timedStatuses} {
		_, after, ok := strings.Cut(dbinit.SQL, name+" ON ")
		stmt, _, _ := strings.Cut(after, ";")
		if !ok || !strings.Contains(stmt, "WHERE status IN "+states) {
			t.Errorf("index %s must cover %s", name, states)
		}
	}
}
