package pipeline

import (
	"crypto/sha256"
	"fmt"
	"maps"
	"slices"
)

// tenantSetHash returns a stable short fingerprint of the tenant allowlist,
// used to derive a per-subset consumer group suffix. Order and duplicates do
// not change the hash: the same logical allowlist must map to the same group
// across restarts and replicas.
func tenantSetHash(tenantIDs []string) string {
	normalized := slices.Sorted(maps.Keys(tenantAllowlist(tenantIDs)))
	h := sha256.New()
	for _, id := range normalized {
		_, _ = h.Write([]byte(id))
		_, _ = h.Write([]byte{0})
	}
	return fmt.Sprintf("%x", h.Sum(nil))[:32]
}

func tenantAllowlist(tenantIDs []string) map[string]struct{} {
	if len(tenantIDs) == 0 {
		return nil
	}
	allowlist := make(map[string]struct{}, len(tenantIDs))
	for _, tenantID := range tenantIDs {
		if tenantID != "" {
			allowlist[tenantID] = struct{}{}
		}
	}
	if len(allowlist) == 0 {
		return nil
	}
	return allowlist
}

func (w *Worker) tenantAllowed(tenantID string) bool {
	if w == nil || len(w.tenantAllowlist) == 0 {
		return true
	}
	_, ok := w.tenantAllowlist[tenantID]
	return ok
}
