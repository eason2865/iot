package httpkit

import (
	"crypto/subtle"
	"encoding/json"
	"log"
	"net/http"
	"strings"

	"iot/internal/contracts"
	"iot/internal/managementroute"
)

// ParseTenantBoundTokens parses the MANAGEMENT_API_TOKENS value: a JSON object
// mapping a bearer token to the tenant ID it is restricted to, e.g.
// {"token-a":"tenant-1"}. An empty input yields an empty map.
func ParseTenantBoundTokens(raw string) (map[string]string, error) {
	if strings.TrimSpace(raw) == "" {
		return nil, nil
	}
	var tokens map[string]string
	if err := json.Unmarshal([]byte(raw), &tokens); err != nil {
		return nil, err
	}
	for token, tenantID := range tokens {
		if strings.TrimSpace(token) == "" || !contracts.IsValidTenantID(tenantID) {
			return nil, errInvalidTenantTokenEntry
		}
	}
	return tokens, nil
}

var errInvalidTenantTokenEntry = &authError{"tenant-bound tokens require non-empty token and tenantId"}

type authError struct{ msg string }

func (e *authError) Error() string { return e.msg }

// BearerTokenMiddlewareWithTenants authorizes a single parsed path scope. The
// global token can manage tenants; bound tokens require the matching tenant path.
func BearerTokenMiddlewareWithTenants(token string, tenantTokens, commandReadTokens map[string]string) func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			// Probes and the public schema must stay unauthenticated: the
			// kubelet does not carry a token.
			if r.URL.Path == "/healthz" || r.URL.Path == "/readyz" || r.URL.Path == "/schemas/mqtt-envelope.json" {
				next.ServeHTTP(w, r)
				return
			}
			provided, hasBearer := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
			if !hasBearer || provided == "" {
				writeError(w, http.StatusUnauthorized, "valid bearer token is required")
				return
			}
			global := token != "" && len(provided) == len(token) && subtle.ConstantTimeCompare([]byte(provided), []byte(token)) == 1
			boundTenant, isTenantToken := tenantTokens[provided]
			readTenant, readOnly := commandReadTokens[provided]
			if !global && !isTenantToken && !readOnly {
				log.Printf("bearer auth rejected: method=%s", r.Method)
				writeError(w, http.StatusUnauthorized, "valid bearer token is required")
				return
			}
			params, err := managementroute.ManagementRequest(r)
			if err != nil {
				if contracts.IsNotFound(err) {
					writeError(w, http.StatusNotFound, "not found")
				} else {
					writeError(w, http.StatusBadRequest, err.Error())
				}
				return
			}
			if readOnly {
				if params.TenantID != readTenant || r.Method != http.MethodGet || params.Resource != "command" || params.CommandID == "" {
					writeError(w, http.StatusForbidden, "token is restricted to reading one tenant command")
					return
				}
			} else if !global && (params.TenantID == "" || params.TenantID != boundTenant) {
				writeError(w, http.StatusForbidden, "token is not authorized for this tenant")
				return
			}
			next.ServeHTTP(w, managementroute.WithManagementParameters(r, params))
		})
	}
}
