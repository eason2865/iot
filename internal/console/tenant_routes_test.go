package console

import (
	"net/http/httptest"
	"strings"
	"testing"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestTenantRPCError(t *testing.T) {
	for _, tc := range []struct {
		code codes.Code
		want int
	}{
		{codes.InvalidArgument, 400}, {codes.FailedPrecondition, 400},
		{codes.Unauthenticated, 401}, {codes.PermissionDenied, 403}, {codes.NotFound, 404},
		{codes.AlreadyExists, 409}, {codes.Aborted, 409}, {codes.ResourceExhausted, 429},
		{codes.Unavailable, 503}, {codes.Internal, 503},
	} {
		w := httptest.NewRecorder()
		tenantRPCError(w, status.Error(tc.code, "private"))
		if w.Code != tc.want || strings.Contains(w.Body.String(), "private") {
			t.Errorf("%s: %d %s", tc.code, w.Code, w.Body)
		}
	}
}
