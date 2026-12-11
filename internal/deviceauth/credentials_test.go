package deviceauth

import (
	"context"
	"errors"
	"testing"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	pb "iot/proto/core/v1"
)

func TestAuthenticationErrorClassification(t *testing.T) {
	credentials := &pb.DeviceCredentials{TenantId: "t", DeviceId: "sensor", Secret: "example-device-secret"}
	for _, tc := range []struct {
		name  string
		valid bool
		cause error
		want  codes.Code
	}{
		{"active", true, nil, codes.OK},
		{"revoked", false, nil, codes.Unauthenticated},
		{"offline", false, errors.New("database offline"), codes.Unavailable},
		{"deadline", false, context.DeadlineExceeded, codes.DeadlineExceeded},
		{"canceled", false, context.Canceled, codes.Canceled},
	} {
		t.Run(tc.name, func(t *testing.T) {
			err := Check(t.Context(), credentials, func(context.Context, string, string, string) (bool, error) { return tc.valid, tc.cause })
			if got := status.Code(err); got != tc.want {
				t.Fatalf("got %s, want %s", got, tc.want)
			}
		})
	}
}
