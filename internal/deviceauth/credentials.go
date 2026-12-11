// Package deviceauth authenticates device-facing RPC requests.
package deviceauth

import (
	"context"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"iot/internal/contracts"
	corev1 "iot/proto/core/v1"
)

func Check(ctx context.Context, credential *corev1.DeviceCredentials, verify func(context.Context, string, string, string) (bool, error)) error {
	tenant, device, secret := credential.GetTenantId(), credential.GetDeviceId(), credential.GetSecret()
	if contracts.ValidateDeviceIdentity(tenant, device) != nil || contracts.ValidateDeviceSecret(secret) != nil {
		return status.Error(codes.Unauthenticated, "invalid device credential")
	}
	valid, err := verify(ctx, tenant, device, secret)
	if err != nil {
		if st := status.FromContextError(err); st.Code() != codes.Unknown {
			return st.Err()
		}
		return status.Error(codes.Unavailable, "device authentication unavailable")
	}
	if !valid {
		return status.Error(codes.Unauthenticated, "invalid device credential")
	}
	return nil
}
