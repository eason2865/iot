// Package managementwire maps Core RPC results to management HTTP contracts.
package managementwire

import (
	"context"
	"encoding/json"
	"errors"
	"math/rand/v2"
	"time"

	"github.com/go-kratos/kratos/v3/middleware/circuitbreaker"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"

	"iot/internal/contracts"
	corev1 "iot/proto/core/v1"
)

type CommandRequest struct {
	Payload    json.RawMessage `json:"payload"`
	TTLSeconds optionalTTL     `json:"ttlSeconds"`
}

// A pointer field alone would silently turn an explicit null into the default TTL.
type optionalTTL struct{ seconds *int32 }

func (t *optionalTTL) UnmarshalJSON(raw []byte) error {
	if err := json.Unmarshal(raw, &t.seconds); err != nil || t.seconds == nil {
		return errors.New("ttlSeconds must be an integer")
	}
	return nil
}

func SubmitCommand(ctx context.Context, client corev1.CoreServiceClient, tenant, device, key string, req CommandRequest) (contracts.CommandResponse, error) {
	ctx, cancel := context.WithTimeout(ctx, RPCTimeout)
	defer cancel()
	input := &corev1.CreateCommandRequest{TenantId: tenant, DeviceId: device, IdempotencyKey: key, Payload: req.Payload, TtlSeconds: req.TTLSeconds.seconds}
	res, err := client.CreateCommand(ctx, input)
	// A lost RPC response may follow a committed insert. Only the same key
	// can safely retry, and both calls share the original request deadline.
	if key != "" && status.Code(err) == codes.Unavailable {
		delay := 100 * time.Millisecond
		if errors.Is(err, circuitbreaker.ErrNotAllowed) {
			// Kratos counts local rejections in its three-second failure
			// window. Give it time to recover and spread out pending callers.
			delay = 3*time.Second + rand.N(500*time.Millisecond)
		}
		select {
		case <-ctx.Done():
			return contracts.CommandResponse{}, status.FromContextError(ctx.Err()).Err()
		case <-time.After(delay):
			if ctx.Err() != nil {
				return contracts.CommandResponse{}, status.FromContextError(ctx.Err()).Err()
			}
			res, err = client.CreateCommand(ctx, input)
		}
	}
	if err != nil {
		return contracts.CommandResponse{}, err
	}
	return Command(res.GetCommand()), nil
}

func Command(command *corev1.Command) contracts.CommandResponse {
	if command == nil {
		return contracts.CommandResponse{}
	}
	return contracts.CommandResponse{
		ID:            command.GetId(),
		TenantID:      command.GetTenantId(),
		DeviceID:      command.GetDeviceId(),
		Status:        contracts.CommandStatus(command.GetStatus()),
		TimeoutReason: command.GetTimeoutReason(),
		Payload:       json.RawMessage(command.GetPayload()),
		CreatedAt:     Timestamp(command.GetCreatedAt()),
		UpdatedAt:     Timestamp(command.GetUpdatedAt()),
		ExpiresAt:     Timestamp(command.GetExpiresAt()),
		Result:        resultFromPB(command.GetResult()),
	}
}

func resultFromPB(result *corev1.CommandResult) *contracts.CommandResult {
	if result == nil {
		return nil
	}
	return &contracts.CommandResult{Status: contracts.CommandStatus(result.Status), ErrorCode: result.ErrorCode, Payload: json.RawMessage(result.Payload)}
}

func Timestamp(ts *timestamppb.Timestamp) time.Time {
	if ts == nil {
		return time.Time{}
	}
	return ts.AsTime()
}
