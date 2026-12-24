// Package ota coordinates signed firmware releases for individual hardware models.
package ota

import (
	"context"
	"crypto/ed25519"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/emptypb"

	"iot/internal/contracts"
	"iot/internal/ota/application"
	"iot/internal/ota/domain"
	pb "iot/proto/core/v1"
)

type Repository interface {
	application.Rollouts
	ListRollouts(context.Context, string, string) (*domain.Page[domain.Summary], error)
	ReadRollout(context.Context, string, string) (*domain.Detail, error)
	Publish(context.Context, string, string, domain.Firmware) error
	ListFirmware(context.Context, string, string) (*domain.Page[domain.Release], error)
	ListInventory(context.Context, string, string) (*domain.Page[domain.Device], error)
	DeviceFirmware(context.Context, string, string) (*domain.DeviceState, error)
	Poll(context.Context, string, domain.Device, func(domain.Firmware) bool) (*domain.Assignment, error)
	Report(context.Context, domain.Report) error
	ClaimNotifications(context.Context, int) ([]domain.Notification, error)
	FinishNotification(context.Context, domain.Notification, bool) error
	Expire(context.Context) (bool, error)
}

type Service struct {
	pb.UnimplementedOTAServiceServer
	store Repository
	keys  map[string]map[string]string

	authenticate func(context.Context, string, string, string) (bool, error)
	notify       func(context.Context, domain.Notification) error
}

func New(store Repository, keys string, authenticate func(context.Context, string, string, string) (bool, error), notify func(context.Context, domain.Notification) error) (*Service, error) {
	s := &Service{store: store, authenticate: authenticate, notify: notify}
	if keys != "" {
		if err := json.Unmarshal([]byte(keys), &s.keys); err != nil {
			return nil, fmt.Errorf("invalid OTA_SIGNING_KEYS JSON")
		}
	}
	for tenant, products := range s.keys {
		for product, encoded := range products {
			key, err := base64.StdEncoding.DecodeString(encoded)
			if !contracts.IsValidTenantID(tenant) || contracts.ValidateProductID(product) != nil || err != nil || len(key) != ed25519.PublicKeySize {
				return nil, fmt.Errorf("invalid OTA signing key for tenant/product")
			}
		}
	}
	return s, nil
}

func invalid(s string) error  { return status.Error(codes.InvalidArgument, s) }
func conflict(s string) error { return status.Error(codes.Aborted, s) }

func rpcError(err error) error {
	var c domain.Conflict
	var bad domain.Invalid
	switch {
	case errors.Is(err, domain.ErrNotFound):
		return status.Error(codes.NotFound, err.Error())
	case errors.Is(err, domain.ErrUnsupported), errors.Is(err, domain.ErrProduct):
		return status.Error(codes.FailedPrecondition, err.Error())
	case errors.As(err, &bad):
		return invalid(bad.Error())
	case errors.As(err, &c):
		return conflict(c.Error())
	default:
		return err
	}
}

func empty(err error) (*emptypb.Empty, error) {
	if err != nil {
		return nil, rpcError(err)
	}
	return &emptypb.Empty{}, nil
}
