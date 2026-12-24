package device

import (
	"slices"
	"strings"

	"iot/internal/contracts"
)

type Registration struct {
	DeviceID  string `json:"deviceId"`
	ProductID string `json:"productId"`
	SiteID    string `json:"siteId"`
	Secret    string `json:"secret"`
}

type PreparedRegistration struct{ DeviceID, ProductID, SiteID, SecretHash string }

func (r Registration) Prepare() (PreparedRegistration, error) {
	if err := contracts.ValidateProductID(r.ProductID); err != nil {
		return PreparedRegistration{}, err
	}
	if !contracts.IsValidTopicPart(r.DeviceID) || r.SiteID != "" && !contracts.IsValidTopicPart(r.SiteID) {
		return PreparedRegistration{}, contracts.ErrInvalidTopicPart
	}
	hash, err := HashSecret(r.Secret)
	if err != nil {
		return PreparedRegistration{}, err
	}
	return PreparedRegistration{r.DeviceID, r.ProductID, r.SiteID, hash}, nil
}

func PrepareBatch(devices []Registration) ([]PreparedRegistration, error) {
	if len(devices) == 0 || len(devices) > 20 {
		return nil, contracts.ErrInvalidPayload
	}
	// Every concurrent batch acquires unique-index locks in device order.
	devices = slices.Clone(devices)
	slices.SortFunc(devices, func(a, b Registration) int { return strings.Compare(a.DeviceID, b.DeviceID) })
	batch := make([]PreparedRegistration, len(devices))
	for i, row := range devices {
		if row.SiteID == "" || i > 0 && row.DeviceID == devices[i-1].DeviceID {
			return nil, contracts.ErrInvalidPayload
		}
		prepared, err := row.Prepare()
		if err != nil {
			return nil, contracts.ErrInvalidPayload
		}
		batch[i] = prepared
	}
	return batch, nil
}
