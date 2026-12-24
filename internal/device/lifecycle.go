// Package device handles credential and lifecycle changes under the device lock.
package device

import (
	"errors"

	"iot/internal/contracts"
)

var ErrRevisionConflict = errors.New("device registry revision conflict")

type Update struct {
	Revision  int64   `json:"revision"`
	SiteID    *string `json:"siteId,omitempty"`
	Lifecycle string  `json:"lifecycle,omitempty"`
	Secret    string  `json:"secret,omitempty"`
	Revoke    bool    `json:"revoke,omitempty"`
}

type Change struct {
	Revision   int64
	SiteID     *string
	lifecycle  string
	SecretHash *string
	revoked    bool
}

// Prepare validates the change and hashes any replacement before opening a transaction.
func (update Update) Prepare() (Change, error) {
	if update.SiteID == nil && update.Lifecycle == "" && update.Secret == "" && !update.Revoke {
		return Change{}, contracts.ErrInvalidPayload
	}
	if update.Revision < 1 || update.SiteID != nil && *update.SiteID != "" && !contracts.IsValidTopicPart(*update.SiteID) ||
		update.Lifecycle != "" && update.Lifecycle != "active" && update.Lifecycle != "disabled" && update.Lifecycle != "retired" ||
		(update.Revoke || update.Lifecycle == "retired") && update.Secret != "" {
		return Change{}, contracts.ErrInvalidPayload
	}
	var nextHash *string
	if update.Secret != "" {
		hash, err := HashSecret(update.Secret)
		if err != nil {
			return Change{}, contracts.ErrInvalidPayload
		}
		nextHash = &hash
	}
	if update.Revoke || update.Lifecycle == "retired" {
		empty := ""
		nextHash = &empty
	}
	var site *string
	if update.SiteID != nil {
		value := *update.SiteID
		site = &value
	}
	return Change{Revision: update.Revision, SiteID: site, lifecycle: update.Lifecycle, SecretHash: nextHash, revoked: update.Revoke}, nil
}

func (c Change) Withdrawn() bool {
	return c.revoked || c.lifecycle == "disabled" || c.Retires()
}

// Only permanent retirement closes existing alarms. Temporary withdrawal
// clears pending threshold timers but leaves active alarms intact.
func (c Change) Retires() bool     { return c.lifecycle == "retired" }
func (c Change) Lifecycle() string { return c.lifecycle }
