// Package iam defines the console's tenant permissions. Platform roles are
// separate and cannot be acquired through a tenant permission or role.
package iam

import (
	_ "embed"
	"encoding/json"
	"slices"
)

// The web console imports the same catalog. Each entry names its preset,
// localized labels and any read capabilities the operation requires.
//
//go:embed permissions.json
var data []byte

var catalog map[string][]string

func init() {
	if err := json.Unmarshal(data, &catalog); err != nil {
		panic(err)
	}
}

type Grant struct {
	RegisterDevices bool     `json:"registerDevices,omitempty"`
	Write           bool     `json:"write"`
	Diagnose        bool     `json:"diagnose"`
	Permissions     []string `json:"permissions,omitempty"`
	Roles           []string `json:"roles,omitempty"`
}

func ValidPermissions(ids []string) bool {
	if len(ids) == 0 || len(ids) > len(catalog) {
		return false
	}
	for i, id := range ids {
		if _, ok := catalog[id]; !ok || slices.Contains(ids[:i], id) {
			return false
		}
	}
	return true
}

func (g Grant) Valid() bool {
	if (!g.custom() && (g.Roles != nil || g.Permissions != nil)) || len(g.Roles) > 32 || (len(g.Permissions) > 0 && !ValidPermissions(g.Permissions)) {
		return false
	}
	for i, role := range g.Roles {
		if role == "" || slices.Contains(g.Roles[:i], role) {
			return false
		}
	}
	return !g.custom() || (!g.Write && !g.Diagnose && !g.RegisterDevices)
}

func (g Grant) custom() bool { return len(g.Permissions)+len(g.Roles) > 0 }

// Fine-grained grants form an allowlist, including the associated read
// dependencies. Preset accounts get tenant read access and selected bundles.
func (g Grant) Can(id string) bool {
	entry, ok := catalog[id]
	if !ok {
		return false
	}
	if g.custom() {
		for _, assigned := range g.Permissions {
			if spec, ok := catalog[assigned]; ok && (assigned == id || slices.Contains(spec[3:], id)) {
				return true
			}
		}
		return false
	}
	switch entry[0] {
	case "read":
		return true
	case "write":
		return g.Write
	case "manage":
		return g.RegisterDevices
	case "diagnose":
		return g.Diagnose
	case "ota":
		return g.RegisterDevices && g.Write
	}
	return false
}

// Resolve returns a session projection. Stored accounts keep only direct
// assignments, so removing a role can never leave its permissions behind.
func (g Grant) Resolve(roles map[string][]string) (Grant, bool) {
	if len(g.Roles) > 0 {
		g.Permissions = slices.Clone(g.Permissions)
	}
	for _, name := range g.Roles {
		ids, ok := roles[name]
		if !ok || !ValidPermissions(ids) {
			return Grant{}, false
		}
		for _, id := range ids {
			if !slices.Contains(g.Permissions, id) {
				g.Permissions = append(g.Permissions, id)
			}
		}
	}
	return g, true
}
