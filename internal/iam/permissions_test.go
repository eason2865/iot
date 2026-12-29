package iam

import (
	"slices"
	"testing"
)

func TestCatalog(t *testing.T) {
	for id, spec := range catalog {
		if len(spec) < 3 || spec[1] == "" || spec[2] == "" || !(Grant{Write: true, RegisterDevices: true, Diagnose: true}).Can(id) {
			t.Fatalf("invalid permission %q", id)
		}
		for _, read := range spec[3:] {
			entry, ok := catalog[read]
			if !ok || entry[0] != "read" {
				t.Fatalf("%s implies invalid read %s", id, read)
			}
			for _, nested := range entry[3:] {
				if !slices.Contains(spec[3:], nested) {
					t.Fatalf("%s missing %s", id, nested)
				}
			}
		}
	}
}

func TestExplicitPermissions(t *testing.T) {
	for _, bad := range []Grant{
		{Permissions: []string{"*"}}, {Permissions: []string{"manageUsers"}}, {Permissions: []string{"command:send", "command:send"}},
		{Permissions: []string{}}, {Roles: []string{"a", "a"}}, {Roles: []string{"a"}, Write: true},
	} {
		if bad.Valid() {
			t.Fatalf("accepted %+v", bad)
		}
	}
	g := Grant{Permissions: []string{"command:send"}, Roles: []string{"night"}}
	if _, ok := g.Resolve(nil); ok {
		t.Fatal("accepted missing role")
	}
	resolved, ok := g.Resolve(map[string][]string{"night": {"alarm:confirm", "command:send"}})
	if !ok || len(resolved.Permissions) != 2 || len(g.Permissions) != 1 {
		t.Fatal("resolution", resolved)
	}
	for _, id := range []string{"command:send", "command:view", "device:view", "alarm:confirm", "fleet:view"} {
		if !resolved.Can(id) {
			t.Fatal(id)
		}
	}
	for _, id := range []string{"overview:view", "ota:view", "device:retire", "history:export", "alarm:rule:create", "dlq:replay", "unknown"} {
		if resolved.Can(id) {
			t.Fatal(id)
		}
	}
}
