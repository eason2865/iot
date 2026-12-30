package console

import (
	"strings"
	"testing"
)

func TestConsoleEmailSyntax(t *testing.T) {
	for _, input := range []string{"", " ", "alice", "@example.org", "a@b", "a@-bad.example", "a@example-.org",
		"a@exam_ple.org", "a@a..org", "a.b..c@example.org", "a@@example.org", "a b@example.org",
		"Name <a@example.org>", "a@example.org (name)", "a@example.org,b@example.org",
		"a@example.org\n", "a@tést.org", "K@example.org", strings.Repeat("a", 65) + "@example.org"} {
		if email := normalizeEmail(input); email != "" {
			t.Errorf("accepted %q as %q", input, email)
		}
	}
	// Reserved, non-deliverable domains are valid. No mail or DNS is required.
	if got := normalizeEmail("  First.Last+Lab@Team.Example.invalid "); got != "first.last+lab@team.example.invalid" {
		t.Fatalf("unexpected canonical email: %q", got)
	}
}

func TestConsoleConfiguredEmailRequiredAndUnique(t *testing.T) {
	for _, email := range []string{"", "invalid", " A@example.org "} {
		users := map[string]account{"alice": {Email: "a@example.org"}, "bob": {Email: email}}
		if _, err := configuredEmails(users); err == nil {
			t.Errorf("invalid initial user email %q accepted", email)
		}
	}
	users := map[string]account{"alice@example.org": {Email: "  Bob@Example.org "}}
	index, err := configuredEmails(users)
	if err != nil || users["alice@example.org"].Email != "bob@example.org" || index["bob@example.org"] != "alice@example.org" || index["alice@example.org"] != "" {
		t.Fatalf("invalid static directory %v: %v", index, err)
	}
}
