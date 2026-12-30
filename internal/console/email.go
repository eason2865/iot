package console

import (
	"errors"
	"net/mail"
	"regexp"
	"strings"
)

// Accept a single ASCII mailbox with a DNS-style domain. Checking syntax
// here never contacts a mail server. Plus tags and dots are significant.
const emailLabel = `[a-zA-Z0-9]([a-zA-Z0-9-]{0,61}[a-zA-Z0-9])?`

var emailDomain = regexp.MustCompile(`^` + emailLabel + `(\.` + emailLabel + `)+$`)

func normalizeEmail(raw string) string {
	email := strings.Trim(raw, " ")
	local, domain, ok := strings.Cut(email, "@")
	if !ok || len(email) > 254 || len(local) > 64 || !emailDomain.MatchString(domain) ||
		strings.IndexFunc(local, func(r rune) bool { return r <= 32 || r > 126 }) >= 0 {
		return ""
	}
	address, err := mail.ParseAddress(email)
	if err != nil || address.Address != email {
		return ""
	}
	return strings.ToLower(email)
}

// A local username is never used as an implicit email assignment.
func configuredEmails(users map[string]account) (map[string]string, error) {
	index := make(map[string]string, len(users))
	for name, a := range users {
		a.Email = normalizeEmail(a.Email)
		if a.Email == "" || index[a.Email] != "" || !validName(name) {
			return nil, errors.New("missing, invalid or duplicate console account email")
		}
		users[name], index[a.Email] = a, name
	}
	return index, nil
}
