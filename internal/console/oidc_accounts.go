package console

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/json"
	"errors"
	"strings"
	"unicode"
)

type oidcProfile struct {
	Subject     string `json:"subject"`
	DisplayName string `json:"displayName"`
	Email       string `json:"email"`
}

func validSubject(sub string) bool {
	return len(sub) <= 255 && strings.TrimSpace(sub) != "" && strings.IndexFunc(sub, func(r rune) bool { return r < 32 || r > 126 }) < 0
}

func profileText(value string) string {
	value = strings.TrimSpace(value)
	if len(value) > 512 || strings.IndexFunc(value, unicode.IsControl) >= 0 {
		return ""
	}
	return value
}

// Explicit mappings are required for local accounts. Never silently transfer
// a provisioned identity to a local account after a configuration change.
func (c *oidcConfig) matches(subject, name string, local bool) bool {
	target := c.Subjects[subject]
	if local {
		return target == name
	}
	return target == ""
}

// The issuer and subject are the only identity key. A profile name or email
// can change, and must never grant access to an existing local account.
func (g *gateway) syncIdentity(ctx context.Context, p *oidcProfile) (string, error) {
	mapped := g.OIDC.Subjects[p.Subject]
	if g.db == nil {
		return mapped, nil
	}
	tx, err := g.db.BeginTx(ctx, nil)
	if err != nil {
		return "", err
	}
	defer tx.Rollback()
	issuer := g.OIDC.Issuer
	// Serialize first login for this identity across gateway replicas. There
	// is no account row to lock yet. Other subjects can still sign in.
	if _, err = tx.ExecContext(ctx, `SELECT pg_advisory_xact_lock(hashtextextended($1,0))`, issuer+"\n"+p.Subject); err != nil {
		return "", err
	}
	var name string
	var disabled, local bool
	err = tx.QueryRowContext(ctx, `SELECT a.username, a.access @> '{"disabled":true}', a.key_hash<>''
 FROM console_oidc_identities i JOIN console_accounts a USING(username)
 WHERE i.issuer=$1 AND i.subject=$2 FOR UPDATE OF a`, issuer, p.Subject).Scan(&name, &disabled, &local)
	switch {
	case errors.Is(err, sql.ErrNoRows):
		name, err = g.linkIdentity(ctx, tx, p, mapped)
		if err != nil || name == "" {
			return "", err
		}
	case err != nil:
		return "", err
	case disabled || !g.OIDC.matches(p.Subject, name, local):
		return "", nil
	default:
		_, err = tx.ExecContext(ctx, `UPDATE console_oidc_identities
 SET display_name=$3,email=$4,last_login_at=clock_timestamp() WHERE issuer=$1 AND subject=$2`, issuer, p.Subject, p.DisplayName, p.Email)
		if err != nil {
			return "", err
		}
	}
	return name, tx.Commit()
}

func (g *gateway) linkIdentity(ctx context.Context, tx *sql.Tx, p *oidcProfile, name string) (string, error) {
	action := "account.oidc.link"
	var access []byte
	if name == "" {
		action = "account.oidc.create"
		name = "oidc-" + rand.Text()
		grants := make(map[string]Grant)
		for _, tenant := range g.OIDC.DefaultTenants {
			grants[tenant] = Grant{}
		}
		access, _ = json.Marshal(Access{Tenants: grants})
		// Empty digest disables the local credential path for provisioned accounts.
		if _, err := tx.ExecContext(ctx, `INSERT INTO console_accounts(username,key_hash,access) VALUES($1,'',$2)`, name, access); err != nil {
			return "", err
		}
	} else {
		err := tx.QueryRowContext(ctx, `SELECT access FROM console_accounts WHERE username=$1 AND key_hash<>''
 AND NOT access @> '{"disabled":true}' FOR UPDATE`, name).Scan(&access)
		if errors.Is(err, sql.ErrNoRows) {
			return "", nil
		}
		if err != nil {
			return "", err
		}
	}
	result, err := tx.ExecContext(ctx, `INSERT INTO console_oidc_identities(issuer,subject,username,display_name,email)
 VALUES($1,$2,$3,$4,$5) ON CONFLICT DO NOTHING`, g.OIDC.Issuer, p.Subject, name, p.DisplayName, p.Email)
	if err != nil {
		return "", err
	}
	if n, err := result.RowsAffected(); err != nil || n != 1 {
		return "", err
	}
	_, err = tx.ExecContext(ctx, `INSERT INTO console_audit(actor,action,target,http_status,finished_at,changes)
 VALUES('OIDC',$1,$2,200,clock_timestamp(),jsonb_build_object('after',$3::jsonb,'keyChanged',false))`, action, name, access)
	return name, err
}
