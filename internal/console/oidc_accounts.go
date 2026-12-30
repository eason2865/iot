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
	Email       string
	DisplayName string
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

func (g *gateway) syncIdentity(ctx context.Context, p *oidcProfile) (string, error) {
	if g.db == nil {
		return g.sso.staticUsers[p.Email], nil
	}
	tx, err := g.db.BeginTx(ctx, nil)
	if err != nil {
		return "", err
	}
	defer tx.Rollback()

	// The unique mailbox also arbitrates concurrent first logins and local
	// account creation. Never overwrite grants, credentials or disabled state.
	grants := make(map[string]Grant)
	for _, tenant := range g.OIDC.DefaultTenants {
		grants[tenant] = Grant{}
	}
	access, _ := json.Marshal(Access{Tenants: grants})
	var before []byte
	name := "oidc-" + rand.Text()
	action := "account.oidc.create"
	result, err := tx.ExecContext(ctx, `INSERT INTO console_accounts(username,key_hash,access,email,display_name,last_oidc_login_at)
 VALUES($1,'',$2,$3,$4,clock_timestamp()) ON CONFLICT (email) DO NOTHING`, name, access, p.Email, p.DisplayName)
	if err != nil {
		return "", err
	}
	if created, err := result.RowsAffected(); err != nil {
		return "", err
	} else if created == 0 {
		var firstLogin bool
		err = tx.QueryRowContext(ctx, `SELECT username,access,last_oidc_login_at IS NULL FROM console_accounts
 WHERE email=$1 AND NOT access @> '{"disabled":true}' FOR UPDATE`, p.Email).Scan(&name, &access, &firstLogin)
		if errors.Is(err, sql.ErrNoRows) {
			return "", nil
		}
		if err != nil {
			return "", err
		}
		if _, err = tx.ExecContext(ctx, `UPDATE console_accounts SET display_name=$2,last_oidc_login_at=clock_timestamp() WHERE username=$1`, name, p.DisplayName); err != nil {
			return "", err
		}
		if !firstLogin {
			return name, tx.Commit()
		}
		action = "account.oidc.link"
		before = access // Linking preserves the locked account's grants.
	}
	_, err = tx.ExecContext(ctx, `INSERT INTO console_audit(actor,action,target,http_status,finished_at,changes)
 VALUES('OIDC',$1,$2,200,clock_timestamp(),jsonb_build_object('before',$3::jsonb,'after',$4::jsonb,'keyChanged',false))`, action, name, before, access)
	if err != nil {
		return "", err
	}
	return name, tx.Commit()
}
