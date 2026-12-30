package console

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"net/http"
	"sort"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	"iot/internal/contracts"
)

func (g *gateway) bootstrapAccounts() error {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	tx, err := g.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if _, err = tx.ExecContext(ctx, "SELECT pg_advisory_xact_lock(148373, 1)"); err != nil {
		return err
	}
	var populated bool
	if err = tx.QueryRowContext(ctx, "SELECT EXISTS(SELECT 1 FROM console_accounts)").Scan(&populated); err != nil {
		return errors.New("check db/init.sql and console account permissions before starting management-api")
	}
	if !populated {
		admin := false
		for name, a := range g.Users {
			data, err := json.Marshal(a.Access)
			if err != nil {
				return err
			}
			if _, err = tx.ExecContext(ctx, "INSERT INTO console_accounts(username,key_hash,access) VALUES($1,$2,$3)", name, a.Digest, data); err != nil {
				return err
			}
			if _, err = tx.ExecContext(ctx, `INSERT INTO console_audit(actor,action,target,http_status,finished_at,changes)
 VALUES ('部署初始化','account.bootstrap',$1,201,clock_timestamp(),jsonb_build_object('before',null,'after',$2::jsonb,'keyChanged',true))`, name, data); err != nil {
				return err
			}
			admin = admin || (a.ManageUsers && !a.Disabled)
		}
		if !admin {
			return errors.New("console bootstrap requires an explicitly configured manageUsers administrator")
		}
	}
	return tx.Commit()
}

func (g *gateway) lookup(ctx context.Context, name string) (account, error) {
	if g.db == nil {
		a := g.Users[name]
		if g.sso != nil {
			a.binding = g.sso.staticBindings[name]
		}
		return a, nil
	}
	var a account
	var data []byte
	var err error
	if g.sso == nil {
		err = g.db.QueryRowContext(ctx, "SELECT key_hash,access,revision FROM console_accounts WHERE username=$1", name).Scan(&a.Digest, &data, &a.Revision)
	} else {
		var subject string
		err = g.db.QueryRowContext(ctx, `SELECT a.key_hash,a.access,a.revision,COALESCE(i.subject,''),COALESCE(i.display_name,'')
 FROM console_accounts a LEFT JOIN console_oidc_identities i ON i.username=a.username AND i.issuer=$2
 WHERE a.username=$1`, name, g.OIDC.Issuer).Scan(&a.Digest, &data, &a.Revision, &subject, &a.displayName)
		if subject != "" && g.OIDC.matches(subject, name, a.Digest != "") {
			a.binding = g.sso.binding(subject)
		}
	}
	if errors.Is(err, sql.ErrNoRows) {
		return account{}, nil
	}
	if err != nil {
		return account{}, err
	}
	if err = json.Unmarshal(data, &a.Access); err != nil {
		return account{}, err
	}
	if err := g.resolveRoles(ctx, name, &a); err != nil {
		return account{}, err
	}
	// A removed infrastructure credential immediately makes that tenant inaccessible.
	for t := range a.Tenants {
		if _, ok := g.Tenants[t]; !ok {
			delete(a.Tenants, t)
		}
	}
	return a, nil
}

func validName(s string) bool {
	return s != "" && s != "." && s != ".." && len(s) <= 128 && s == strings.TrimSpace(s) && utf8.ValidString(s) && !strings.ContainsAny(s, "/\\") && strings.IndexFunc(s, unicode.IsControl) < 0
}

type directoryIdentity struct {
	oidcProfile
	Issuer string `json:"issuer"`
}

type accountRow struct {
	OIDC     *directoryIdentity `json:"oidc,omitempty"`
	OIDCOnly bool               `json:"oidcOnly,omitempty"`
	Username string             `json:"username"`
	Revision int64              `json:"revision"`
	Access
}

func reply(w http.ResponseWriter, value any) {
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(value)
}

func (g *gateway) listAccounts(w http.ResponseWriter, r *http.Request) {
	if !current(r).ManageUsers {
		http.Error(w, "需要人员管理权限", 403)
		return
	}
	rows, err := g.db.QueryContext(r.Context(), `SELECT a.username,a.revision,a.access,a.key_hash='',
 COALESCE(i.issuer,''),COALESCE(i.subject,''),COALESCE(i.display_name,''),COALESCE(i.email,'')
 FROM console_accounts a LEFT JOIN console_oidc_identities i USING(username)
 WHERE a.username COLLATE "C" > $1 ORDER BY a.username COLLATE "C" LIMIT 51`, r.URL.Query().Get("cursor"))
	if err != nil {
		http.Error(w, "人员目录暂不可用", 503)
		return
	}
	defer rows.Close()
	items := []accountRow{}
	cursor := ""
	for rows.Next() {
		if len(items) == 50 {
			cursor = items[49].Username
			break
		}
		var row accountRow
		var data []byte
		var profile directoryIdentity
		if rows.Scan(&row.Username, &row.Revision, &data, &row.OIDCOnly, &profile.Issuer, &profile.Subject, &profile.DisplayName, &profile.Email) != nil || json.Unmarshal(data, &row.Access) != nil {
			http.Error(w, "读取人员失败", 503)
			return
		}
		if profile.Subject != "" {
			row.OIDC = &profile
		}
		items = append(items, row)
	}
	if rows.Err() != nil {
		http.Error(w, "读取人员失败", 503)
		return
	}
	tenants := make([]string, 0, len(g.Tenants))
	diagnosable := map[string]bool{}
	for t, c := range g.Tenants {
		tenants = append(tenants, t)
		diagnosable[t] = g.agent != "" && c.Operator != ""
	}
	sort.Strings(tenants)
	// Release the directory cursor before requesting another connection on full pages.
	rows.Close()
	roles, err := readRoles(r.Context(), g.db)
	if err != nil {
		http.Error(w, "人员目录暂不可用", 503)
		return
	}
	reply(w, map[string]any{"roles": roles, "items": items, "nextCursor": cursor, "tenants": tenants, "diagnosable": diagnosable, "alertsAvailable": g.agent != "" && g.AlertToken != ""})
}

func (g *gateway) changeAccount(w http.ResponseWriter, r *http.Request) {
	actor := current(r)
	if !actor.ManageUsers {
		http.Error(w, "需要人员管理权限", 403)
		return
	}
	var in struct {
		Username      string           `json:"username"`
		Key           string           `json:"key"`
		Revision      int64            `json:"revision"`
		Access        *Access          `json:"access"`
		RoleRevisions map[string]int64 `json:"roleRevisions"`
	}
	if contracts.DecodeRequestJSON(http.MaxBytesReader(w, r.Body, 64<<10), &in) != nil || in.Access == nil {
		http.Error(w, "人员配置无效", 400)
		return
	}
	create := r.Method == http.MethodPost
	name := r.PathValue("user")
	if create {
		name = in.Username
	} else if in.Username != "" && in.Username != name {
		http.Error(w, "账号不匹配", 400)
		return
	}
	if !validName(name) || (create && (in.Revision != 0 || len(in.Key) < 32)) || (in.Key != "" && (len(in.Key) < 32 || len(in.Key) > 256)) {
		http.Error(w, "账号或密钥无效", 400)
		return
	}
	if actor.name == name {
		http.Error(w, "请由其他管理员变更本账号", 403)
		return
	}
	if len(in.Access.Tenants) == 0 && !in.Access.Disabled {
		http.Error(w, "启用的账号至少需要一个租户", 400)
		return
	}
	if in.Access.PlatformAlerts && (g.AlertToken == "" || g.agent == "") {
		http.Error(w, "平台运维尚未配置", 400)
		return
	}
	ctx := r.Context()
	tx, err := g.db.BeginTx(ctx, nil)
	if err != nil {
		http.Error(w, "人员服务暂不可用", 503)
		return
	}
	defer tx.Rollback()
	if !lockAdministrator(w, r, tx) || !g.validateGrants(w, r, tx, in.Access.Tenants, in.RoleRevisions) {
		return
	}
	var old json.RawMessage
	var rev int64
	var oidcOnly bool
	err = tx.QueryRowContext(ctx, "SELECT revision,access,key_hash='' FROM console_accounts WHERE username=$1 FOR UPDATE", name).Scan(&rev, &old, &oidcOnly)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		http.Error(w, "读取人员失败", 503)
		return
	}
	if create && rev != 0 {
		http.Error(w, "账号已存在", 409)
		return
	}
	if !create && rev == 0 {
		http.Error(w, "账号不存在", 404)
		return
	}
	if oidcOnly && in.Key != "" {
		http.Error(w, "统一登录账号不支持个人访问密钥", 400)
		return
	}
	if in.Revision != rev {
		http.Error(w, "人员配置已变更，请刷新后重试", 409)
		return
	}
	next, _ := json.Marshal(in.Access)
	keyHash := ""
	if in.Key != "" {
		digest := sha256.Sum256([]byte(in.Key))
		keyHash = hex.EncodeToString(digest[:])
	}
	code := http.StatusOK
	if create {
		_, err = tx.ExecContext(ctx, "INSERT INTO console_accounts(username,key_hash,access) VALUES($1,$2,$3)", name, keyHash, next)
		code = http.StatusCreated
	} else {
		_, err = tx.ExecContext(ctx, "UPDATE console_accounts SET key_hash=COALESCE(NULLIF($2,''),key_hash),access=$3,revision=revision+1 WHERE username=$1", name, keyHash, next)
	}
	if err != nil {
		http.Error(w, "保存人员失败", 503)
		return
	}
	changes, _ := json.Marshal(map[string]any{"before": old, "after": in.Access, "keyChanged": in.Key != ""})
	id := ctx.Value(auditKey{}).(*auditScope).id
	if _, err = tx.ExecContext(ctx, "UPDATE console_audit SET finished_at=clock_timestamp(),http_status=$2,changes=$3,target=$4 WHERE id=$1", id, code, changes, name); err != nil {
		http.Error(w, "保存审计失败", 503)
		return
	}
	if tx.Commit() != nil {
		http.Error(w, "无法确认变更，请刷新人员列表", 503)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	json.NewEncoder(w).Encode(map[string]any{"username": name, "revision": rev + 1})
}

func lockAdministrator(w http.ResponseWriter, r *http.Request, tx *sql.Tx) bool {
	ctx, actor := r.Context(), current(r)
	// Mutations serialize across replicas. Recheck the actor under the lock so
	// an already revoked administrator cannot commit a previously admitted edit.
	if _, err := tx.ExecContext(ctx, "SELECT pg_advisory_xact_lock(148373, 1)"); err != nil {
		http.Error(w, "变更失败", 503)
		return false
	}
	var fresh bool
	if err := tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM console_accounts WHERE username=$1 AND revision=$2 AND access @> '{"manageUsers":true}' AND NOT access @> '{"disabled":true}')`, actor.name, actor.Revision).Scan(&fresh); err != nil {
		http.Error(w, "无法核验权限", 503)
		return false
	}
	if !fresh {
		http.Error(w, "请重新登录", 401)
		return false
	}
	return true
}
