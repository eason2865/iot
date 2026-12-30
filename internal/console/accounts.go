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

	"github.com/jackc/pgx/v5/pgconn"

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
			if _, err = tx.ExecContext(ctx, "INSERT INTO console_accounts(username,email,key_hash,access) VALUES($1,$2,$3,$4)", name, a.Email, a.Digest, data); err != nil {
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
		return g.Users[name], nil
	}
	var a account
	var data []byte
	err := g.db.QueryRowContext(ctx, `SELECT key_hash,access,revision,email,display_name
 FROM console_accounts WHERE username=$1`, name).Scan(&a.Digest, &data, &a.Revision, &a.Email, &a.displayName)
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

type accountRow struct {
	Email       string `json:"email"`
	DisplayName string `json:"displayName,omitempty"`
	OIDCOnly    bool   `json:"oidcOnly,omitempty"`
	Username    string `json:"username"`
	Revision    int64  `json:"revision"`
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
	rows, err := g.db.QueryContext(r.Context(), `SELECT username,revision,access,key_hash='',email,display_name
 FROM console_accounts
 WHERE username COLLATE "C" > $1 ORDER BY username COLLATE "C" LIMIT 51`, r.URL.Query().Get("cursor"))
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
		if rows.Scan(&row.Username, &row.Revision, &data, &row.OIDCOnly, &row.Email, &row.DisplayName) != nil || json.Unmarshal(data, &row.Access) != nil {
			http.Error(w, "读取人员失败", 503)
			return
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
		diagnosable[t] = g.commandDiagnosisAvailable(c)
	}
	sort.Strings(tenants)
	// Release the directory cursor before requesting another connection on full pages.
	rows.Close()
	roles, err := readRoles(r.Context(), g.db)
	if err != nil {
		http.Error(w, "人员目录暂不可用", 503)
		return
	}
	reply(w, map[string]any{"roles": roles, "items": items, "nextCursor": cursor, "tenants": tenants, "diagnosable": diagnosable, "alertsAvailable": g.alertsAvailable()})
}

func (g *gateway) changeAccount(w http.ResponseWriter, r *http.Request) {
	actor := current(r)
	if !actor.ManageUsers {
		http.Error(w, "需要人员管理权限", 403)
		return
	}
	var in struct {
		Username      string           `json:"username"`
		Email         *string          `json:"email"`
		Key           string           `json:"key"`
		Revision      int64            `json:"revision"`
		Access        *Access          `json:"access"`
		RoleRevisions map[string]int64 `json:"roleRevisions"`
	}
	if contracts.DecodeRequestJSON(http.MaxBytesReader(w, r.Body, tenantRequestLimit), &in) != nil || in.Access == nil {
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
	if (create && in.Email == nil) || (in.Email != nil && strings.TrimSpace(*in.Email) == "") {
		http.Error(w, "请填写邮箱", 400)
		return
	}
	var email string
	if in.Email != nil {
		email = normalizeEmail(*in.Email)
		if email == "" {
			http.Error(w, "邮箱格式无效", 400)
			return
		}
	}
	if actor.name == name {
		http.Error(w, "请由其他管理员变更本账号", 403)
		return
	}
	if !in.Access.Disabled && !in.Access.hasGrant() {
		http.Error(w, "启用的账号至少需要一个租户或一项平台权限", 400)
		return
	}
	in.Access.ensureTenants()
	ctx := r.Context()
	tx, err := g.db.BeginTx(ctx, nil)
	if err != nil {
		http.Error(w, "人员服务暂不可用", 503)
		return
	}
	defer tx.Rollback()
	if !lockAdministrator(w, r, tx) {
		return
	}
	var old json.RawMessage
	var rev int64
	var oidcOnly bool
	var oldEmail string
	err = tx.QueryRowContext(ctx, "SELECT revision,access,key_hash='',email FROM console_accounts WHERE username=$1 FOR UPDATE", name).Scan(&rev, &old, &oidcOnly, &oldEmail)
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
	if in.Email == nil {
		email = oldEmail
	}
	if oidcOnly && email != oldEmail {
		http.Error(w, "统一登录账号不能更换邮箱", 400)
		return
	}
	// Revoking access must not require a working tenant or Agent credential.
	// Only omit unchanged grants from validation on disable. Newly assigned
	// permissions and every reactivation always go through normal validation.
	toValidate := in.Access.Tenants
	var previous Access
	if !create && in.Access.Disabled {
		if err := json.Unmarshal(old, &previous); err != nil {
			http.Error(w, "读取人员失败", http.StatusServiceUnavailable)
			return
		}
		toValidate = map[string]Grant{}
		for tenant, grant := range in.Access.Tenants {
			prior, assigned := previous.Tenants[tenant]
			if _, configured := g.Tenants[tenant]; !configured && assigned {
				delete(in.Access.Tenants, tenant)
			} else if !assigned || !grant.Valid() || !sameGrant(grant, prior) {
				toValidate[tenant] = grant
			}
		}
	}
	if in.Access.PlatformAlerts && !previous.PlatformAlerts && !g.alertsAvailable() {
		http.Error(w, "平台运维尚未配置", 400)
		return
	}
	if len(toValidate) > 0 && !g.validateGrants(w, r, tx, toValidate, in.RoleRevisions) {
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
		_, err = tx.ExecContext(ctx, "INSERT INTO console_accounts(username,email,key_hash,access) VALUES($1,$2,$3,$4)", name, email, keyHash, next)
		code = http.StatusCreated
	} else {
		_, err = tx.ExecContext(ctx, `UPDATE console_accounts SET key_hash=COALESCE(NULLIF($2,''),key_hash),access=$3,revision=revision+1,
 display_name=CASE WHEN email=$4 THEN display_name ELSE '' END,
 last_oidc_login_at=CASE WHEN email=$4 THEN last_oidc_login_at END, email=$4 WHERE username=$1`, name, keyHash, next, email)
	}
	if err != nil {
		var pgErr *pgconn.PgError
		if errors.As(err, &pgErr) && pgErr.Code == "23505" && pgErr.ConstraintName == "console_accounts_email_key" {
			http.Error(w, "邮箱已被其他账号使用", http.StatusConflict)
			return
		}
		http.Error(w, "保存人员失败", 503)
		return
	}
	changes, _ := json.Marshal(map[string]any{"before": old, "after": in.Access, "keyChanged": in.Key != "", "emailChanged": email != oldEmail})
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
