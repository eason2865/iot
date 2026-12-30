package console

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"net/http"
	"slices"

	"iot/internal/iam"
)

type tenantRole struct {
	Name        string   `json:"name"`
	Revision    int64    `json:"revision"`
	Permissions []string `json:"permissions"`
}

// An account revision and its role definitions must come from the same
// authorization state, even when another gateway just edited the role.
func (g *gateway) resolveRoles(ctx context.Context, name string, a *account) error {
	var names []string
	for _, grant := range a.Tenants {
		if !grant.Valid() {
			return errors.New("invalid tenant grant")
		}
		names = append(names, grant.Roles...)
	}
	if len(names) == 0 {
		return nil
	}
	var raw []byte
	err := g.db.QueryRowContext(ctx, `SELECT (SELECT jsonb_object_agg(name,permissions) FROM console_roles WHERE name=ANY($3))
 FROM console_accounts WHERE username=$1 AND revision=$2`, name, a.Revision, names).Scan(&raw)
	if errors.Is(err, sql.ErrNoRows) {
		*a = account{}
		return nil
	}
	if err != nil {
		return err
	}
	var roles map[string][]string
	if err = json.Unmarshal(raw, &roles); err != nil {
		return err
	}
	for tenant, grant := range a.Tenants {
		resolved, ok := grant.Resolve(roles)
		if !ok {
			return errors.New("unresolved tenant role")
		}
		a.Tenants[tenant] = resolved
	}
	return nil
}

type roleQuery interface {
	QueryContext(context.Context, string, ...any) (*sql.Rows, error)
}

func readRoles(ctx context.Context, q roleQuery) ([]tenantRole, error) {
	rows, err := q.QueryContext(ctx, "SELECT name,revision,permissions FROM console_roles ORDER BY name")
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	roles := []tenantRole{}
	for rows.Next() {
		var role tenantRole
		var raw []byte
		if err = rows.Scan(&role.Name, &role.Revision, &raw); err != nil {
			return nil, err
		}
		if err = json.Unmarshal(raw, &role.Permissions); err != nil {
			return nil, err
		}
		roles = append(roles, role)
	}
	return roles, rows.Err()
}

func sameGrant(a, b Grant) bool {
	return a.RegisterDevices == b.RegisterDevices && a.Write == b.Write && a.Diagnose == b.Diagnose &&
		slices.Equal(a.Permissions, b.Permissions) && slices.Equal(a.Roles, b.Roles)
}

func samePermissions(a, b []string) bool {
	return slices.Equal(slices.Sorted(slices.Values(a)), slices.Sorted(slices.Values(b)))
}

func (g *gateway) validateGrants(w http.ResponseWriter, r *http.Request, tx *sql.Tx, grants map[string]Grant, revisions map[string]int64) bool {
	roles, err := readRoles(r.Context(), tx)
	if err != nil {
		http.Error(w, "人员服务暂不可用", 503)
		return false
	}
	selected := map[string][]string{}
	for _, role := range roles {
		if revisions[role.Name] == role.Revision {
			selected[role.Name] = role.Permissions
		}
	}
	for t, grant := range grants {
		c, ok := g.Tenants[t]
		if !ok || !grant.Valid() {
			http.Error(w, "人员配置无效", 400)
			return false
		}
		effective, ok := grant.Resolve(selected)
		if !ok {
			http.Error(w, "角色已变更，请刷新后重试", 409)
			return false
		}
		if !g.supportsGrant(c, effective) {
			http.Error(w, "租户或诊断权限无效", 400)
			return false
		}
	}
	return true
}

const assignedRole = `EXISTS (SELECT 1 FROM jsonb_each(NULLIF(access->'tenants','null'::jsonb)) AS t WHERE t.value->'roles' ? $1)`

func (g *gateway) changeRole(w http.ResponseWriter, r *http.Request) {
	actor := current(r)
	if !actor.ManageUsers {
		http.Error(w, "需要人员管理权限", 403)
		return
	}
	var in tenantRole
	if !decodeTenantRequest(w, r, &in) {
		return
	}
	create, remove := r.Method == http.MethodPost, r.Method == http.MethodDelete
	if !validName(in.Name) || len(in.Name) > 64 || (!create && r.PathValue("role") != in.Name) ||
		(!remove && !iam.ValidPermissions(in.Permissions)) || (remove && len(in.Permissions) > 0) {
		http.Error(w, "角色配置无效", 400)
		return
	}
	ctx := r.Context()
	failed := func() { http.Error(w, "保存角色失败", 503) }
	tx, err := g.db.BeginTx(ctx, nil)
	if err != nil {
		failed()
		return
	}
	defer tx.Rollback()
	if !lockAdministrator(w, r, tx) {
		return
	}
	roles, err := readRoles(ctx, tx)
	if err != nil {
		failed()
		return
	}
	var old tenantRole
	for _, role := range roles {
		if role.Name == in.Name {
			old = role
			break
		}
	}
	if create != (old.Revision == 0) || old.Revision != in.Revision {
		http.Error(w, "角色已变更，请刷新后重试", 409)
		return
	}
	if create && len(roles) >= 128 {
		http.Error(w, "自定义角色最多 128 个", 400)
		return
	}
	for _, grant := range actor.Tenants {
		if slices.Contains(grant.Roles, in.Name) {
			http.Error(w, "请由其他管理员变更本账号", 403)
			return
		}
	}
	raw, _ := json.Marshal(in.Permissions)
	code := http.StatusOK
	switch {
	case create:
		code = http.StatusCreated
		_, err = tx.ExecContext(ctx, "INSERT INTO console_roles(name,permissions) VALUES($1,$2)", in.Name, raw)
	case remove:
		var assigned bool
		if err = tx.QueryRowContext(ctx, "SELECT EXISTS(SELECT 1 FROM console_accounts WHERE "+assignedRole+")", in.Name).Scan(&assigned); err != nil {
			failed()
			return
		}
		if assigned {
			http.Error(w, "角色仍在使用，请先解除分配", 409)
			return
		}
		_, err = tx.ExecContext(ctx, "DELETE FROM console_roles WHERE name=$1", in.Name)
	case samePermissions(old.Permissions, in.Permissions):
		// Audit the successful request without changing the role or invalidating sessions.
		in.Permissions = old.Permissions
	default:
		grant := Grant{Permissions: in.Permissions}
		if grant.Can("command:diagnose") || grant.Can("alarm:analyze") {
			var available []string
			for tenant, c := range g.Tenants {
				if g.supportsGrant(c, grant) {
					available = append(available, tenant)
				}
			}
			var unsupported bool
			if err = tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM console_accounts,jsonb_each(NULLIF(access->'tenants','null'::jsonb)) t
 WHERE t.value->'roles' ? $1 AND NOT(t.key=ANY(COALESCE($2::text[],'{}'))))`, in.Name, available).Scan(&unsupported); err != nil {
				failed()
				return
			}
			if unsupported {
				http.Error(w, "租户或诊断权限无效", 400)
				return
			}
		}
		_, err = tx.ExecContext(ctx, "UPDATE console_roles SET permissions=$2,revision=nextval('console_role_revision_seq') WHERE name=$1", in.Name, raw)
		if err == nil {
			_, err = tx.ExecContext(ctx, "UPDATE console_accounts SET revision=revision+1 WHERE "+assignedRole, in.Name)
		}
	}
	if err != nil {
		failed()
		return
	}
	changes, _ := json.Marshal(map[string]any{"roleBefore": old.Permissions, "roleAfter": in.Permissions})
	id := ctx.Value(auditKey{}).(*auditScope).id
	if _, err = tx.ExecContext(ctx, `UPDATE console_audit SET finished_at=clock_timestamp(),http_status=$2,changes=$3,target=$4 WHERE id=$1`, id, code, changes, in.Name); err != nil || tx.Commit() != nil {
		failed()
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	json.NewEncoder(w).Encode(map[string]string{"name": in.Name})
}
