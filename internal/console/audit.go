package console

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"io"
	"log"
	"net/http"
	"strconv"
	"time"

	"iot/internal/contracts"
)

// auditResponse forwards writes to the original connection. The audit needs
// only the final HTTP status, never a second copy of a sensitive response.
type auditResponse struct {
	http.ResponseWriter
	code int
}

func (w *auditResponse) Unwrap() http.ResponseWriter { return w.ResponseWriter }

func (w *auditResponse) WriteHeader(code int) {
	if w.code == 0 && code >= 200 {
		w.code = code
	}
	w.ResponseWriter.WriteHeader(code)
}

func (w *auditResponse) Write(p []byte) (int, error) {
	if w.code == 0 {
		w.code = http.StatusOK
	}
	return w.ResponseWriter.Write(p)
}

const auditFinishTimeout = 3 * time.Second

type auditKey struct{}
type auditScope struct {
	id      int64
	command string
}
type auditEvent struct {
	ID      int64           `json:"id,string"`
	At      time.Time       `json:"at"`
	Actor   string          `json:"actor"`
	Action  string          `json:"action"`
	Tenant  string          `json:"tenant"`
	Target  string          `json:"target"`
	Command string          `json:"command"`
	Status  *int            `json:"status"`
	Changes json.RawMessage `json:"changes,omitempty"`
}

func (g *gateway) audited(action string, next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		target := r.PathValue("device")
		command := r.PathValue("command")
		if action == "alert.question" {
			target = r.PathValue("id")
		}
		if action == "fleet.alarm.confirm" || action == "fleet.alarm.analysis" {
			target = r.PathValue("alarm")
		}
		if action == "fleet.webhook.retry" {
			target = r.PathValue("delivery")
		}
		if action == "ota.rollout.control" {
			target = r.PathValue("job")
		}
		if action == "role.update" || action == "role.delete" {
			target = r.PathValue("role")
		}
		if action == "account.update" {
			target = r.PathValue("user")
		}
		if action == "device.register" || action == "role.create" || action == "account.create" || action == "fleet.model.publish" || action == "ota.rollout.create" || action == "ota.firmware.publish" || action == "ota.firmware.upload" {
			limit := int64(1 << 20)
			if action != "device.register" {
				limit = 64 << 10
			}
			raw, err := io.ReadAll(http.MaxBytesReader(w, r.Body, limit))
			if err != nil {
				http.Error(w, "请求正文过大或不完整", 400)
				return
			}
			r.Body = io.NopCloser(bytes.NewReader(raw))
			var ids struct {
				DeviceID  string `json:"deviceId"`
				ProductID string `json:"id"`
				Username  string `json:"username"`
				Role      string `json:"name"`
				Product   string `json:"product"`
			}
			if json.Unmarshal(raw, &ids) == nil {
				switch action {
				case "device.register":
					target = ids.DeviceID
				case "ota.firmware.publish", "ota.firmware.upload":
					target = ids.Product
				case "fleet.model.publish", "ota.rollout.create":
					target = ids.ProductID
				case "role.create":
					target = ids.Role
				case "account.create":
					target = ids.Username
				}
			}
		}
		if !validName(target) {
			target = ""
		}
		if !contracts.IsValidTopicPart(command) {
			command = ""
		}
		var id int64
		err := g.db.QueryRowContext(r.Context(), `INSERT INTO console_audit(actor,action,tenant,target,command_id) VALUES($1,$2,$3,$4,$5) RETURNING id`, current(r).name, action, r.PathValue("tenant"), target, command).Scan(&id)
		if err != nil {
			http.Error(w, "无法记录操作，未执行请求", 503)
			return
		}
		result := &auditResponse{ResponseWriter: w}
		scope := &auditScope{id: id, command: command}
		next(result, r.WithContext(context.WithValue(r.Context(), auditKey{}, scope)))
		if result.code == 0 {
			result.code = http.StatusOK
		}
		// An interrupted cross-service write retains the intent as unconfirmed.
		// Finalize even if the browser disconnected after the upstream committed.
		if !(action == "account.create" || action == "account.update" || action == "role.create" || action == "role.update" || action == "role.delete") || result.code >= 300 {
			ctx, cancel := context.WithTimeout(context.WithoutCancel(r.Context()), auditFinishTimeout)
			_, err = g.db.ExecContext(ctx, "UPDATE console_audit SET http_status=$2,finished_at=clock_timestamp(),command_id=$3 WHERE id=$1 AND finished_at IS NULL", id, result.code, scope.command)
			cancel()
			if err != nil {
				log.Printf("console audit result unconfirmed: event=%d", id)
			}
		}
	}
}

func (g *gateway) listAudit(w http.ResponseWriter, r *http.Request) {
	if !current(r).Audit {
		http.Error(w, "需要审计查看权限", 403)
		return
	}
	q := r.URL.Query()
	var cursor int64
	if raw := q.Get("cursor"); raw != "" {
		n, err := strconv.ParseInt(raw, 10, 64)
		if err != nil || n <= 0 {
			http.Error(w, "分页游标无效", 400)
			return
		}
		cursor = n
	}
	state := q.Get("outcome")
	switch state {
	case "", "success", "failed", "unknown":
	default:
		http.Error(w, "结果筛选无效", 400)
		return
	}
	rows, err := g.db.QueryContext(r.Context(), `SELECT id,started_at,actor,action,tenant,target,command_id,http_status,changes FROM console_audit
 WHERE ($1::bigint=0 OR id<$1) AND ($2='' OR tenant=$2 OR jsonb_exists(changes->'before'->'tenants',$2) OR jsonb_exists(changes->'after'->'tenants',$2)) AND ($3='' OR actor=$3) AND ($4='' OR action=$4)
 AND ($5='' OR target=$5 OR command_id=$5)
 AND ($6='' OR ($6='unknown' AND http_status IS NULL) OR ($6='success' AND http_status BETWEEN 200 AND 299) OR ($6='failed' AND http_status>=300))
 ORDER BY id DESC LIMIT 51`, cursor, q.Get("tenant"), q.Get("actor"), q.Get("action"), q.Get("target"), state)
	if err != nil {
		http.Error(w, "审计记录暂不可用", 503)
		return
	}
	defer rows.Close()
	items := []auditEvent{}
	more := ""
	for rows.Next() {
		if len(items) == 50 {
			more = strconv.FormatInt(items[49].ID, 10)
			break
		}
		var e auditEvent
		var status sql.NullInt32
		var data []byte
		if rows.Scan(&e.ID, &e.At, &e.Actor, &e.Action, &e.Tenant, &e.Target, &e.Command, &status, &data) != nil {
			http.Error(w, "读取审计失败", 503)
			return
		}
		if status.Valid {
			v := int(status.Int32)
			e.Status = &v
		}
		e.Changes = data
		items = append(items, e)
	}
	if rows.Err() != nil {
		http.Error(w, "读取审计失败", 503)
		return
	}
	reply(w, map[string]any{"items": items, "nextCursor": more})
}
