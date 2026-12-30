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
	"strings"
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

const (
	auditStartTimeout  = 5 * time.Second
	auditFinishTimeout = 3 * time.Second
)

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

// A route declares the audit target and, when it comes from JSON, the
// decoder's body budget. Never persist the body itself or infer a limit
// from the action name. Account and role writes finalize inside their TX.
type auditRule struct {
	action        string
	path          string
	field         string
	classify      func([]byte) (action, target string)
	limit         int64
	transactional bool
}

func (rule auditRule) intent(w http.ResponseWriter, r *http.Request) (action, target string, ok bool) {
	if rule.field == "" && rule.classify == nil {
		return rule.action, r.PathValue(rule.path), true
	}
	// Read only enough for the audit intent. Replay the exact bytes, including
	// excess input, so the endpoint always owns size checks and HTTP errors.
	raw, err := io.ReadAll(io.LimitReader(r.Body, rule.limit+1))
	if err != nil {
		http.Error(w, "请求正文过大或不完整", http.StatusBadRequest)
		return "", "", false
	}
	r.Body = struct {
		io.Reader
		io.Closer
	}{io.MultiReader(bytes.NewReader(raw), r.Body), r.Body}
	if int64(len(raw)) > rule.limit {
		return rule.action, "", true
	}
	if rule.classify != nil {
		action, target = rule.classify(raw)
		return action, target, true
	}
	var fields map[string]json.RawMessage
	if json.Unmarshal(raw, &fields) == nil {
		for key, field := range fields {
			if strings.EqualFold(key, rule.field) {
				if json.Unmarshal(field, &target) == nil {
					return rule.action, target, true
				}
			}
		}
	}
	// A malformed request still reaches its decoder and is audited as failed.
	return rule.action, "", true
}

func (g *gateway) audited(rule auditRule, next http.HandlerFunc) http.HandlerFunc {
	if g.db == nil || rule.action == "" {
		return next
	}
	return func(w http.ResponseWriter, r *http.Request) {
		action, target, ok := rule.intent(w, r)
		if !ok {
			return
		}
		command := r.PathValue("command")
		if !validName(target) {
			target = ""
		}
		if !contracts.IsValidTopicPart(command) {
			command = ""
		}
		var id int64
		start, cancel := context.WithTimeout(r.Context(), auditStartTimeout)
		err := g.db.QueryRowContext(start, `INSERT INTO console_audit(actor,action,tenant,target,command_id) VALUES($1,$2,$3,$4,$5) RETURNING id`, current(r).name, action, r.PathValue("tenant"), target, command).Scan(&id)
		cancel()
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
		if !rule.transactional || result.code >= 300 {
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
