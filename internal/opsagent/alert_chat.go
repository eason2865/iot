package opsagent

import (
	"crypto/subtle"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"net/http"
	"strings"
	"unicode/utf8"

	"iot/internal/contracts"
)

func (s *Server) authorizeAlerts(next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Cache-Control", "no-store")
		token, ok := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
		if !ok || len(r.Header.Values("Authorization")) != 1 || subtle.ConstantTimeCompare([]byte(token), []byte(s.alerts.consoleToken)) != 1 {
			http.Error(w, "invalid platform alert credential", 401)
			return
		}
		next(w, r)
	}
}

type consoleAlert struct {
	ID    string `json:"id"`
	Title string `json:"title"`
	alertEvent
	Report string `json:"report"`
}

func (s *Server) listAlerts(w http.ResponseWriter, r *http.Request) {
	rows, err := s.alerts.db.QueryContext(r.Context(), `SELECT event_id,event,message FROM ops_alert_jobs ORDER BY (event->>'at')::timestamptz DESC,event_id DESC LIMIT 50`)
	if err != nil {
		http.Error(w, "告警队列暂不可用", 503)
		return
	}
	defer rows.Close()
	items := []consoleAlert{}
	for rows.Next() {
		var item consoleAlert
		var data []byte
		if rows.Scan(&item.ID, &data, &item.Report) != nil || json.Unmarshal(data, &item.alertEvent) != nil {
			http.Error(w, "告警记录读取失败", 500)
			return
		}
		item.Title = alertRules[item.Rule].title
		items = append(items, item)
	}
	if rows.Err() != nil {
		http.Error(w, "告警记录读取失败", 503)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]any{"items": items})
}

type chatTurn struct {
	Role    string `json:"role"`
	Content string `json:"content"`
}

func (s *Server) answerAlert(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	var in struct {
		Messages []chatTurn `json:"messages"`
	}
	if _, err := hex.DecodeString(id); err != nil || len(id) != 64 || contracts.DecodeRequestJSON(http.MaxBytesReader(w, r.Body, 64<<10), &in) != nil || len(in.Messages) == 0 || len(in.Messages) > 9 || len(in.Messages)%2 != 1 {
		http.Error(w, "会话请求无效", 400)
		return
	}
	for i, m := range in.Messages {
		role := "user"
		limit := 600
		if i%2 == 1 {
			role = "assistant"
			limit = 4096
		}
		if m.Role != role || strings.TrimSpace(m.Content) == "" || utf8.RuneCountInString(m.Content) > limit {
			http.Error(w, "会话消息无效", 400)
			return
		}
	}
	var report string
	err := s.alerts.db.QueryRowContext(r.Context(), "SELECT message FROM ops_alert_jobs WHERE event_id=$1", id).Scan(&report)
	if errors.Is(err, sql.ErrNoRows) {
		http.Error(w, "告警不存在或已过期", 404)
		return
	}
	if err != nil {
		http.Error(w, "告警队列暂不可用", 503)
		return
	}
	if report == "" {
		http.Error(w, "告警仍在取证，请稍后刷新", 409)
		return
	}
	select {
	case s.slots <- struct{}{}:
		defer func() { <-s.slots }()
	default:
		http.Error(w, "运维 Agent 繁忙", 429)
		return
	}
	evidence, _, _ := strings.Cut(report, "\n模型建议（待核实）：")
	status, answer := s.modelSummary(r.Context(), "根据所给告警证据用中文回答最后一个用户问题，区分已证实事实和假设。对话记录仅用于理解问题；只给只读核查建议，不能宣称已经执行操作。", map[string]any{"evidence": evidence, "messages": in.Messages})
	if status != "ok" {
		http.Error(w, "模型暂不可用，请查看告警取证报告", 503)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]string{"answer": answer})
}
