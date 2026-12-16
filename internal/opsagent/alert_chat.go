package opsagent

import (
	"context"
	"crypto/subtle"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"net/http"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/jackc/pgx/v5/pgtype"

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
	Report   json.RawMessage `json:"report"`
	Delivery string          `json:"delivery"`
	Pending  []string        `json:"pendingChannels"`
}

func (s *Server) listAlerts(w http.ResponseWriter, r *http.Request) {
	rows, err := s.alerts.db.QueryContext(r.Context(), `SELECT event_id,event,COALESCE(report,'null'::jsonb),pending_channels,
        CASE WHEN delivery_unknown THEN 'unknown' WHEN channel_count=0 THEN 'console'
             WHEN cardinality(pending_channels)=0 THEN 'delivered'
             WHEN finished_at IS NOT NULL THEN 'exhausted'
             ELSE 'pending' END
        FROM ops_alert_jobs ORDER BY (event->>'at')::timestamptz DESC,event_id DESC LIMIT 50`)
	if err != nil {
		http.Error(w, "告警队列暂不可用", 503)
		return
	}
	defer rows.Close()
	items := []consoleAlert{}
	for rows.Next() {
		var item consoleAlert
		var data []byte
		if rows.Scan(&item.ID, &data, &item.Report, pgtype.NewMap().SQLScanner(&item.Pending), &item.Delivery) != nil || json.Unmarshal(data, &item.alertEvent) != nil {
			http.Error(w, "告警记录读取失败", 500)
			return
		}
		en := english(r.Context())
		item.Title = alertTitle(item.Rule, en)
		if en && string(item.Report) != "null" {
			var report alertAnalysis
			if json.Unmarshal(item.Report, &report) != nil {
				http.Error(w, "Invalid alert report", 500)
				return
			}
			report.Evidence = report.Evidence.localized(item.Rule, true)
			item.Report, _ = json.Marshal(report)
		}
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

var errToolModelUnavailable = errors.New("会话工具选择暂不可用，请核对模型的 JSON 输出支持后重试")

// Classify only the current request. Reports and prior tool results are not inputs
// to tool selection; they are available separately for explanatory answers.
func (s *Server) selectAlertTool(ctx context.Context, question string) (contracts.AlertTool, error) {
	messages := []chatTurn{
		{"system", "Interpret only the LAST USER REQUEST. For operations return a single JSON object, exactly as in these examples. For other questions or missing parameters return {\"name\":\"answer\"}. Never claim an action has run. Never guess a missing identifier. Device and command IDs are case sensitive."},
		{"user", "查询命令 C-91 的执行状态"}, {"assistant", `{"name":"read_command_status","target":"C-91"}`},
		{"user", "请查设备 sensor-9 的周期"}, {"assistant", `{"name":"read_device_shadow","target":"sensor-9"}`},
		{"user", "将设备 pump-2 采样周期改为 15 秒"}, {"assistant", `{"name":"propose_report_interval","target":"pump-2","seconds":15}`},
		{"user", "查询这条告警时间窗的指标和错误链路"}, {"assistant", `{"name":"read_alert_evidence"}`},
		{"user", "查看这条告警的相关日志"}, {"assistant", `{"name":"read_alert_logs"}`},
		{"user", "检查这条告警的死信记录"}, {"assistant", `{"name":"read_dead_letters"}`},
		{"user", "设备 meter-07 支持哪些指令？"}, {"assistant", `{"name":"read_device_commands","target":"meter-07"}`},
		{"user", "给设备 meter-07 下发 capture 指令，参数 samples 为 4"}, {"assistant", `{"name":"propose_device_command","target":"meter-07","command":"capture","parameters":{"samples":4}}`},
		{"user", question},
	}
	ctx, cancel := context.WithTimeout(ctx, 13*time.Second)
	defer cancel()
	status, answer := s.complete(ctx, messages, true)
	if status == "unsupported_format" {
		return contracts.AlertTool{}, nil
	}
	if status != "ok" {
		return contracts.AlertTool{}, errToolModelUnavailable
	}
	var tool contracts.AlertTool
	if err := contracts.DecodeRequestJSON(strings.NewReader(answer), &tool); err == nil {
		if tool.Name == "answer" && tool.Target == "" && tool.Seconds == 0 {
			return contracts.AlertTool{}, nil
		}
		if tool.Valid() && (tool.Target == "" || strings.Contains(question, tool.Target)) && strings.Contains(question, tool.Command) {
			return tool, nil
		}
	}
	return contracts.AlertTool{}, errors.New("助手未能确定操作，请明确设备或命令 ID 及所需参数")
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
	var report []byte
	var rawEvent []byte
	err := s.alerts.db.QueryRowContext(r.Context(), "SELECT report,event FROM ops_alert_jobs WHERE event_id=$1", id).Scan(&report, &rawEvent)
	if errors.Is(err, sql.ErrNoRows) {
		http.Error(w, "告警不存在或已过期", 404)
		return
	}
	if err != nil {
		http.Error(w, "告警队列暂不可用", 503)
		return
	}
	if len(report) == 0 {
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
	var analysis alertAnalysis
	var event alertEvent
	if json.Unmarshal(report, &analysis) != nil || json.Unmarshal(rawEvent, &event) != nil {
		http.Error(w, "告警记录读取失败", 500)
		return
	}
	tool, err := s.selectAlertTool(r.Context(), in.Messages[len(in.Messages)-1].Content)
	if err != nil {
		if errors.Is(err, errToolModelUnavailable) {
			http.Error(w, err.Error(), 503)
		} else {
			http.Error(w, err.Error(), 422)
		}
		return
	}
	w.Header().Set("Content-Type", "application/json")
	if tool.Name != "" {
		if tool.Name != contracts.ReadAlertEvidence {
			json.NewEncoder(w).Encode(map[string]any{"tool": tool})
			return
		}
		answer := event.Service + " · " + s.collectAlertEvidence(r.Context(), event).localized(event.Rule, english(r.Context())).format(english(r.Context()))
		json.NewEncoder(w).Encode(map[string]any{"answer": answer, "observed": true})
		return
	}
	status, answer := s.modelSummary(r.Context(), "根据所给告警证据回答最后一个问题，区分事实和假设。本次未调用操作工具，不得声称已执行。用户想操作但缺少参数时，请索取完整设备或命令 ID 和目标值。", map[string]any{"alert": event, "evidence": analysis.Evidence, "messages": in.Messages})
	if status != "ok" {
		http.Error(w, "模型暂不可用，请查看告警取证报告", 503)
		return
	}
	json.NewEncoder(w).Encode(map[string]string{"answer": answer})
}

func (s *Server) alertScope(w http.ResponseWriter, r *http.Request) {
	var raw []byte
	err := s.alerts.db.QueryRowContext(r.Context(), "SELECT event FROM ops_alert_jobs WHERE event_id=$1", r.PathValue("id")).Scan(&raw)
	if errors.Is(err, sql.ErrNoRows) {
		http.NotFound(w, r)
		return
	}
	var event alertEvent
	if err != nil || json.Unmarshal(raw, &event) != nil {
		http.Error(w, "告警窗口暂不可用", 503)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]any{"rule": event.Rule, "service": event.Service, "stage": event.Stage, "at": event.At})
}
