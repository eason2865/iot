package console

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"sort"
	"strings"
	"time"

	"iot/internal/contracts"
)

type alertScope struct {
	english bool
	Rule    string    `json:"rule"`
	Service string    `json:"service"`
	Stage   string    `json:"stage"`
	At      time.Time `json:"at"`
}

func (s alertScope) text(zh, en string) string {
	if s.english {
		return en
	}
	return zh
}

func (s alertScope) start() time.Time { return s.At.Add(-5 * time.Minute) }
func (s alertScope) services() []string {
	return contracts.DiagnosticServices(s.Rule, s.Service)
}

func (g *gateway) loadAlert(w http.ResponseWriter, r *http.Request) (alertScope, bool) {
	var s alertScope
	id := r.PathValue("id")
	if _, err := hex.DecodeString(id); err != nil || len(id) != 64 {
		invalidTenantRequest(w)
		return s, false
	}
	req, err := http.NewRequestWithContext(r.Context(), "GET", g.agent+"/api/v1/alerts/"+id+"/scope", nil)
	if err != nil {
		http.Error(w, "告警服务不可用", 503)
		return s, false
	}
	req.Header.Set("Authorization", "Bearer "+g.AlertToken)
	resp, err := g.client.Do(req)
	if err != nil {
		http.Error(w, "告警服务不可用", 503)
		return s, false
	}
	defer resp.Body.Close()
	if resp.StatusCode == 404 {
		http.NotFound(w, r)
		return s, false
	}
	if resp.StatusCode != 200 || json.NewDecoder(io.LimitReader(resp.Body, 4096)).Decode(&s) != nil || len(s.services()) == 0 || s.At.IsZero() {
		http.Error(w, "告警窗口不可用", 502)
		return s, false
	}
	s.english = consoleLanguage(r) == "en"
	return s, true
}
func (g *gateway) inspectAlert(w http.ResponseWriter, r *http.Request, tool string) {
	if !extendAgentDeadline(w) {
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 10*time.Second)
	defer cancel()
	r = r.WithContext(ctx)
	scope, ok := g.loadAlert(w, r)
	if !ok {
		return
	}
	if tool == contracts.ReadAlertLogs {
		if g.logs == nil {
			http.Error(w, "未启用 Kubernetes 告警日志读取", 503)
			return
		}
		logs, err := g.logs.read(ctx, scope)
		if err != nil {
			http.Error(w, "无法读取告警服务日志，请核对 Pod 及日志读取授权", 503)
			return
		}
		reply(w, map[string]any{"answer": logs, "observed": true})
		return
	}
	if g.letters == nil {
		http.Error(w, "未配置 Kafka 死信查询", 503)
		return
	}
	records, partial, err := g.letters.list(ctx, scope, r.PathValue("tenant"))
	if err != nil {
		http.Error(w, "死信队列读取失败", 503)
		return
	}
	answer := scope.text("在已检查的记录中，没有可展示的死信。", "No visible dead letters in the inspected records.")
	if len(records) > 0 {
		counts := map[string]int{}
		for i := range records {
			counts[records[i].Stage]++
			if records[i].Replayable && (g.db == nil || !current(r).Tenants[r.PathValue("tenant")].Can("dlq:replay")) {
				records[i].Replayable = false
				records[i].Impact += scope.text(" 重放需要持久化控制台存储和当前租户的重放死信权限。", " Replay requires persistent console storage and permission to replay dead letters in this tenant.")
			}
		}
		var summary []string
		for k, n := range counts {
			summary = append(summary, fmt.Sprintf(scope.text("%s %d 条", "%s: %d"), k, n))
		}
		sort.Strings(summary)
		answer = scope.text("已检查的窗口记录：", "Records in the window: ") + strings.Join(summary, scope.text("，", ", ")) + scope.text("。", ".")
	}
	if partial {
		answer += scope.text(" 已达到读取上限，仅显示部分结果。", " Read limit reached. Results are partial.")
	}
	reply(w, map[string]any{"answer": answer, "observed": true, "records": records})
}
