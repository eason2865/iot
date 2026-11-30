package opsagent

import (
	"encoding/json"
	"net/http"
	"net/url"
	"strconv"
	"time"
)

// Return only aggregate target counts for the four application services.
// Instance addresses and Prometheus labels never leave the agent.
func (s *Server) monitoring(w http.ResponseWriter, r *http.Request) {
	at := time.Now().UTC()
	q := url.Values{"query": {`count_values by (job) ("up_value", up{job=~"management-api|iot-core|telemetry-ingestor|device-worker"})`}, "time": {at.Format(time.RFC3339Nano)}}
	var resp struct {
		Status string
		Data   struct {
			ResultType string
			Result     []struct {
				Metric struct {
					Job string
					Up  string `json:"up_value"`
				}
				Value []json.RawMessage
			}
		}
	}
	_, err := s.fetch(r.Context(), http.MethodGet, s.prometheus, "/api/v1/query?"+q.Encode(), "", nil, &resp, 4*time.Second)
	if err != nil || resp.Status != "success" || resp.Data.ResultType != "vector" {
		http.Error(w, "无法读取 Prometheus 抓取状态", 503)
		return
	}
	type service struct {
		Name  string `json:"name"`
		Up    int    `json:"up"`
		Total int    `json:"total"`
	}
	services := []service{{Name: "management-api"}, {Name: "iot-core"}, {Name: "telemetry-ingestor"}, {Name: "device-worker"}}
	for _, v := range resp.Data.Result {
		var raw string
		if len(v.Value) != 2 || json.Unmarshal(v.Value[1], &raw) != nil {
			http.Error(w, "无效的监控样本", 502)
			return
		}
		n, err := strconv.Atoi(raw)
		if err != nil || n < 0 || (v.Metric.Up != "1" && v.Metric.Up != "0") {
			http.Error(w, "无效的监控样本", 502)
			return
		}
		for i := range services {
			if services[i].Name == v.Metric.Job {
				services[i].Total += n
				if v.Metric.Up == "1" {
					services[i].Up += n
				}
				break
			}
		}
	}
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]any{"at": at, "services": services})
}
