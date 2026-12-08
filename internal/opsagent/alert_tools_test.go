package opsagent

import (
	"iot/internal/runtimeconfig"

	"encoding/json"
	"iot/internal/contracts"
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestAlertToolSelection(t *testing.T) {
	const question = "把 meter-07 采样周期改为 30 秒"
	for _, tc := range []struct {
		output, name string
		invalid      bool
	}{
		{`{"name":"propose_report_interval","target":"meter-07","seconds":30}`, contracts.ProposeInterval, false},
		{`{"name":"read_device_shadow","target":"other-device"}`, "", true},
		{`{"name":"propose_report_interval","target":"meter-07","seconds":3601}`, "", true},
		{`{"name":"read_alert_evidence","url":"https://example.com"}`, "", true},
		{`{"name":"run_shell","target":"meter-07"}`, "", true},
		{`{"name":"answer"}`, "", false}, {"NONE", "", true},
	} {
		t.Run(tc.output, func(t *testing.T) {
			upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				var req struct{ Messages []chatTurn }
				if err := json.NewDecoder(r.Body).Decode(&req); err != nil || req.Messages[len(req.Messages)-1] != (chatTurn{"user", question}) {
					t.Error("missing current question")
				}
				json.NewEncoder(w).Encode(map[string]any{"choices": []any{map[string]any{"message": chatTurn{"assistant", tc.output}}}})
			}))
			defer upstream.Close()
			s := Server{client: upstream.Client(), languageModel: runtimeconfig.ModelEndpoint{URL: upstream.URL, Name: "test"}}
			tool, err := s.selectAlertTool(t.Context(), question)
			if (err != nil) != tc.invalid || tool.Name != tc.name {
				t.Fatalf("tool=%v err=%v", tool, err)
			}
		})
	}
}
