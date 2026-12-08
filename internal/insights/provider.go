package insights

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"strings"
	"time"

	"iot/internal/contracts"
	pb "iot/proto/core/v1"
)

type endpoint struct{ url, model, key string }
type Providers struct {
	forecast, chat endpoint
	client         *http.Client
}

func LoadProviders() (Providers, error) {
	p := Providers{client: &http.Client{Timeout: 35 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}}
	for prefix, e := range map[string]*endpoint{"INSIGHT_FORECAST": &p.forecast, "INSIGHT_CHAT": &p.chat} {
		e.url = strings.TrimRight(os.Getenv(prefix+"_URL"), "/")
		e.model = os.Getenv(prefix + "_MODEL")
		e.key = os.Getenv(prefix + "_KEY")
		if e.url == "" && e.model == "" {
			continue
		}
		u, err := url.Parse(e.url)
		if err != nil || u.Host == "" || u.User != nil || u.RawQuery != "" || u.Fragment != "" || (u.Scheme != "http" && u.Scheme != "https") || e.model == "" {
			return Providers{}, fmt.Errorf("invalid %s endpoint configuration", prefix)
		}
	}
	return p, nil
}
func (p Providers) post(ctx context.Context, e endpoint, path string, input, output any) error {
	b, err := json.Marshal(input)
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, e.url+path, bytes.NewReader(b))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	if e.key != "" {
		req.Header.Set("Authorization", "Bearer "+e.key)
	}
	res, err := p.client.Do(req)
	if err != nil {
		return errors.New("model request failed")
	}
	defer res.Body.Close()
	if res.StatusCode < 200 || res.StatusCode >= 300 {
		return fmt.Errorf("model HTTP %d", res.StatusCode)
	}
	const limit = 1 << 20
	b, err = io.ReadAll(io.LimitReader(res.Body, limit+1))
	if err != nil || len(b) > limit {
		return errors.New("invalid model response size")
	}
	return json.Unmarshal(b, output)
}
func (p Providers) predict(ctx context.Context, history []*float64, start time.Time, step int32, unit string, n int) ([]float64, error) {
	in := map[string]any{"model": p.forecast.model, "historyStart": start.AddDate(0, 0, -historyDays).Format(time.RFC3339), "history": history, "start": start.Format(time.RFC3339), "intervalMinutes": step, "horizon": n, "unit": unit}
	var out struct {
		Values []*float64 `json:"values"`
	}
	if err := p.post(ctx, p.forecast, "", in, &out); err != nil {
		return nil, err
	}
	if len(out.Values) != n {
		return nil, errors.New("wrong forecast length")
	}
	values := make([]float64, n)
	for i, v := range out.Values {
		if v == nil {
			return nil, errors.New("missing forecast slot")
		}
		values[i] = *v
	}
	return values, nil
}
func (p Providers) suggest(ctx context.Context, run *pb.InsightRun, question string) (*pb.ScenarioSuggestion, error) {
	input := map[string]any{"question": question, "date": run.Summary.Date, "settings": run.Profile.Storage, "currentScenario": run.Scenario, "unit": run.Unit, "forecast": run.Forecast, "scheduledPowerKw": run.PowerKw, "estimatedGain": run.EstimatedGain}
	data, err := json.Marshal(input)
	if err != nil {
		return nil, err
	}
	body := map[string]any{"model": p.chat.model, "stream": false, "response_format": map[string]string{"type": "json_object"}, "messages": []map[string]string{
		{"role": "system", "content": "解释给定测点的预测。仅对有储能参数的计划，解释调度结果，或提出用户明确要求的调整。只输出 JSON 对象，explanation 为中文说明，可选 reservePct 为最低备用百分比，shutdownHour 为停产开始的当地整点(0到23)。只列出用户明确改变的字段，不能执行操作或编造调整后的收益。"},
		{"role": "user", "content": string(data)}}}
	var out struct {
		Choices []struct{ Message struct{ Content string } }
	}
	if err := p.post(ctx, p.chat, "/chat/completions", body, &out); err != nil {
		return nil, err
	}
	if len(out.Choices) == 0 {
		return nil, errors.New("empty chat response")
	}
	var parsed struct {
		Explanation string   `json:"explanation"`
		Reserve     *float64 `json:"reservePct"`
		Shutdown    *int32   `json:"shutdownHour"`
	}
	if err := contracts.DecodeRequestJSON(strings.NewReader(out.Choices[0].Message.Content), &parsed); err != nil || strings.TrimSpace(parsed.Explanation) == "" || len(parsed.Explanation) > 8192 {
		return nil, errors.New("invalid suggestion")
	}
	return &pb.ScenarioSuggestion{Explanation: parsed.Explanation, Scenario: &pb.Scenario{ReservePct: parsed.Reserve, ShutdownHour: parsed.Shutdown}}, nil
}
