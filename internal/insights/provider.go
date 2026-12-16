package insights

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"

	"iot/internal/contracts"
	"iot/internal/runtimeconfig"
	pb "iot/proto/core/v1"
)

type Providers struct {
	forecast, chat runtimeconfig.ModelEndpoint
	client         *http.Client
}

func LoadProviders() (Providers, error) {
	forecast, err := runtimeconfig.ForecastModel()
	if err != nil {
		return Providers{}, err
	}
	chat, err := runtimeconfig.LanguageModel()
	if err != nil {
		return Providers{}, err
	}
	return Providers{forecast: forecast, chat: chat, client: &http.Client{Timeout: 35 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}}, nil
}
func (p Providers) post(ctx context.Context, e runtimeconfig.ModelEndpoint, path string, input, output any) error {
	b, err := json.Marshal(input)
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, e.URL+path, bytes.NewReader(b))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	if e.Key != "" {
		req.Header.Set("Authorization", "Bearer "+e.Key)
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
	in := map[string]any{"model": p.forecast.Name, "timeZone": start.Location().String(), "historyStart": start.Add(-time.Duration(len(history)) * time.Duration(step) * time.Minute).Format(time.RFC3339), "history": history, "start": start.Format(time.RFC3339), "intervalMinutes": step, "horizon": n, "unit": unit}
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
func (p Providers) suggest(ctx context.Context, run *pb.InsightRun, question, language string) (*pb.ScenarioSuggestion, error) {
	input := map[string]any{"question": question, "timeZone": run.Profile.TimeZone, "start": run.Start, "intervalMinutes": run.Profile.IntervalMinutes, "date": run.Summary.Date, "settings": run.Profile.Storage, "currentScenario": run.Scenario, "unit": run.Unit, "forecast": run.Forecast, "scheduledPowerKw": run.PowerKw, "estimatedGain": run.EstimatedGain}
	data, err := json.Marshal(input)
	if err != nil {
		return nil, err
	}
	prompt := "解释给定测点的预测。仅对有储能参数的计划，解释调度结果，或提出用户明确要求的调整。只输出 JSON 对象，explanation 为中文说明，可选 reservePct 为最低备用百分比，shutdownHour 为停产开始的当地整点(0到23)。只列出用户明确改变的字段，不能执行操作或编造调整后的收益。"
	if language == "en" {
		prompt = `Explain the supplied forecast in English. Only for storage plans, explain the schedule or suggest adjustments explicitly requested. Return a JSON object with explanation and only requested changes reservePct (minimum percent) or shutdownHour (local hour 0 through 23). Never execute actions or invent savings.`
	}
	content, err := p.chatText(ctx, prompt, string(data), true)
	if err != nil {
		return nil, err
	}
	var parsed struct {
		Explanation string   `json:"explanation"`
		Reserve     *float64 `json:"reservePct"`
		Shutdown    *int32   `json:"shutdownHour"`
	}
	if err := contracts.DecodeRequestJSON(strings.NewReader(content), &parsed); err != nil || strings.TrimSpace(parsed.Explanation) == "" || len(parsed.Explanation) > 8192 {
		return nil, errors.New("invalid suggestion")
	}
	return &pb.ScenarioSuggestion{Explanation: parsed.Explanation, Scenario: &pb.Scenario{ReservePct: parsed.Reserve, ShutdownHour: parsed.Shutdown}}, nil
}

func (p Providers) chatText(ctx context.Context, system, user string, object bool) (string, error) {
	body := map[string]any{"model": p.chat.Name, "stream": false, "messages": []map[string]string{{"role": "system", "content": system}, {"role": "user", "content": user}}}
	if object {
		body["response_format"] = map[string]string{"type": "json_object"}
	}
	var out struct {
		Choices []struct{ Message struct{ Content string } }
	}
	if err := p.post(ctx, p.chat, "/chat/completions", body, &out); err != nil {
		return "", err
	}
	if len(out.Choices) == 0 || strings.TrimSpace(out.Choices[0].Message.Content) == "" || len(out.Choices[0].Message.Content) > 16384 {
		return "", errors.New("invalid chat response")
	}
	return out.Choices[0].Message.Content, nil
}
