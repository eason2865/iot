package opsagent

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"strings"
	"time"
)

type alertReport struct {
	EventID  string     `json:"eventId"`
	Alert    alertEvent `json:"alert"`
	Summary  string     `json:"summary"`
	Analysis string     `json:"analysis"`
}

func (a alertAnalysis) notification(e alertEvent) string {
	scope := e.Service
	if e.Stage != "" {
		scope += " / " + e.Stage
	}
	if english(context.Background()) {
		return a.englishNotification(e, scope)
	}
	phase := "触发"
	if e.Status == "resolved" {
		phase = "恢复"
	}
	body := fmt.Sprintf("IoT 告警补充分析 · %s\n%s\n范围：%s\n窗口：%s", phase, alertRules[e.Rule].title, scope, a.Evidence.text())
	switch a.ModelStatus {
	case "ok":
		return body + "\n模型建议（待核实）：" + a.Advice
	case "disabled":
		return body + "\n模型：未配置"
	default:
		return body + "\n模型：暂不可用"
	}
}

type reportOutputs struct {
	robotURL, signingKey     string
	webhookURL, webhookToken string
}

func reportOutputsFromEnv() (reportOutputs, error) {
	out := reportOutputs{
		robotURL: os.Getenv("OPS_DINGTALK_URL"), signingKey: os.Getenv("OPS_DINGTALK_SECRET"),
		webhookURL: os.Getenv("OPS_REPORT_WEBHOOK_URL"), webhookToken: os.Getenv("OPS_REPORT_WEBHOOK_TOKEN"),
	}
	if out.robotURL != "" {
		u, err := url.Parse(out.robotURL)
		if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Hostname() == "" || u.User != nil || u.Fragment != "" {
			return out, errors.New("invalid alert robot URL")
		}
	} else if out.signingKey != "" {
		return out, errors.New("OPS_DINGTALK_SECRET requires OPS_DINGTALK_URL")
	}
	if out.webhookURL != "" {
		u, err := url.Parse(out.webhookURL)
		if err != nil || u.Scheme != "https" || u.Hostname() == "" || u.User != nil || u.Fragment != "" {
			return out, errors.New("report webhook requires an HTTPS URL")
		}
	}
	if out.webhookToken != "" && (out.webhookURL == "" || strings.ContainsAny(out.webhookToken, " \t\r\n")) {
		return out, errors.New("invalid report webhook credential or missing URL")
	}
	return out, nil
}

func (out reportOutputs) channels() []string {
	channels := []string{}
	if out.robotURL != "" {
		channels = append(channels, "dingtalk")
	}
	if out.webhookURL != "" {
		channels = append(channels, "webhook")
	}
	return channels
}

func (out reportOutputs) send(ctx context.Context, s *Server, channel string, report alertReport) error {
	switch {
	case channel == "dingtalk" && out.robotURL != "":
		return out.sendDingTalk(ctx, s, report.Analysis)
	case channel == "webhook" && out.webhookURL != "":
		body, err := json.Marshal(report)
		if err != nil {
			return err
		}
		_, err = s.fetch(ctx, http.MethodPost, out.webhookURL, "", out.webhookToken, body, nil, 5*time.Second)
		return err
	default:
		return errors.New("report destination is unavailable")
	}
}

func (out reportOutputs) sendDingTalk(ctx context.Context, s *Server, message string) error {
	target, err := url.Parse(out.robotURL)
	if err != nil {
		return err
	}
	if out.signingKey != "" {
		stamp := strconv.FormatInt(time.Now().UnixMilli(), 10)
		mac := hmac.New(sha256.New, []byte(out.signingKey))
		fmt.Fprint(mac, stamp+"\n"+out.signingKey)
		v := target.Query()
		v.Set("timestamp", stamp)
		v.Set("sign", base64.StdEncoding.EncodeToString(mac.Sum(nil)))
		target.RawQuery = v.Encode()
	}
	body, _ := json.Marshal(map[string]any{"msgtype": "text", "text": map[string]string{"content": message}})
	var reply struct {
		Code *int `json:"errcode"`
	}
	_, err = s.fetch(ctx, http.MethodPost, target.String(), "", "", body, &reply, 5*time.Second)
	if err != nil || reply.Code == nil || *reply.Code != 0 {
		return errors.New("robot did not confirm delivery")
	}
	return nil
}
