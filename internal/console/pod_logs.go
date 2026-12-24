package console

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"slices"
	"strings"
	"time"

	"iot/internal/pipeline"
)

const serviceAccountDir = "/var/run/secrets/kubernetes.io/serviceaccount/"

type podLogs struct {
	client          *http.Client
	base, namespace string
	token           func() ([]byte, error)
}

func newPodLogs() (*podLogs, error) {
	if os.Getenv("CONSOLE_POD_LOGS") != "true" {
		return nil, nil
	}
	ca, err := os.ReadFile(serviceAccountDir + "ca.crt")
	if err != nil {
		return nil, err
	}
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(ca) {
		return nil, errors.New("invalid Kubernetes CA")
	}
	ns, err := os.ReadFile(serviceAccountDir + "namespace")
	if err != nil {
		return nil, err
	}
	transport := http.DefaultTransport.(*http.Transport).Clone()
	transport.TLSClientConfig = &tls.Config{RootCAs: pool, MinVersion: tls.VersionTLS12}
	return &podLogs{client: &http.Client{Transport: transport, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}, base: "https://kubernetes.default.svc", namespace: strings.TrimSpace(string(ns)), token: func() ([]byte, error) { return os.ReadFile(serviceAccountDir + "token") }}, nil
}

func (p *podLogs) get(ctx context.Context, path string, q url.Values, limit int64) ([]byte, error) {
	token, err := p.token()
	if err != nil {
		return nil, err
	}
	req, err := http.NewRequestWithContext(ctx, "GET", p.base+"/api/v1/namespaces/"+url.PathEscape(p.namespace)+"/pods"+path+"?"+q.Encode(), nil)
	if err != nil {
		return nil, err
	}
	req.Header.Set("Authorization", "Bearer "+strings.TrimSpace(string(token)))
	res, err := p.client.Do(req)
	if err != nil {
		return nil, err
	}
	defer res.Body.Close()
	if res.StatusCode != 200 {
		return nil, fmt.Errorf("pods API returned %d", res.StatusCode)
	}
	return io.ReadAll(io.LimitReader(res.Body, limit))
}

// Keep timestamps and platform-generated event names. Dynamic log suffixes can
// contain device payloads, other tenants' identifiers and connection strings.
func (s alertScope) logEvent(line string) string {
	for _, marker := range []string{
		"telemetry decode error", "telemetry store error",
		pipeline.LogTDengineInitializationPending, pipeline.LogTDengineWriteError, pipeline.LogTDengineReceiptMarkError, pipeline.LogTDengineCompensationScanError,
		"command decode error", "command ack store error after retries", "command ack rejected",
		"Kafka setup stopped until configuration is corrected and service restarted", "Kafka setup waiting",
		"mqtt publish error", "mqtt bridge error", "mqtt bridge inbox write error", "mqtt bridge dead-letter error",
		"telemetry fetch error", "command fetch error",
	} {
		if strings.Contains(line, marker+":") {
			if reason := diagnosticReason(line); reason != "" {
				return marker + " · " + reason
			}
			return marker
		}
	}
	var structured struct {
		Level string `json:"level"`
		Code  int    `json:"status"`
	}
	if json.Unmarshal([]byte(line), &structured) == nil {
		if structured.Code >= 100 && structured.Code <= 599 {
			return fmt.Sprintf("HTTP %d", structured.Code)
		}
		if slices.Contains([]string{"error", "fatal", "warn", "info"}, structured.Level) {
			return s.text("应用日志 · ", "Application log · ") + structured.Level
		}
	}
	return ""
}

func (p *podLogs) read(ctx context.Context, s alertScope) (string, error) {
	const limit = 40
	var lines, background []string
	for _, svc := range s.services() {
		raw, err := p.get(ctx, "", url.Values{"labelSelector": {"app=" + svc}, "limit": {"4"}}, 1<<20)
		if err != nil {
			return "", err
		}
		var pods struct {
			Items []struct{ Metadata struct{ Name string } }
		}
		if err := json.Unmarshal(raw, &pods); err != nil {
			return "", err
		}
		for _, pod := range pods.Items[:min(4, len(pods.Items))] {
			name := pod.Metadata.Name
			raw, err := p.get(ctx, "/"+url.PathEscape(name)+"/log", url.Values{"container": {svc}, "timestamps": {"true"}, "sinceTime": {s.start().UTC().Format(time.RFC3339Nano)}, "limitBytes": {"65536"}}, 65536)
			if err != nil {
				return "", err
			}
			for _, line := range strings.Split(string(raw), "\n") {
				stamp, msg, _ := strings.Cut(line, " ")
				at, err := time.Parse(time.RFC3339Nano, stamp)
				if err != nil || at.Before(s.start()) || at.After(s.At) {
					continue
				}
				event := s.logEvent(msg)
				if event == "" {
					continue
				}
				// Busy HTTP pods must not fill the result before we inspect
				// the other services for Kafka setup failures.
				if (s.Rule == "iot-kafka-setup" && !strings.HasPrefix(event, "Kafka setup ")) ||
					((s.Rule == "iot-tdengine-backlog" || s.Rule == "iot-tdengine-rejected") && !strings.HasPrefix(strings.ToLower(event), "tdengine ")) {
					if len(background) < limit {
						background = append(background, stamp+"  "+name+"  "+event)
					}
					continue
				}
				lines = append(lines, stamp+"  "+name+"  "+event)
				if len(lines) == limit {
					break
				}
			}
			if len(lines) == limit {
				break
			}
		}
		if len(lines) == limit {
			break
		}
	}
	lines = append(lines, background[:min(len(background), limit-len(lines))]...)
	if len(lines) == 0 {
		return s.text("当前 Pod 在告警窗口内未读到可展示的日志事件。", "No matching log events on current pods in this window."), nil
	}
	return s.text("告警窗口日志（每服务最多 4 个当前 Pod，每 Pod 64 KiB，最多 40 行）\n", "Logs for the alert window (up to 4 current pods per service, 64 KiB per pod, 40 lines)\n") + strings.Join(lines, "\n"), nil
}
