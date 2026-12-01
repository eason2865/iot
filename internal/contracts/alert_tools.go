package contracts

import "encoding/json"

// AlertTool is a request for a fixed operation. The gateway supplies the tenant
// from the authenticated route. No credentials or external URLs are model inputs.
type AlertTool struct {
	Name       string                     `json:"name"`
	Target     string                     `json:"target,omitempty"`
	Command    string                     `json:"command,omitempty"`
	Parameters map[string]json.RawMessage `json:"parameters,omitempty"`
	Seconds    int64                      `json:"seconds,omitempty"`
}

const (
	ReadDeviceCommands   = "read_device_commands"
	ReadAlertLogs        = "read_alert_logs"
	ReadDeadLetters      = "read_dead_letters"
	ProposeDeviceCommand = "propose_device_command"
	ReadAlertEvidence    = "read_alert_evidence"
	ReadCommandStatus    = "read_command_status"
	ReadDeviceShadow     = "read_device_shadow"
	ProposeInterval      = "propose_report_interval"
)

func (t AlertTool) Valid() bool {
	if t.Name == ProposeDeviceCommand {
		return IsValidTopicPart(t.Target) && t.Target != "." && t.Target != ".." && IsValidTopicPart(t.Command) && t.Seconds == 0 && len(t.Parameters) <= 16
	}
	if t.Command != "" || t.Parameters != nil {
		return false
	}
	if t.Name == ReadAlertEvidence || t.Name == ReadAlertLogs || t.Name == ReadDeadLetters {
		return t.Target == "" && t.Seconds == 0
	}
	if !IsValidTopicPart(t.Target) || t.Target == "." || t.Target == ".." {
		return false
	}
	switch t.Name {
	case ReadCommandStatus, ReadDeviceShadow, ReadDeviceCommands:
		return t.Seconds == 0
	case ProposeInterval:
		return (ShadowSettings{ReportIntervalSeconds: &t.Seconds}).Valid()
	}
	return false
}
