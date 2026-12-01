package contracts

// AlertTool is a request for a fixed operation. The gateway supplies the tenant
// from the authenticated route. No credentials or external URLs are model inputs.
type AlertTool struct {
	Name    string `json:"name"`
	Target  string `json:"target,omitempty"`
	Seconds int64  `json:"seconds,omitempty"`
}

const (
	ReadAlertEvidence = "read_alert_evidence"
	ReadCommandStatus = "read_command_status"
	ReadDeviceShadow  = "read_device_shadow"
	ProposeInterval   = "propose_report_interval"
)

func (t AlertTool) Valid() bool {
	if t.Name == ReadAlertEvidence {
		return t.Target == "" && t.Seconds == 0
	}
	if !IsValidTopicPart(t.Target) || t.Target == "." || t.Target == ".." {
		return false
	}
	switch t.Name {
	case ReadCommandStatus, ReadDeviceShadow:
		return t.Seconds == 0
	case ProposeInterval:
		return (ShadowSettings{ReportIntervalSeconds: &t.Seconds}).Valid()
	}
	return false
}
