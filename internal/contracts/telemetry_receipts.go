package contracts

// TelemetryReceipts contains terminal results only. Absent IDs are still pending.
type TelemetryReceipts struct {
	MessageIDs []string          `json:"messageIds"`
	Rejected   map[string]string `json:"rejected,omitempty"`
}
