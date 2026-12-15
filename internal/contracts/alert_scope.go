package contracts

// DiagnosticServices identifies where an alert can be investigated. Core
// exports backlog gauges even for queues processed by the worker.
func DiagnosticServices(rule, service string) []string {
	switch service {
	case "iot-pipeline":
		if rule == "iot-kafka-setup" {
			return []string{"iot-core", "device-worker", "telemetry-ingestor"}
		}
		return []string{"telemetry-ingestor", "device-worker"}
	case "iot-core":
		switch rule {
		case "iot-tdengine-rejected", "iot-tdengine-backlog", "iot-command-backlog", "iot-offline-backlog", "iot-webhook-backlog", "iot-webhook-exhausted":
			return []string{"device-worker", "iot-core"}
		}
		return []string{service}
	case "telemetry-ingestor", "device-worker", "management-api":
		return []string{service}
	}
	return nil
}
