package runtimeconfig

import (
	"fmt"
	"net/url"
	"os"
	"strings"
)

// ModelEndpoint holds server-side credentials and the provider's model identifier.
type ModelEndpoint struct{ URL, Name, Key string }

// LanguageModel is shared by the alert assistant and the measurement workspace.
func LanguageModel() (ModelEndpoint, error) {
	if os.Getenv("LANGUAGE_MODEL_URL") == "" && os.Getenv("LANGUAGE_MODEL_KEY") != "" {
		return ModelEndpoint{}, fmt.Errorf("LANGUAGE_MODEL_KEY requires LANGUAGE_MODEL_URL and LANGUAGE_MODEL_NAME")
	}
	return readModelEndpoint("LANGUAGE_MODEL_URL", "LANGUAGE_MODEL_NAME", "LANGUAGE_MODEL_KEY")
}

func ForecastModel() (ModelEndpoint, error) {
	return readModelEndpoint("INSIGHT_FORECAST_URL", "INSIGHT_FORECAST_MODEL", "INSIGHT_FORECAST_KEY")
}

func readModelEndpoint(urlVar, nameVar, keyVar string) (ModelEndpoint, error) {
	raw := os.Getenv(urlVar)
	name := os.Getenv(nameVar)
	if raw == "" && name == "" {
		return ModelEndpoint{}, nil
	}
	u, err := url.Parse(raw)
	if err != nil || u.Hostname() == "" || u.User != nil || u.RawQuery != "" || u.ForceQuery || u.Fragment != "" || (u.Scheme != "http" && u.Scheme != "https") || strings.TrimSpace(name) == "" {
		return ModelEndpoint{}, fmt.Errorf("configure a valid %s and %s together", urlVar, nameVar)
	}
	return ModelEndpoint{URL: strings.TrimRight(raw, "/"), Name: name, Key: os.Getenv(keyVar)}, nil
}
