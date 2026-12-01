package productmodel

import (
	"encoding/json"
	"regexp"
	"slices"
)

var commandKey = regexp.MustCompile(`^[a-zA-Z][a-zA-Z0-9_-]{0,47}$`)

type CommandDefinition struct {
	Name       string             `json:"name"`
	Parameters []CommandParameter `json:"parameters,omitempty"`
}
type CommandParameter struct {
	Key     string   `json:"key"`
	Min     int32    `json:"min,omitempty"`
	Max     int32    `json:"max,omitempty"`
	Choices []string `json:"choices,omitempty"`
}

func validCommands(commands []CommandDefinition) bool {
	if len(commands) > 32 {
		return false
	}
	seen := map[string]bool{}
	for _, c := range commands {
		if !commandKey.MatchString(c.Name) || seen[c.Name] || len(c.Parameters) > 16 {
			return false
		}
		seen[c.Name] = true
		keys := map[string]bool{}
		for _, p := range c.Parameters {
			if !commandKey.MatchString(p.Key) || keys[p.Key] || p.Min > p.Max || len(p.Choices) > 32 {
				return false
			}
			keys[p.Key] = true
			if len(p.Choices) > 0 && (p.Min != 0 || p.Max != 0) {
				return false
			}
			for i, v := range p.Choices {
				if !commandKey.MatchString(v) || slices.Contains(p.Choices[:i], v) {
					return false
				}
			}
		}
	}
	return true
}

// Payload constructs the complete device payload from the immutable product contract.
func (c CommandDefinition) Payload(values map[string]json.RawMessage) ([]byte, error) {
	if len(c.Parameters) != len(values) {
		return nil, ErrInvalidInput
	}
	parameters := map[string]any{}
	for _, p := range c.Parameters {
		raw := values[p.Key]
		if len(p.Choices) > 0 {
			var v string
			if json.Unmarshal(raw, &v) != nil || !slices.Contains(p.Choices, v) {
				return nil, ErrInvalidInput
			}
			parameters[p.Key] = v
		} else {
			var v *int32
			if json.Unmarshal(raw, &v) != nil || v == nil || *v < p.Min || *v > p.Max {
				return nil, ErrInvalidInput
			}
			parameters[p.Key] = *v
		}
	}
	return json.Marshal(map[string]any{"action": c.Name, "parameters": parameters})
}
