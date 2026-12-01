package productmodel

import (
	"encoding/json"
	"testing"
)

func TestCommandParameters(t *testing.T) {
	cmd := CommandDefinition{Name: "capture", Parameters: []CommandParameter{{Key: "samples", Min: 1, Max: 4}, {Key: "mode", Choices: []string{"fast", "slow"}}}}
	if !validCommands([]CommandDefinition{cmd}) || validCommands([]CommandDefinition{cmd, cmd}) {
		t.Fatal("command definition validation")
	}
	for _, test := range []struct {
		body  string
		valid bool
	}{
		{`{"samples":1,"mode":"fast"}`, true}, {`{"samples":4,"mode":"slow"}`, true},
		{`{"samples":1,"mode":"other"}`, false}, {`{"samples":5,"mode":"fast"}`, false},
		{`{"samples":2.5,"mode":"fast"}`, false}, {`{"samples":null,"mode":"fast"}`, false},
		{`{"samples":1}`, false}, {`{"samples":1,"mode":"fast","extra":true}`, false},
	} {
		var args map[string]json.RawMessage
		json.Unmarshal([]byte(test.body), &args)
		_, err := cmd.Payload(args)
		if (err == nil) != test.valid {
			t.Fatal(test.body, err)
		}
	}
}
