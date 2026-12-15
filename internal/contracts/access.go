package contracts

import (
	"bytes"
	"encoding/json"
	"errors"
	"math"
	"strings"
)

const (
	ProtocolMQTT      = "mqtt"
	ProtocolModbusTCP = "modbus-tcp"
)

// AccessProfile describes the device-side protocol. Site network endpoints and
// credentials belong to the edge installation and never travel in this profile.
type AccessProfile struct {
	Revision  int64             `json:"revision"`
	ProductID string            `json:"productId"`
	Protocol  string            `json:"protocol"`
	UnitID    int               `json:"unitId,omitempty"`
	Registers []RegisterMapping `json:"registers,omitempty"`
}

type RegisterMapping struct {
	Metric   string  `json:"metric"`
	Address  int     `json:"address"`
	Table    string  `json:"table"`
	Encoding string  `json:"encoding"`
	Scale    float64 `json:"scale"`
}

// Register zero is valid. Require its presence even when the caller omits
// every other mapping field or sends null.
func (r *RegisterMapping) UnmarshalJSON(data []byte) error {
	type mapping RegisterMapping
	var wire struct {
		mapping
		Address *int `json:"address"`
	}
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&wire); err != nil {
		return err
	}
	if wire.Address == nil {
		return errors.New("register address is required")
	}
	*r = RegisterMapping(wire.mapping)
	r.Address = *wire.Address
	return nil
}

func (p AccessProfile) Validate() error {
	if err := ValidateProductID(p.ProductID); err != nil {
		return err
	}
	switch p.Protocol {
	case ProtocolMQTT:
		if p.UnitID != 0 || len(p.Registers) != 0 {
			return errors.New("MQTT profile contains Modbus settings")
		}
		return nil
	case ProtocolModbusTCP:
		if p.UnitID < 1 || p.UnitID > 247 || len(p.Registers) < 1 || len(p.Registers) > 64 {
			return errors.New("invalid Modbus unit or register count")
		}
	default:
		return errors.New("unsupported device protocol")
	}
	seen := make(map[string]bool, len(p.Registers))
	for _, reg := range p.Registers {
		if ValidateStorageField("metric", reg.Metric, 64) != nil || strings.TrimSpace(reg.Metric) != reg.Metric || seen[reg.Metric] || reg.Address < 0 || reg.Address > 65535 ||
			(reg.Table != "holding" && reg.Table != "input") || (reg.Encoding != "uint16" && reg.Encoding != "int16") ||
			reg.Scale == 0 || math.IsNaN(reg.Scale) || math.IsInf(reg.Scale*65535, 0) {
			return errors.New("invalid or duplicate Modbus measurement mapping")
		}
		seen[reg.Metric] = true
	}
	return nil
}
