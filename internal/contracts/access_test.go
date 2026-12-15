package contracts

import (
	"encoding/json"
	"math"
	"testing"
)

func TestModbusMappingValidation(t *testing.T) {
	reg := RegisterMapping{Metric: "soc", Table: "input", Address: 65535, Encoding: "uint16", Scale: 0.1}
	base := AccessProfile{ProductID: "energy-storage", Protocol: ProtocolModbusTCP, UnitID: 247}
	profile := base
	profile.Registers = []RegisterMapping{reg}
	if err := profile.Validate(); err != nil {
		t.Fatal(err)
	}
	for _, change := range []func(*AccessProfile){
		func(p *AccessProfile) { p.Protocol = ProtocolMQTT },
		func(p *AccessProfile) { p.UnitID = 0 },
		func(p *AccessProfile) { p.Registers = append(p.Registers, reg) },
		func(p *AccessProfile) { p.Registers[0].Address = 65536 },
		func(p *AccessProfile) { p.Registers[0].Encoding = "float32" },
		func(p *AccessProfile) { p.Registers[0].Scale = math.Inf(1) },
		func(p *AccessProfile) { p.Registers[0].Table = "coil" },
	} {
		p := base
		p.Registers = []RegisterMapping{reg}
		change(&p)
		if err := p.Validate(); err == nil {
			t.Errorf("accepted invalid profile %+v", p)
		}
	}
}

func TestRegisterAddressPresence(t *testing.T) {
	for _, suffix := range []string{``, `,"address":null`, `,"address":0,"unexpected":1`, `,"address":-1`, `,"address":65536`, `,"address":0`, `,"address":65535`} {
		raw := `{"productId":"meter","protocol":"modbus-tcp","unitId":1,"registers":[{"metric":"n","table":"holding","encoding":"uint16","scale":1` + suffix + `}]}`
		var p AccessProfile
		err := json.Unmarshal([]byte(raw), &p)
		if err == nil {
			err = p.Validate()
		}
		valid := suffix == `,"address":0` || suffix == `,"address":65535`
		if (err == nil) != valid || valid && (p.Registers[0].Address == 0) != (suffix == `,"address":0`) {
			t.Fatalf("%s: %+v %v", raw, p, err)
		}
	}
}
