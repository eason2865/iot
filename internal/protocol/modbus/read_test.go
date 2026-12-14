package modbus

import (
	"context"
	"io"
	"net"
	"testing"
	"time"

	"iot/internal/contracts"
)

func TestReadModelRegisters(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	done := make(chan bool, 1)
	go func() {
		conn, err := listener.Accept()
		if err != nil {
			done <- false
			return
		}
		defer conn.Close()
		_ = conn.SetDeadline(time.Now().Add(2 * time.Second))
		for i, request := range [][12]byte{
			{0, 1, 0, 0, 0, 6, 17, 3, 0, 10, 0, 1},
			{0, 2, 0, 0, 0, 6, 17, 4, 0xff, 0xff, 0, 1},
		} {
			var req [12]byte
			if _, err := io.ReadFull(conn, req[:]); err != nil || req != request {
				done <- false
				return
			}
			data := []byte{3, 32} // 800 → 80.0 %
			if i == 1 {
				data = []byte{0xff, 0xf4}
			} // -12 → -6 kW
			if _, err := conn.Write([]byte{0, byte(i + 1), 0, 0, 0, 5, 17, req[7], 2}); err != nil {
				done <- false
				return
			}
			if _, err := conn.Write(data); err != nil {
				done <- false
				return
			}
		}
		done <- true
	}()
	p := contracts.AccessProfile{ProductID: "energy-storage", Protocol: contracts.ProtocolModbusTCP, UnitID: 17, Registers: []contracts.RegisterMapping{
		{Metric: "soc", Table: "holding", Address: 10, Scale: 0.1, Encoding: "uint16"},
		{Metric: "activePowerKw", Table: "input", Address: 65535, Scale: 0.5, Encoding: "int16"},
	}}
	v, err := Read(context.Background(), listener.Addr().String(), p)
	if err != nil || v["soc"] != 80 || v["activePowerKw"] != -6 {
		t.Fatalf("values=%v err=%v", v, err)
	}
	if !<-done {
		t.Fatal("unexpected Modbus request")
	}
}

func TestReadRejectsMismatchedOrInvalidResponse(t *testing.T) {
	for name, response := range map[string][]byte{
		"exception":   {0, 1, 0, 0, 0, 3, 17, 0x83, 2},
		"transaction": {0, 2, 0, 0, 0, 5, 17, 3, 2, 0, 1},
		"unit":        {0, 1, 0, 0, 0, 5, 18, 3, 2, 0, 1},
		"protocol":    {0, 1, 0, 1, 0, 5, 17, 3, 2, 0, 1},
		"function":    {0, 1, 0, 0, 0, 5, 17, 4, 2, 0, 1},
		"length":      {0, 1, 0, 0, 0xff, 0xff, 17},
		"byte count":  {0, 1, 0, 0, 0, 5, 17, 3, 1, 0, 1},
		"truncated":   {0, 1, 0, 0, 0, 5, 17, 3, 2, 0},
	} {
		t.Run(name, func(t *testing.T) {
			client, server := net.Pipe()
			defer client.Close()
			_ = client.SetDeadline(time.Now().Add(time.Second))
			go func() {
				defer server.Close()
				var req [12]byte
				_, _ = io.ReadFull(server, req[:])
				_, _ = server.Write(response)
			}()
			if _, err := readRegister(client, 1, 17, 3, 0); err == nil {
				t.Fatal("invalid response accepted")
			}
		})
	}
}

func TestScaleRegisterMatchesDecimalLimits(t *testing.T) {
	for _, tc := range []struct {
		raw         int64
		scale, want float64
	}{{3, 0.1, 0.3}, {-3, 0.1, -0.3}, {3, -0.1, -0.3}, {4, 0.1, 0.4}, {100, 1e-7, 1e-5}} {
		if got := scaleRegister(tc.raw, tc.scale); got != tc.want {
			t.Errorf("%+v got %.17g", tc, got)
		}
	}
}
