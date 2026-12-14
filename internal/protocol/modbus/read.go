// Package modbus reads configured 16-bit measurements from a Modbus TCP device.
package modbus

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math/big"
	"net"
	"strconv"
	"time"

	"iot/internal/contracts"
)

// Read samples the complete profile on a single connection. A failed register
// invalidates this sample so a partial payload cannot be mistaken for a snapshot.
func Read(ctx context.Context, endpoint string, profile contracts.AccessProfile) (map[string]float64, error) {
	if err := profile.Validate(); err != nil {
		return nil, err
	}
	if profile.Protocol != contracts.ProtocolModbusTCP {
		return nil, errors.New("device is not configured for modbus-tcp")
	}
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	conn, err := (&net.Dialer{}).DialContext(ctx, "tcp", endpoint)
	if err != nil {
		return nil, err
	}
	defer conn.Close()
	stop := context.AfterFunc(ctx, func() { conn.Close() })
	defer stop()
	deadline, _ := ctx.Deadline()
	if err := conn.SetDeadline(deadline); err != nil {
		return nil, err
	}

	values := make(map[string]float64, len(profile.Registers))
	for i, mapping := range profile.Registers {
		fc := byte(3)
		if mapping.Table == "input" {
			fc = 4
		}
		raw, err := readRegister(conn, uint16(i+1), byte(profile.UnitID), fc, uint16(mapping.Address))
		if err != nil {
			return nil, fmt.Errorf("read %s: %w", mapping.Metric, err)
		}
		value := int64(raw)
		if mapping.Encoding == "int16" {
			value = int64(int16(raw))
		}
		values[mapping.Metric] = scaleRegister(value, mapping.Scale)
	}
	return values, nil
}

// Multiply the configured decimal scale exactly and round only the result.
func scaleRegister(value int64, scale float64) float64 {
	factor, _ := new(big.Rat).SetString(strconv.FormatFloat(scale, 'g', -1, 64))
	result, _ := factor.Mul(factor, big.NewRat(value, 1)).Float64()
	return result
}

func readRegister(conn net.Conn, transaction uint16, unit, function byte, address uint16) (uint16, error) {
	var request [12]byte
	binary.BigEndian.PutUint16(request[:2], transaction)
	request[5], request[6], request[7], request[11] = 6, unit, function, 1
	binary.BigEndian.PutUint16(request[8:10], address)
	if _, err := conn.Write(request[:]); err != nil {
		return 0, err
	}

	var header [7]byte
	if _, err := io.ReadFull(conn, header[:]); err != nil {
		return 0, err
	}
	if binary.BigEndian.Uint16(header[:2]) != transaction || binary.BigEndian.Uint16(header[2:4]) != 0 || header[6] != unit {
		return 0, errors.New("mismatched Modbus TCP header")
	}
	length := binary.BigEndian.Uint16(header[4:6])
	var pdu [4]byte
	// Unit + exception PDU (2 bytes) or normal PDU (4 bytes).
	if length != 3 && length != 5 {
		return 0, errors.New("unexpected Modbus TCP response length")
	}
	if _, err := io.ReadFull(conn, pdu[:length-1]); err != nil {
		return 0, err
	}
	if length == 3 && pdu[0] == function|0x80 {
		return 0, fmt.Errorf("Modbus exception %d", pdu[1])
	}
	if length != 5 || pdu[0] != function || pdu[1] != 2 {
		return 0, errors.New("invalid Modbus read response")
	}
	return binary.BigEndian.Uint16(pdu[2:]), nil
}
