package dlt645

import (
	"encoding/hex"
	"fmt"
	"strings"
)

type Dlt645ConfigClient struct {
	MeterNumber string
	DataMarker  string
}

// NormalizeMeterNumber pads a decimal address to the six BCD bytes on the wire.
func NormalizeMeterNumber(address string) (string, error) {
	if len(address) == 0 || len(address) > 12 || strings.Trim(address, "0123456789") != "" {
		return "", fmt.Errorf("invalid dlt645 slaveId %q, expected 1-12 decimal digits", address)
	}
	return strings.Repeat("0", 12-len(address)) + address, nil
}

// ReadFrame is shared by release validation and the serial read path.
func (c Dlt645ConfigClient) ReadFrame() (string, error) {
	address, err := NormalizeMeterNumber(c.MeterNumber)
	if err != nil {
		return "", err
	}
	var frame [16]byte
	frame[0], frame[7], frame[8], frame[9], frame[15] = 0x68, 0x68, 0x11, 0x04, 0x16
	for i := 0; i < 6; i++ {
		frame[6-i] = (address[2*i]-'0')<<4 | (address[2*i+1] - '0')
	}
	var marker [4]byte
	if len(c.DataMarker) != 8 {
		return "", fmt.Errorf("invalid dlt645 dataMaker %q, expected 8 hex digits", c.DataMarker)
	}
	if _, err := hex.Decode(marker[:], []byte(c.DataMarker)); err != nil {
		return "", fmt.Errorf("invalid dlt645 dataMaker %q: %w", c.DataMarker, err)
	}
	for i, b := range marker {
		frame[13-i] = b + 0x33 // byte arithmetic wraps modulo 256
	}
	for _, b := range frame[:14] {
		frame[14] += b
	}
	return hex.EncodeToString(frame[:]), nil
}

func (c *Dlt645ConfigClient) SendMessageToSerial(dlt Client) (float64, error) {
	frame, err := c.ReadFrame()
	if err != nil {
		return 0, err
	}
	return dlt.SendRawFrame(frame)
}
