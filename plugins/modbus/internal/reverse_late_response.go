package internal

import (
	"bytes"
	"encoding/binary"
	"errors"
	"io"
	"net"
	"time"

	"go.uber.org/zap"
)

const (
	reverseExpiredRequestLimit = 8
	reverseLateResponseLimit   = 4
	// Expire old records within half the transaction ID range, before reuse.
	reverseExpiredRequestMaxAge = 1 << 15
	// Bound the amount of data consumed while discarding a late response.
	reverseMaxLateResponseLength = 254
)

type reverseExpiredRequest struct {
	txnID        uint16
	unitID       uint8
	functionCode uint8
	payload      [4]byte // read address/count or write echo; no retained bulk write data
}

// All expiry helpers run under reverseSession.mu. Never compare transaction
// IDs by ordering: the 16-bit identifier wraps, and a random older ID is not
// proof that this session actually sent and timed out that request.
func (s *reverseSession) expiredRequestIndex(txnID uint16) int {
	for i := range s.expired {
		if s.expired[i].txnID == txnID {
			return i
		}
	}
	return -1
}

func (s *reverseSession) forgetExpiredRequest(index int) {
	copy(s.expired[index:], s.expired[index+1:])
	s.expired[len(s.expired)-1] = reverseExpiredRequest{}
	s.expired = s.expired[:len(s.expired)-1]
}

func (s *reverseSession) pruneExpiredRequests(txnID uint16) {
	// Requests are numbered consecutively. Unsigned subtraction measures the
	// age across wrap, and pruning on every send keeps records below half range.
	for len(s.expired) > 0 && txnID-s.expired[0].txnID >= reverseExpiredRequestMaxAge {
		s.forgetExpiredRequest(0)
	}
}

func (s *reverseSession) rememberExpiredRequest(txnID uint16, unitID, functionCode uint8, payload []byte) {
	if len(payload) < 4 {
		// All supported read/write requests include an address and count/value.
		// Do not guess how to validate a late reply to an unknown request shape.
		return
	}
	if len(s.expired) == reverseExpiredRequestLimit {
		s.forgetExpiredRequest(0)
	}
	request := reverseExpiredRequest{txnID: txnID, unitID: unitID, functionCode: functionCode}
	copy(request.payload[:], payload[:4])
	s.expired = append(s.expired, request)
}

func (s *reverseSession) awaitResponse(txnID uint16, unitID, functionCode uint8, payload []byte) ([]byte, error) {
	discarded := 0
	for {
		// execute set one deadline before sending. Discarding a late response
		// must never reset it or grant the current request another timeout.
		header := make([]byte, 7)
		if n, err := io.ReadFull(s.conn, header); err != nil {
			var timeout net.Error
			if n == 0 && errors.As(err, &timeout) && timeout.Timeout() {
				// The request was fully written and the stream is at a frame
				// boundary. Its complete response may arrive on the next read.
				s.rememberExpiredRequest(txnID, unitID, functionCode, payload)
			}
			return nil, reverseTransportError("modbus read header error", err, n > 0)
		}

		respTxnID := binary.BigEndian.Uint16(header[0:2])
		protoID := binary.BigEndian.Uint16(header[2:4])
		respLen := binary.BigEndian.Uint16(header[4:6])
		if protoID != 0 {
			return nil, reverseProtocolErrorf("invalid modbus protocol id: %d", protoID)
		}
		expiredIndex := -1
		if respTxnID != txnID {
			expiredIndex = s.expiredRequestIndex(respTxnID)
			if expiredIndex < 0 {
				return nil, reverseProtocolErrorf("modbus txnId mismatch: want %d, got %d", txnID, respTxnID)
			}
			if discarded >= reverseLateResponseLimit {
				return nil, reverseProtocolErrorf("modbus late response discard limit exceeded: %d", reverseLateResponseLimit)
			}
		}
		// Preserve the existing length check for the current response. The
		// upper bound applies to frames the driver will discard as late.
		if respLen < 2 || (expiredIndex >= 0 && respLen > reverseMaxLateResponseLength) {
			return nil, reverseProtocolErrorf("modbus invalid response length: %d", respLen)
		}

		pdu := make([]byte, respLen-1)
		if _, err := io.ReadFull(s.conn, pdu); err != nil {
			return nil, reverseTransportError("modbus read pdu error", err, true)
		}
		if expiredIndex >= 0 {
			if err := s.expired[expiredIndex].validateResponse(header[6], pdu); err != nil {
				return nil, err
			}
			s.forgetExpiredRequest(expiredIndex)
			discarded++
			if s.lateLog == nil {
				// Unbound identification probes also use reverseSession.execute.
				// They have no device mapping yet; keep their local diagnostics.
				s.lateLog = &reverseLateDiagnostics{deviceID: s.deviceId}
			}
			s.lateLog.discarded(modbusLog(), respTxnID, txnID, time.Now())
			modbusLog().Debug("modbus reverse late response discarded",
				zap.String("deviceId", s.deviceId), zap.Uint16("expiredTxnID", respTxnID),
				zap.Uint16("currentTxnID", txnID))
			continue
		}

		respFunc := pdu[0]
		if respFunc == functionCode|0x80 {
			if len(pdu) != 2 {
				return nil, reverseProtocolErrorf("modbus invalid exception response length: %d", len(pdu))
			}
			return nil, &reverseExceptionError{code: pdu[1]}
		}
		if respFunc != functionCode {
			return nil, reverseProtocolErrorf("modbus function code mismatch: want 0x%02X, got 0x%02X", functionCode, respFunc)
		}
		return pdu[1:], nil
	}
}

// Validate the complete late response against its own request, not against
// the current request's address/count/function. It must never publish values,
// acknowledge a newer write, or turn the original timeout into success.
func (r reverseExpiredRequest) validateResponse(unitID uint8, pdu []byte) error {
	if unitID != r.unitID {
		return reverseProtocolErrorf("modbus late response unitId mismatch: want %d, got %d", r.unitID, unitID)
	}
	if pdu[0] == r.functionCode|0x80 {
		if len(pdu) != 2 {
			return reverseProtocolErrorf("modbus invalid late exception response length: %d", len(pdu))
		}
		return nil
	}
	if pdu[0] != r.functionCode {
		return reverseProtocolErrorf("modbus invalid late response function or request")
	}
	switch r.functionCode {
	case 0x01, 0x02, 0x03, 0x04:
		quantity := int(binary.BigEndian.Uint16(r.payload[2:4]))
		byteCount := quantity * 2
		if r.functionCode == 0x01 || r.functionCode == 0x02 {
			byteCount = (quantity + 7) / 8
		}
		if quantity == 0 || len(pdu) != byteCount+2 || int(pdu[1]) != byteCount {
			return reverseProtocolErrorf("modbus invalid late read response byte count")
		}
	case 0x05, 0x06, 0x0F, 0x10:
		// Single writes echo address/value; multiple writes echo address/count.
		if len(pdu) != 5 || !bytes.Equal(pdu[1:], r.payload[:4]) {
			return reverseProtocolErrorf("modbus invalid late write response echo")
		}
	default:
		return reverseProtocolErrorf("modbus unsupported late response function: 0x%02X", r.functionCode)
	}
	return nil
}
