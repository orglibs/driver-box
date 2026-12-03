package internal

import (
	"errors"
	"fmt"
	"net"
	"time"

	"github.com/orglibs/driver-box/v2/driverbox"
)

const (
	reverseSessionFailureWindow = time.Minute
	reverseSessionMinTimeouts   = 3
)

// A stream error means the next request cannot safely reuse the byte stream.
// Preserve the original error text and cause for callers and diagnostics.
type reverseStreamError struct{ error }

func (e *reverseStreamError) Unwrap() error { return e.error }

func reverseProtocolErrorf(format string, args ...any) error {
	return &reverseStreamError{fmt.Errorf(format, args...)}
}

// An exception response proves that the peer is responsive. Unsupported
// registers remain caller-visible errors without forcing a TCP reconnect.
type reverseExceptionError struct{ code uint8 }

func (e *reverseExceptionError) Error() string {
	return fmt.Sprintf("modbus exception: 0x%02X", e.code)
}

func reverseTransportError(phase string, cause error, consumed bool) error {
	err := fmt.Errorf("%s: %w", phase, cause)
	var networkError net.Error
	if !consumed && errors.As(cause, &networkError) && networkError.Timeout() {
		return err
	}
	return &reverseStreamError{err}
}

// withSession covers collection, explicit reads/readback, read-modify-write
// and writes. Record outcomes under the existing per-device interval lock.
func (rc *reverseConnector) withSession(deviceID string, session *reverseSession, operation func() error) error {
	return rc.withInterval(deviceID, func() error {
		err := operation()
		if reason := session.recordResult(err, time.Now()); reason != "" {
			rc.retireSession(deviceID, session, reason, err)
		}
		return err
	})
}

func (s *reverseSession) recordResult(err error, now time.Time) string {
	s.healthMu.Lock()
	defer s.healthMu.Unlock()

	var exception *reverseExceptionError
	if err == nil || errors.As(err, &exception) {
		s.lastResponseTime = now
		s.consecutiveTimeouts = 0
		return ""
	}
	var streamError *reverseStreamError
	if errors.As(err, &streamError) || isReverseConnectionClosed(err) {
		return "transport-or-protocol-error"
	}
	var networkError net.Error
	if !errors.As(err, &networkError) || !networkError.Timeout() {
		// Local validation errors do not retire a responsive peer.
		return ""
	}
	if s.lastResponseTime.IsZero() {
		s.lastResponseTime = now
	}
	s.consecutiveTimeouts++
	if s.consecutiveTimeouts >= reverseSessionMinTimeouts && now.Sub(s.lastResponseTime) >= reverseSessionFailureWindow {
		return "continuous-timeouts"
	}
	return ""
}

// Hold the session map lock through the shadow update: a reconnect may happen
// after an old request completes but before its collection callback runs.
func (rc *reverseConnector) updateCollectStatus(deviceID string, session *reverseSession, recovered bool) {
	rc.mutex.RLock()
	defer rc.mutex.RUnlock()
	if rc.deviceSessions[deviceID] != session || session.closed.Load() {
		return
	}
	if shadow := driverbox.Shadow(); shadow != nil {
		if recovered {
			_ = shadow.SetOnline(deviceID)
		} else {
			_ = shadow.MayBeOffline(deviceID)
		}
	}
}
