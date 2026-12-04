package internal

import (
	"bytes"
	"encoding/binary"
	"errors"
	"io"
	"net"
	"os"
	"os/exec"
	"strings"
	"sync"
	"testing"
	"testing/iotest"
	"time"

	"github.com/orglibs/driver-box/v2/driverbox"
	"github.com/orglibs/driver-box/v2/driverbox/plugin"
)

// Keep Shadow timers/events out of other tests that replace the global logger.
func TestReverseLateResponses(t *testing.T) {
	if os.Getenv("DRIVERBOX_LATE_RESPONSE_CHILD") != "1" {
		cmd := exec.Command(os.Args[0], "-test.run=^TestReverseLateResponses$", "-test.timeout=30s", "-test.v")
		cmd.Env = append(os.Environ(), "DRIVERBOX_LATE_RESPONSE_CHILD=1")
		cmd.Dir = t.TempDir()
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("late response suite: %v\n%s", err, out)
		}
		return
	}
	t.Run("field-timeout-3898-then-3899", testReverseLateFieldSequence)
	t.Run("current-response-compatibility", testReverseLateKeepsCurrentResponseCompatibility)
	t.Run("own-request-validation", testReverseLateOwnRequestValidation)
	t.Run("all-read-write-functions", testReverseLateSupportedFunctions)
	t.Run("invalid-old-frames", testReverseLateInvalidFrames)
	t.Run("bounded-history-and-discard", testReverseLateBounds)
	t.Run("original-deadline", testReverseLateDeadline)
	t.Run("write-outcome", testReverseLateWriteOutcome)
	t.Run("wrap-and-session-isolation", testReverseLateWrapAndIsolation)
	t.Run("late-only-is-not-recovery", testReverseLateDoesNotResetFailures)
	t.Run("concurrent-requests", testReverseLateConcurrentRequests)
}

func testReverseLateSupportedFunctions(t *testing.T) {
	for _, fc := range []byte{1, 2, 5, 15, 16} {
		t.Run(string([]byte{'0' + fc/10, '0' + fc%10}), func(t *testing.T) {
			raw := &lateRecordingConn{protocolLogTestConn: protocolLogTestConn{reader: recoveryTimeoutReader{}}}
			rc, s, c, id := recoveryFixture(t, raw)
			var response []byte
			err := rc.withSession(id, s, func() error {
				switch fc {
				case 1, 2:
					response = protocolLogTestFrame(1, 1, fc, 2, 0x55, 1)
					_, err := s.readBits(1, fc, 100, 9)
					return err
				case 5:
					response = protocolLogTestFrame(1, 1, fc, 0, 100, 0xff, 0)
					return s.writeCoil(1, 100, true)
				case 15:
					response = protocolLogTestFrame(1, 1, fc, 0, 100, 0, 9)
					return s.writeCoils(1, 100, make([]bool, 9))
				case 16:
					response = protocolLogTestFrame(1, 1, fc, 0, 100, 0, 2)
					return s.writeRegisters(1, 100, []uint16{7, 8})
				}
				return errors.New("unsupported test function")
			})
			if !errors.Is(err, os.ErrDeadlineExceeded) {
				t.Fatal("expected original timeout", err)
			}
			raw.reader = bytes.NewReader(append(response, protocolLogTestFrame(2, 1, 3, 2, 0, 7)...))
			if err := recoveryRead(rc, id); err != nil || s.closed.Load() || c.closes.Load() != 0 || len(raw.requests) != 2 {
				t.Fatal("valid read/write late response was not tolerated", err)
			}
		})
	}
}

func testReverseLateFieldSequence(t *testing.T) {
	server, peer := net.Pipe()
	defer peer.Close()
	rc, session, counted, id := recoveryFixture(t, server)
	session.timeout = 80 * time.Millisecond
	session.lastTxnId = 3897
	done := make(chan error, 1)
	go func() {
		first, second := make([]byte, 12), make([]byte, 12)
		if _, err := io.ReadFull(peer, first); err != nil {
			done <- err
			return
		}
		// Waiting for request B ensures request A expires without sleep races.
		if _, err := io.ReadFull(peer, second); err != nil {
			done <- err
			return
		}
		if int(first[0])*256+int(first[1]) != 3898 || int(second[0])*256+int(second[1]) != 3899 {
			done <- errors.New("unexpected transaction sequence")
			return
		}
		// The two complete responses can arrive in one TCP read. Only B's
		// values may be decoded/exported, despite A having a different size.
		_, err := peer.Write(append(
			protocolLogTestFrame(3898, 1, 3, 6, 0, 1, 0, 2, 0, 3),
			protocolLogTestFrame(3899, 1, 3, 4, 0, 41, 0, 42)...))
		done <- err
	}()
	read := func(address, quantity uint16) error {
		return rc.Send(command{Mode: plugin.ReadMode, Value: reverseReadRequest{
			deviceID: id, groups: []*pointGroup{{UnitID: 1, RegisterType: HoldingRegister, Address: address, Quantity: quantity}},
		}})
	}
	if err := read(0, 3); !errors.Is(err, os.ErrDeadlineExceeded) {
		t.Fatal("original timeout must remain visible", err)
	}
	if session.closed.Load() || counted.closes.Load() != 0 {
		t.Fatal("one zero-byte timeout must not close the session")
	}
	values, err := rc.readOriginalRegister(id, 1, "HOLDING_REGISTER", 43, 2)
	if err != nil {
		t.Fatal("late transaction 3898 must not poison transaction 3899", err)
	}
	if len(values) != 2 || values[0] != 41 || values[1] != 42 {
		t.Fatal("late values leaked into current result", values)
	}
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	state, ok := driverbox.Shadow().GetDevice(id)
	if !ok || !state.Online || session.closed.Load() || counted.closes.Load() != 0 {
		t.Fatal("late response unnecessarily retired a healthy session", state)
	}
	if failures, _ := readRecoveryHealth(session); failures != 0 {
		t.Fatal("current valid response did not restore communication health")
	}
}

func testReverseLateKeepsCurrentResponseCompatibility(t *testing.T) {
	raw := &protocolLogTestConn{reader: recoveryTimeoutReader{}}
	rc, _, c, id := recoveryFixture(t, raw)
	lateTimedOutRead(t, rc, id)

	// The current reply has a different Unit ID and two extra bytes inside
	// the declared frame. v2.2.7 accepts both for a current response.
	pdu := make([]byte, 254)
	pdu[0], pdu[1], pdu[3] = 3, 250, 41
	raw.reader = bytes.NewReader(append(
		protocolLogTestFrame(1, 1, 3, 2, 0, 7),
		protocolLogTestFrame(2, 0xff, pdu...)...,
	))
	values, err := rc.readOriginalRegister(id, 1, "HOLDING_REGISTER", 0, 125)
	if err != nil || len(values) != 125 || values[0] != 41 || c.closes.Load() != 0 {
		t.Fatalf("current reply was rejected: values=%v closeCount=%d error=%v", values, c.closes.Load(), err)
	}
}

type lateRecordingConn struct {
	protocolLogTestConn
	requests  [][]byte
	deadlines []time.Time
}

func (c *lateRecordingConn) Write(p []byte) (int, error) {
	c.requests = append(c.requests, append([]byte(nil), p...))
	return c.protocolLogTestConn.Write(p)
}

func (c *lateRecordingConn) SetDeadline(deadline time.Time) error {
	c.deadlines = append(c.deadlines, deadline)
	return nil
}

func lateTimedOutRead(t *testing.T, rc *reverseConnector, id string) {
	t.Helper()
	if err := recoveryRead(rc, id); !errors.Is(err, os.ErrDeadlineExceeded) {
		t.Fatal("expected an actual zero-byte response timeout", err)
	}
}

func testReverseLateOwnRequestValidation(t *testing.T) {
	for _, exception := range []bool{false, true} {
		name := "different-function-and-size"
		if exception {
			name = "late-exception"
		}
		t.Run(name, func(t *testing.T) {
			raw := &lateRecordingConn{protocolLogTestConn: protocolLogTestConn{reader: recoveryTimeoutReader{}}}
			rc, s, c, id := recoveryFixture(t, raw)
			// Previous request: input registers, 3 registers. Current request:
			// holding registers, 1 register. Validate each against its own spec.
			if _, err := rc.readOriginalRegister(id, 7, "INPUT_REGISTER", 90, 3); !errors.Is(err, os.ErrDeadlineExceeded) {
				t.Fatal(err)
			}
			old := protocolLogTestFrame(1, 7, 4, 6, 0, 1, 0, 2, 0, 3)
			if exception {
				old = protocolLogTestFrame(1, 7, 0x84, 2)
			}
			raw.reader = iotest.OneByteReader(bytes.NewReader(append(old, protocolLogTestFrame(2, 1, 3, 2, 0, 7)...)))
			values, err := rc.readOriginalRegister(id, 1, "HOLDING_REGISTER", 0, 1)
			if err != nil || len(values) != 1 || values[0] != 7 || s.closed.Load() || c.closes.Load() != 0 {
				t.Fatal("valid late response interfered with current request", values, err)
			}
			if len(s.expired) != 0 || len(raw.deadlines) != 2 {
				t.Fatal("late response retained history or reset the current deadline")
			}
		})
	}
}

func testReverseLateInvalidFrames(t *testing.T) {
	good := protocolLogTestFrame(1, 1, 3, 2, 0, 7)
	badProtocol := append([]byte(nil), good...)
	badProtocol[2] = 1
	oversized := append([]byte(nil), good...)
	binary.BigEndian.PutUint16(oversized[4:6], 65535)
	for _, tc := range []struct {
		name   string
		reader io.Reader
	}{
		{"unknown-transaction", bytes.NewReader(protocolLogTestFrame(99, 1, 3, 2, 0, 7))},
		{"wrong-unit", bytes.NewReader(protocolLogTestFrame(1, 2, 3, 2, 0, 7))},
		{"wrong-function", bytes.NewReader(protocolLogTestFrame(1, 1, 4, 2, 0, 7))},
		{"protocol-id", bytes.NewReader(badProtocol)},
		{"oversized-length", bytes.NewReader(oversized)},
		{"invalid-length", bytes.NewReader(protocolLogTestFrame(1, 1))},
		{"missing-data", bytes.NewReader(protocolLogTestFrame(1, 1, 3))},
		{"bad-byte-count", bytes.NewReader(protocolLogTestFrame(1, 1, 3, 1, 7))},
		{"extra-data", bytes.NewReader(protocolLogTestFrame(1, 1, 3, 2, 0, 7, 8))},
		{"short-exception", bytes.NewReader(protocolLogTestFrame(1, 1, 0x83))},
		{"long-exception", bytes.NewReader(protocolLogTestFrame(1, 1, 0x83, 2, 3))},
		{"partial-header", io.MultiReader(bytes.NewReader(good[:3]), recoveryTimeoutReader{})},
		{"partial-pdu", io.MultiReader(bytes.NewReader(good[:8]), recoveryTimeoutReader{})},
		{"duplicate-old-response", bytes.NewReader(append(append([]byte(nil), good...), good...))},
	} {
		t.Run(tc.name, func(t *testing.T) {
			raw := &protocolLogTestConn{reader: recoveryTimeoutReader{}}
			rc, s, c, id := recoveryFixture(t, raw)
			lateTimedOutRead(t, rc, id)
			raw.reader = tc.reader
			if err := recoveryRead(rc, id); err == nil {
				t.Fatal("invalid response accepted")
			}
			assertRecoveryClosed(t, rc, s, c, id)
		})
	}
}

func testReverseLateBounds(t *testing.T) {
	for _, count := range []int{reverseLateResponseLimit, reverseLateResponseLimit + 1} {
		name := "at-discard-limit"
		if count > reverseLateResponseLimit {
			name = "over-discard-limit"
		}
		t.Run(name, func(t *testing.T) {
			raw := &protocolLogTestConn{reader: recoveryTimeoutReader{}}
			rc, s, c, id := recoveryFixture(t, raw)
			for i := 0; i < count; i++ {
				lateTimedOutRead(t, rc, id)
			}
			var frames []byte
			// Responses may arrive out of transaction order.
			for txn := count; txn > 0; txn-- {
				frames = append(frames, protocolLogTestFrame(uint16(txn), 1, 3, 2, 0, byte(txn))...)
			}
			frames = append(frames, protocolLogTestFrame(uint16(count+1), 1, 3, 2, 0, 77)...)
			raw.reader = bytes.NewReader(frames)
			values, err := rc.readOriginalRegister(id, 1, "HOLDING_REGISTER", 0, 1)
			if count <= reverseLateResponseLimit {
				if err != nil || len(values) != 1 || values[0] != 77 || c.closes.Load() != 0 {
					t.Fatal("discard limit rejected valid current response", values, err)
				}
			} else {
				if err == nil || !strings.Contains(err.Error(), "discard limit") {
					t.Fatal("missing bounded-discard failure", err)
				}
				assertRecoveryClosed(t, rc, s, c, id)
			}
		})
	}
	t.Run("history-eviction", func(t *testing.T) {
		raw := &protocolLogTestConn{reader: recoveryTimeoutReader{}}
		rc, s, c, id := recoveryFixture(t, raw)
		for i := 0; i < reverseExpiredRequestLimit+1; i++ {
			lateTimedOutRead(t, rc, id)
			if len(s.expired) > reverseExpiredRequestLimit {
				t.Fatal("unbounded expired-request history")
			}
		}
		raw.reader = bytes.NewReader(protocolLogTestFrame(1, 1, 3, 2, 0, 7))
		if err := recoveryRead(rc, id); err == nil || !strings.Contains(err.Error(), "txnId mismatch") {
			t.Fatal("evicted transaction was guessed to be valid", err)
		}
		assertRecoveryClosed(t, rc, s, c, id)
	})
}

func testReverseLateDeadline(t *testing.T) {
	server, peer := net.Pipe()
	defer peer.Close()
	rc, s, c, id := recoveryFixture(t, server)
	s.timeout = 80 * time.Millisecond
	done := make(chan error, 1)
	go func() {
		for i := 0; i < 2; i++ {
			if _, err := io.ReadFull(peer, make([]byte, 12)); err != nil {
				done <- err
				return
			}
		}
		_, err := peer.Write(protocolLogTestFrame(1, 1, 3, 2, 0, 7))
		done <- err
		// Deliberately never answer transaction 2; its original deadline wins.
	}()
	lateTimedOutRead(t, rc, id)
	lateTimedOutRead(t, rc, id)
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if c.closes.Load() != 0 || len(s.expired) != 1 || s.expired[0].txnID != 2 {
		t.Fatal("late-only traffic lost frame alignment or the current timeout")
	}
	if failures, _ := readRecoveryHealth(s); failures != 2 {
		t.Fatal("late-only traffic reset communication health", failures)
	}
}

func testReverseLateWriteOutcome(t *testing.T) {
	for _, respond := range []bool{false, true} {
		name := "new-write-still-times-out"
		if respond {
			name = "new-write-has-own-ack"
		}
		t.Run(name, func(t *testing.T) {
			raw := &lateRecordingConn{protocolLogTestConn: protocolLogTestConn{reader: recoveryTimeoutReader{}}}
			rc, _, c, id := recoveryFixture(t, raw)
			write := func(value uint16) error {
				return rc.Send(command{Mode: plugin.WriteMode, Value: []*writeValue{{DeviceId: id, unitID: 1, Address: 100, RegisterType: HoldingRegister, Value: []uint16{value}}}})
			}
			if err := write(7); !errors.Is(err, os.ErrDeadlineExceeded) {
				t.Fatal("first write timeout was hidden", err)
			}
			old := protocolLogTestFrame(1, 1, 6, 0, 100, 0, 7)
			if respond {
				raw.reader = bytes.NewReader(append(old, protocolLogTestFrame(2, 1, 6, 0, 100, 0, 8)...))
			} else {
				raw.reader = io.MultiReader(bytes.NewReader(old), recoveryTimeoutReader{})
			}
			err := write(8)
			if (respond && err != nil) || (!respond && !errors.Is(err, os.ErrDeadlineExceeded)) {
				t.Fatal("late acknowledgement changed another write's outcome", err)
			}
			if len(raw.requests) != 2 || raw.requests[0][11] != 7 || raw.requests[1][11] != 8 || c.closes.Load() != 0 {
				t.Fatal("write was replayed or healthy session retired", raw.requests)
			}
		})
	}
	t.Run("invalid-write-echo", func(t *testing.T) {
		raw := &protocolLogTestConn{reader: recoveryTimeoutReader{}}
		rc, s, c, id := recoveryFixture(t, raw)
		err := rc.Send(command{Mode: plugin.WriteMode, Value: []*writeValue{{DeviceId: id, unitID: 1, Address: 100, RegisterType: HoldingRegister, Value: []uint16{7}}}})
		if !errors.Is(err, os.ErrDeadlineExceeded) {
			t.Fatal(err)
		}
		raw.reader = bytes.NewReader(protocolLogTestFrame(1, 1, 6, 0, 101, 0, 7))
		if err := recoveryRead(rc, id); err == nil {
			t.Fatal("bad late write echo was accepted")
		}
		assertRecoveryClosed(t, rc, s, c, id)
	})
}

func testReverseLateWrapAndIsolation(t *testing.T) {
	t.Run("uint16-wrap", func(t *testing.T) {
		raw := &protocolLogTestConn{reader: recoveryTimeoutReader{}}
		rc, s, c, id := recoveryFixture(t, raw)
		s.lastTxnId = 65534
		lateTimedOutRead(t, rc, id)
		raw.reader = bytes.NewReader(append(protocolLogTestFrame(65535, 1, 3, 2, 0, 7), protocolLogTestFrame(0, 1, 3, 2, 0, 8)...))
		values, err := rc.readOriginalRegister(id, 1, "HOLDING_REGISTER", 0, 1)
		if err != nil || len(values) != 1 || values[0] != 8 || c.closes.Load() != 0 {
			t.Fatal("wrap-around mistook late response for current response", values, err)
		}
	})
	t.Run("expired-record-does-not-break-reuse", func(t *testing.T) {
		raw := &lateRecordingConn{protocolLogTestConn: protocolLogTestConn{reader: recoveryTimeoutReader{}}}
		rc, s, c, id := recoveryFixture(t, raw)
		timedOutTxnID := uint16(65534)
		s.lastTxnId = timedOutTxnID - 1
		lateTimedOutRead(t, rc, id)
		// Skip intervening successful requests to the expiry boundary.
		atExpiry := timedOutTxnID + reverseExpiredRequestMaxAge
		s.lastTxnId = atExpiry - 1
		raw.reader = bytes.NewReader(protocolLogTestFrame(atExpiry, 1, 3, 2, 0, 7))
		if err := recoveryRead(rc, id); err != nil || len(s.expired) != 0 {
			t.Fatalf("old timeout record did not expire: records=%v error=%v", s.expired, err)
		}
		s.lastTxnId = timedOutTxnID - 1
		raw.reader = bytes.NewReader(protocolLogTestFrame(timedOutTxnID, 1, 3, 2, 0, 8))
		if err := recoveryRead(rc, id); err != nil || len(raw.requests) != 3 || c.closes.Load() != 0 {
			t.Fatalf("reused transaction ID interrupted the session: requests=%d closeCount=%d error=%v", len(raw.requests), c.closes.Load(), err)
		}
	})
	t.Run("history-is-session-local", func(t *testing.T) {
		raw := &protocolLogTestConn{reader: recoveryTimeoutReader{}}
		rc, _, _, id := recoveryFixture(t, raw)
		lateTimedOutRead(t, rc, id)
		fresh := &protocolLogTestConn{reader: bytes.NewReader(protocolLogTestFrame(1, 1, 3, 2, 0, 7))}
		replacement := &reverseSession{conn: fresh, timeout: time.Second, lastTxnId: 1}
		if !rc.registerSession(id, replacement) {
			t.Fatal("replacement failed")
		}
		if err := recoveryRead(rc, id); err == nil || !replacement.closed.Load() {
			t.Fatal("new session inherited old session's expired transactions", err)
		}
	})
}

func testReverseLateDoesNotResetFailures(t *testing.T) {
	raw := &protocolLogTestConn{reader: recoveryTimeoutReader{}}
	rc, s, c, id := recoveryFixture(t, raw)
	lateTimedOutRead(t, rc, id)
	lateTimedOutRead(t, rc, id)
	ageRecoverySession(s, 61*time.Second)
	raw.reader = io.MultiReader(bytes.NewReader(protocolLogTestFrame(1, 1, 3, 2, 0, 7)), recoveryTimeoutReader{})
	lateTimedOutRead(t, rc, id)
	assertRecoveryClosed(t, rc, s, c, id)
}

func testReverseLateConcurrentRequests(t *testing.T) {
	server, peer := net.Pipe()
	defer peer.Close()
	rc, s, _, id := recoveryFixture(t, server)
	s.timeout = 80 * time.Millisecond
	const workers = 8
	done := make(chan error, 1)
	go func() {
		if _, err := io.ReadFull(peer, make([]byte, 12)); err != nil {
			done <- err
			return
		}
		for i := 0; i < workers; i++ {
			req := make([]byte, 12)
			if _, err := io.ReadFull(peer, req); err != nil {
				done <- err
				return
			}
			var frames []byte
			if i == 0 {
				frames = protocolLogTestFrame(1, 1, 3, 2, 0, 99)
			}
			frames = append(frames, protocolLogTestFrame(binary.BigEndian.Uint16(req[:2]), 1, 3, 2, req[8], req[9])...)
			if _, err := peer.Write(frames); err != nil {
				done <- err
				return
			}
		}
		done <- nil
	}()
	lateTimedOutRead(t, rc, id)
	s.timeout = time.Second
	var wg sync.WaitGroup
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func(address uint16) {
			defer wg.Done()
			values, err := rc.readOriginalRegister(id, 1, "HOLDING_REGISTER", address, 1)
			if err != nil || len(values) != 1 || values[0] != address {
				t.Errorf("concurrent response crossed requests: address=%d values=%v error=%v", address, values, err)
			}
		}(uint16(i))
	}
	wg.Wait()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
}
