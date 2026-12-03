package internal

import (
	"bytes"
	"errors"
	"io"
	"net"
	"os"
	"os/exec"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/orglibs/driver-box/v2/driverbox"
	"github.com/orglibs/driver-box/v2/driverbox/plugin"
	"github.com/orglibs/driver-box/v2/pkg/config"
)

// Isolate Shadow timers and asynchronous online/offline events from tests that
// temporarily replace driver-box's global logger. No ports or devices are used.
func TestReverseSessionRecovery(t *testing.T) {
	if os.Getenv("DRIVERBOX_SESSION_RECOVERY_CHILD") != "1" {
		cmd := exec.Command(os.Args[0], "-test.run=^TestReverseSessionRecovery$", "-test.timeout=30s", "-test.v")
		cmd.Env = append(os.Environ(), "DRIVERBOX_SESSION_RECOVERY_CHILD=1")
		cmd.Dir = t.TempDir()
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("recovery suite: %v\n%s", err, out)
		}
		return
	}
	t.Run("all-IO-paths", testReverseRecoveryTimeoutsAcrossAllIOPaths)
	t.Run("window-and-response-reset", testReverseRecoveryTimeoutWindowAndResponseReset)
	t.Run("broken-streams", testReverseRecoveryClosesBrokenStreams)
	t.Run("collector-and-reconnect", testReverseRecoveryCollectorKeepsOtherDeviceAndAllowsReconnect)
	t.Run("replacement-race", testReverseRecoveryOldFailureDoesNotRetireReplacement)
}

type recoveryTimeoutReader struct{}

func (recoveryTimeoutReader) Read([]byte) (int, error) {
	return 0, &net.OpError{Op: "read", Net: "tcp", Err: os.ErrDeadlineExceeded}
}

type recoveryCountConn struct {
	net.Conn
	closes atomic.Int32
}

func (c *recoveryCountConn) Close() error {
	c.closes.Add(1)
	return c.Conn.Close()
}

func recoveryFixture(t *testing.T, raw net.Conn) (*reverseConnector, *reverseSession, *recoveryCountConn, string) {
	t.Helper()
	id := t.Name()
	driverbox.Shadow().AddDevice(id, "recovery")
	c := &recoveryCountConn{Conn: raw}
	s := &reverseSession{conn: c, timeout: time.Second}
	rc := &reverseConnector{
		config:         &ConnectionConfig{Timeout: 1000, ScanInterval: "1ms", Identify: &IdentifyConfig{Mode: identifyModeSingleDevice}},
		deviceSessions: map[string]*reverseSession{}, connDevices: map[net.Conn]string{}, pendingConns: map[net.Conn]struct{}{},
		devicesMeta: map[string]config.Device{id: {ID: id}},
	}
	rc.config.ConnectionKey = "recovery"
	if !rc.registerSession(id, s) {
		t.Fatal("initial bind failed")
	}
	t.Cleanup(func() { rc.Close(); _ = driverbox.Shadow().DeleteDevice(id) })
	return rc, s, c, id
}

func ageRecoverySession(s *reverseSession, age time.Duration) {
	s.healthMu.Lock()
	s.lastResponseTime = time.Now().Add(-age)
	s.healthMu.Unlock()
}

func readRecoveryHealth(s *reverseSession) (consecutiveTimeouts int, lastResponseTime time.Time) {
	s.healthMu.Lock()
	defer s.healthMu.Unlock()
	return s.consecutiveTimeouts, s.lastResponseTime
}

func recoveryRead(rc *reverseConnector, id string) error {
	return rc.Send(command{Mode: plugin.ReadMode, Value: reverseReadRequest{
		deviceID: id, groups: []*pointGroup{{UnitID: 1, RegisterType: HoldingRegister, Quantity: 1}},
	}})
}

func assertRecoveryClosed(t *testing.T, rc *reverseConnector, s *reverseSession, c *recoveryCountConn, id string) {
	t.Helper()
	if _, ok := rc.getSession(id); ok || !s.closed.Load() || c.closes.Load() != 1 || rc.closed.Load() {
		t.Fatal("failed to retire only the affected session")
	}
	state, ok := driverbox.Shadow().GetDevice(id)
	if !ok || state.Online {
		t.Fatal("retired device did not go offline")
	}
	rc.mutex.RLock()
	_, indexed := rc.connDevices[s.conn]
	rc.mutex.RUnlock()
	if indexed {
		t.Fatal("retired socket remains indexed")
	}
}

func testReverseRecoveryTimeoutsAcrossAllIOPaths(t *testing.T) {
	for _, path := range []string{"readback", "read-modify-write", "write"} {
		t.Run(path, func(t *testing.T) {
			raw := &protocolLogTestConn{reader: recoveryTimeoutReader{}}
			if path == "write" {
				raw.writeErr = &net.OpError{Op: "write", Net: "tcp", Err: os.ErrDeadlineExceeded}
			}
			rc, s, c, id := recoveryFixture(t, raw)
			ageRecoverySession(s, 61*time.Second)
			for i := 0; i < 3; i++ {
				var err error
				switch path {
				case "readback":
					err = recoveryRead(rc, id)
				case "read-modify-write":
					_, err = rc.readOriginalRegister(id, 1, "HOLDING_REGISTER", 0, 1)
				case "write":
					err = rc.Send(command{Mode: plugin.WriteMode, Value: []*writeValue{{DeviceId: id, unitID: 1, RegisterType: HoldingRegister, Value: []uint16{1}}}})
				}
				if !errors.Is(err, os.ErrDeadlineExceeded) {
					t.Fatal("timeout cause changed", err)
				}
				if i < 2 && (s.closed.Load() || c.closes.Load() != 0) {
					t.Fatal("retired before three timeouts")
				}
			}
			assertRecoveryClosed(t, rc, s, c, id)
		})
	}
}

func testReverseRecoveryTimeoutWindowAndResponseReset(t *testing.T) {
	for _, response := range []string{"success", "exception"} {
		t.Run(response, func(t *testing.T) {
			raw := &protocolLogTestConn{reader: recoveryTimeoutReader{}}
			rc, s, c, id := recoveryFixture(t, raw)
			ageRecoverySession(s, 59*time.Second)
			for i := 0; i < 3; i++ {
				if recoveryRead(rc, id) == nil || s.closed.Load() {
					t.Fatal("three transient timeouts must not bypass the time window")
				}
			}
			frame := protocolLogTestFrame(4, 1, 3, 2, 0, 7)
			if response == "exception" {
				frame = protocolLogTestFrame(4, 1, 0x83, 2)
			}
			raw.reader = bytes.NewReader(frame)
			ageRecoverySession(s, 61*time.Second)
			err := recoveryRead(rc, id)
			if response == "exception" && (err == nil || err.Error() != "modbus exception: 0x02") {
				t.Fatal("exception no longer returned to caller", err)
			}
			if response == "success" && err != nil {
				t.Fatal(err)
			}
			timeouts, lastResponseTime := readRecoveryHealth(s)
			if c.closes.Load() != 0 || timeouts != 0 || time.Since(lastResponseTime) > time.Second {
				t.Fatal("valid response did not reset connection health")
			}
			raw.reader = recoveryTimeoutReader{}
			if recoveryRead(rc, id) == nil || s.closed.Load() {
				t.Fatal("recovered session was not reusable")
			}
		})
	}
}

func testReverseRecoveryClosesBrokenStreams(t *testing.T) {
	badProtocol := protocolLogTestFrame(1, 1, 3, 2, 0, 7)
	badProtocol[2] = 1
	for _, tc := range []struct {
		name   string
		reader io.Reader
	}{
		{"late-transaction", bytes.NewReader(protocolLogTestFrame(99, 1, 3, 2, 0, 7))},
		{"protocol-id", bytes.NewReader(badProtocol)},
		{"length", bytes.NewReader(protocolLogTestFrame(1, 1))},
		{"function", bytes.NewReader(protocolLogTestFrame(1, 1, 4, 2, 0, 7))},
		{"byte-count", bytes.NewReader(protocolLogTestFrame(1, 1, 3, 1, 7))},
		{"empty-data", bytes.NewReader(protocolLogTestFrame(1, 1, 3))},
		{"short-exception", bytes.NewReader(protocolLogTestFrame(1, 1, 0x83))},
		{"long-exception", bytes.NewReader(protocolLogTestFrame(1, 1, 0x83, 2, 0))},
		{"partial-header-timeout", io.MultiReader(bytes.NewReader([]byte{0, 1, 0}), recoveryTimeoutReader{})},
		{"partial-pdu-timeout", io.MultiReader(bytes.NewReader(protocolLogTestFrame(1, 1, 3, 2, 0, 7)[:8]), recoveryTimeoutReader{})},
		{"eof", bytes.NewReader(nil)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rc, s, c, id := recoveryFixture(t, &protocolLogTestConn{reader: tc.reader})
			if err := recoveryRead(rc, id); err == nil {
				t.Fatal("broken stream was accepted")
			}
			assertRecoveryClosed(t, rc, s, c, id)
			if err := recoveryRead(rc, id); err == nil || !strings.Contains(err.Error(), "not connected") {
				t.Fatal("next request reused a poisoned stream", err)
			}
		})
	}
	t.Run("short-write", func(t *testing.T) {
		rc, s, c, id := recoveryFixture(t, &protocolLogTestConn{shortWrite: true})
		if err := recoveryRead(rc, id); !errors.Is(err, io.ErrShortWrite) {
			t.Fatal(err)
		}
		assertRecoveryClosed(t, rc, s, c, id)
	})
}

func testReverseRecoveryCollectorKeepsOtherDeviceAndAllowsReconnect(t *testing.T) {
	rc, s, c, id := recoveryFixture(t, &protocolLogTestConn{reader: recoveryTimeoutReader{}})
	other := id + "-healthy"
	driverbox.Shadow().AddDevice(other, "recovery")
	t.Cleanup(func() { _ = driverbox.Shadow().DeleteDevice(other) })
	otherRaw := &protocolLogTestConn{reader: bytes.NewReader(append(
		protocolLogTestFrame(1, 1, 3, 2, 0, 7), protocolLogTestFrame(2, 1, 3, 2, 0, 8)...))}
	otherSession := &reverseSession{conn: otherRaw, timeout: time.Second}
	rc.registerSession(other, otherSession)
	rc.devicePointGroups = map[string][]*pointGroup{
		id:    {{UnitID: 1, RegisterType: HoldingRegister, Quantity: 1, Duration: time.Millisecond}},
		other: {{UnitID: 1, RegisterType: HoldingRegister, Quantity: 1, Duration: time.Hour}},
	}
	ageRecoverySession(s, 61*time.Second)
	var err error
	rc.collectTask, err = rc.initCollectTask()
	if err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(time.Second)
	for c.closes.Load() == 0 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	assertRecoveryClosed(t, rc, s, c, id)
	values, err := rc.readOriginalRegister(other, 1, "HOLDING_REGISTER", 0, 1)
	if err != nil || len(values) != 1 || values[0] != 8 || otherSession.closed.Load() {
		t.Fatal("one device recovery disrupted another device", values, err)
	}
	rc.collectTask.Disable()
	rc.mutex.Lock()
	delete(rc.devicePointGroups, id)
	rc.mutex.Unlock()
	fresh := &protocolLogTestConn{reader: bytes.NewReader(protocolLogTestFrame(1, 1, 3, 2, 0, 9))}
	if !rc.trackPendingConn(fresh) {
		t.Fatal("listener rejected replacement")
	}
	rc.handleIncomingConn(fresh)
	newSession, ok := rc.getSession(id)
	if !ok || newSession == s || recoveryRead(rc, id) != nil {
		t.Fatal("replacement could not collect without a gateway restart")
	}
	if timeouts, _ := readRecoveryHealth(newSession); timeouts != 0 {
		t.Fatalf("replacement recorded %d timeouts after successful collection", timeouts)
	}
}

func testReverseRecoveryOldFailureDoesNotRetireReplacement(t *testing.T) {
	server, peer := net.Pipe()
	rc, old, oldConn, id := recoveryFixture(t, server)
	defer peer.Close()
	shadow := driverbox.Shadow()
	if err := shadow.SetDevicePoint(id, "sample", 7); err != nil {
		t.Fatal(err)
	}
	if err := shadow.MayBeOffline(id); err != nil {
		t.Fatal(err)
	}
	before, ok := shadow.GetDevice(id)
	if !ok || !before.Online || before.DisconnectTimes != 1 {
		t.Fatal("old session must still be online with a recorded failure", before)
	}
	readRequest := make(chan struct{})
	go func() {
		_, _ = io.ReadFull(peer, make([]byte, 12))
		close(readRequest)
	}()
	done := make(chan error, 1)
	go func() { done <- recoveryRead(rc, id) }()
	select {
	case <-readRequest:
	case <-time.After(time.Second):
		t.Fatal("request not started")
	}
	fresh := &protocolLogTestConn{reader: bytes.NewReader(protocolLogTestFrame(1, 1, 3, 2, 0, 9))}
	rc.trackPendingConn(fresh)
	rc.handleIncomingConn(fresh)
	select {
	case err := <-done:
		if err == nil {
			t.Fatal("old blocked request unexpectedly succeeded")
		}
	case <-time.After(time.Second):
		t.Fatal("old socket close did not release I/O")
	}
	rc.updateCollectStatus(id, old, false)
	current, ok := rc.getSession(id)
	state, _ := shadow.GetDevice(id)
	if state.DisconnectTimes != 0 || !state.UpdatedAt.Equal(before.UpdatedAt) {
		t.Fatal("replacement must reset failures and retain the old sample timestamp", state)
	}
	if !ok || current == old || !state.Online || oldConn.closes.Load() != 1 || recoveryRead(rc, id) != nil {
		t.Fatal("delayed old-session failure affected the replacement")
	}
}

func TestReverseSessionRetirementLogging(t *testing.T) {
	const warning = "modbus reverse session unusable, closing"
	const deviceID = "retirement-log-test"
	for _, tt := range []struct {
		name string
		conn net.Conn
	}{
		{name: "missing connection"},
		{name: "missing remote address", conn: &remoteAddrConn{Conn: &protocolLogTestConn{reader: bytes.NewReader(nil)}}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			logs := observeReverseProtocol(t)
			session := &reverseSession{conn: tt.conn, timeout: time.Second}
			rc := &reverseConnector{
				config:         &ConnectionConfig{},
				deviceSessions: map[string]*reverseSession{deviceID: session},
				connDevices:    map[net.Conn]string{tt.conn: deviceID},
			}
			if err := recoveryRead(rc, deviceID); err == nil || !session.closed.Load() {
				t.Fatalf("failed session was not retired: %v", err)
			}
			if len(rc.deviceSessions) != 0 || len(rc.connDevices) != 0 {
				t.Fatal("retired session remains indexed")
			}
			entries := logs.FilterMessage(warning).All()
			if len(entries) != 1 || entries[0].ContextMap()["remoteAddr"] != "" || entries[0].ContextMap()["reason"] != "transport-or-protocol-error" {
				t.Fatalf("unexpected retirement warning: %+v", entries)
			}
		})
	}
	t.Run("replacement installed before close", func(t *testing.T) {
		logs := observeReverseProtocol(t)
		old := &reverseSession{conn: &protocolLogTestConn{reader: bytes.NewReader(nil)}, timeout: time.Second}
		defer old.Close()
		current := &reverseSession{conn: &protocolLogTestConn{}}
		defer current.Close()
		rc := &reverseConnector{
			config:         &ConnectionConfig{},
			deviceSessions: map[string]*reverseSession{deviceID: current},
			connDevices:    map[net.Conn]string{current.conn: deviceID},
		}
		err := rc.withSession(deviceID, old, func() error {
			_, err := old.readRegisters(1, 3, 0, 1)
			return err
		})
		if !errors.Is(err, io.EOF) || logs.FilterMessage(warning).Len() != 0 {
			t.Fatalf("old request result: err=%v warnings=%v", err, logs.FilterMessage(warning).All())
		}
		if session, ok := rc.getSession(deviceID); !ok || session != current {
			t.Fatal("old request affected the replacement")
		}
	})
}
