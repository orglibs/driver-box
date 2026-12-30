package internal

import (
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/orglibs/driver-box/v2/driverbox"
	"github.com/orglibs/driver-box/v2/driverbox/plugin"
	"github.com/orglibs/driver-box/v2/internal/logger"
	"github.com/simonvetter/modbus"
	"go.uber.org/zap"
	"go.uber.org/zap/zaptest/observer"
)

func logTestConnector(t *testing.T, mode string) (*connector, *observer.ObservedLogs) {
	t.Helper()
	core, logs := observer.New(zap.InfoLevel)
	previous := logger.Logger
	logger.Logger = zap.New(core)
	t.Cleanup(func() { logger.Logger = previous })
	client, err := modbus.NewClient(&modbus.ClientConfiguration{
		URL: "tcp://[invalid", Logger: log.New(io.Discard, "", 0),
	})
	if err != nil {
		t.Fatal(err)
	}
	return &connector{
		config: &ConnectionConfig{
			BaseConnection: plugin.BaseConnection{ConnectionKey: "pcs-link"},
			Mode:           mode, Address: "192.0.2.10:502",
			ServerTLS: "PRIVATE-CERTIFICATE", ClientTLS: "PRIVATE-CA",
		},
		client: client, keepAlive: true,
	}, logs
}

func assertConnectionLog(t *testing.T, logs *observer.ObservedLogs, message, mode string, extra map[string]string) {
	t.Helper()
	entries := logs.FilterMessage(message).All()
	if len(entries) != 1 {
		t.Fatalf("expected one %q log, got %v", message, logs.All())
	}
	fields := entries[0].ContextMap()
	want := map[string]string{
		"connectionKey": "pcs-link", "mode": mode, "connectionAddress": "192.0.2.10:502",
	}
	for key, value := range extra {
		want[key] = value
	}
	for key, value := range want {
		if fmt.Sprint(fields[key]) != value {
			t.Errorf("field %s = %v, want %s", key, fields[key], value)
		}
	}
	if len(fields) != len(want) {
		t.Errorf("unexpected fields: %v", fields)
	}
	for _, secret := range []string{"PRIVATE-CERTIFICATE", "PRIVATE-CA"} {
		if strings.Contains(fmt.Sprint(fields), secret) {
			t.Errorf("log exposed connection credentials: %s", secret)
		}
	}
}

func TestConnectorErrorLogConnectionContext(t *testing.T) {
	for _, mode := range []string{"tcp", "rtu", "rtuovertcp"} {
		t.Run(mode, func(t *testing.T) {
			c, logs := logTestConnector(t, mode)
			c.mutex.Lock()
			c.closeModbusClient(modbus.ErrProtocolError)
			assertConnectionLog(t, logs, "modbus client error, will close it", mode,
				map[string]string{"error": "protocol error", "connectionAction": "close"})
			if c.keepAlive || !c.mutex.TryLock() {
				t.Fatal("error must still close connection and unlock connector")
			}
			c.mutex.Unlock()
		})
	}
}

func TestConnectorReadErrorLogRequestContext(t *testing.T) {
	c, logs := logTestConnector(t, "tcp")
	// A zero quantity fails inside the real client before network I/O.
	_, err := c.read(7, "holding_register", 123, 0)
	if err != modbus.ErrUnexpectedParameters {
		t.Fatalf("read error identity changed: %v", err)
	}
	assertConnectionLog(t, logs, "modbus request failed, connection kept", "tcp", map[string]string{
		"error": err.Error(), "connectionAction": "keep", "operation": "read", "unitID": "7",
		"registerType": "HOLDING_REGISTER", "address": "123", "quantity": "0",
	})
}

func TestConnectorOpenErrorLogConnectionContext(t *testing.T) {
	c, logs := logTestConnector(t, "tcp")
	c.keepAlive = false
	// Malformed client address fails URL parsing without opening a socket.
	err := c.openModbusClient()
	if err == nil {
		t.Fatal("expected address parsing error")
	}
	assertConnectionLog(t, logs, "open modbus client error", "tcp", map[string]string{"error": err.Error()})
	if !c.mutex.TryLock() {
		t.Fatal("failed open must still unlock connector")
	}
	c.mutex.Unlock()
}

func TestConnectorOpenLogWindow(t *testing.T) {
	core, logs := observer.New(zap.DebugLevel)
	log := zap.New(core, zap.AddStacktrace(zap.ErrorLevel))
	c := &connector{config: &ConnectionConfig{Mode: "tcp"}}
	start := time.Unix(1000, 0)
	c.logOpenResult(log, nil, start)
	c.logOpenResult(log, io.EOF, start)
	c.logOpenResult(log, io.EOF, start.Add(29*time.Second))
	if logs.Len() != 3 || logs.FilterLevelExact(zap.WarnLevel).Len() != 1 {
		t.Fatalf("expected one warning and two debug logs: %v", logs.All())
	}
	c.logOpenResult(log, io.EOF, start.Add(30*time.Second))
	c.logOpenResult(log, io.ErrUnexpectedEOF, start.Add(31*time.Second))
	c.logOpenResult(log, io.ErrUnexpectedEOF, start.Add(60*time.Second))
	warnings := logs.FilterLevelExact(zap.WarnLevel).All()
	if len(warnings) != 3 || warnings[0].Message != "open modbus client error" {
		t.Fatalf("unexpected warning cadence: %v", warnings)
	}
	summary := warnings[1].ContextMap()
	if summary["totalFailures"] != uint64(3) || summary["newFailures"] != uint64(2) || summary["failureDuration"] != 30*time.Second {
		t.Fatalf("unexpected summary: %#v", summary)
	}
	changed := warnings[2].ContextMap()
	if changed["error"] != io.ErrUnexpectedEOF.Error() || changed["newFailures"] != uint64(1) || changed["totalFailures"] != uint64(4) {
		t.Fatalf("changed cause not reported immediately: %#v", changed)
	}
	c.logOpenResult(log, nil, start.Add(61*time.Second))
	c.logOpenResult(log, nil, start.Add(62*time.Second))
	recovered := logs.FilterMessage("modbus connection recovered").All()
	if len(recovered) != 1 || recovered[0].Level != zap.InfoLevel || recovered[0].ContextMap()["totalFailures"] != uint64(5) ||
		recovered[0].ContextMap()["unreportedFailures"] != uint64(1) {
		t.Fatalf("unexpected recovery: %v", recovered)
	}
	c.logOpenResult(log, io.ErrUnexpectedEOF, start.Add(63*time.Second))
	other := &connector{config: &ConnectionConfig{Mode: "tcp"}}
	other.logOpenResult(log, io.ErrUnexpectedEOF, start.Add(63*time.Second))
	if logs.FilterMessage("open modbus client error").Len() != 3 || logs.FilterLevelExact(zap.DebugLevel).Len() != 7 {
		t.Fatalf("suppressed new outage, independent connection or debug details: %v", logs.All())
	}
}

func TestConnectorOpenFailuresSharedAcrossGroupsAndWrites(t *testing.T) {
	c, logs := logTestConnector(t, "tcp")
	client := &reuseTestClient{openError: modbus.ErrRequestTimedOut}
	c.client, c.keepAlive = client, false
	groups := []*pointGroup{
		{UnitID: 1, RegisterType: HoldingRegister, Quantity: 1},
		{UnitID: 1, RegisterType: HoldingRegister, Address: 100, Quantity: 1},
	}
	c.devices = map[uint8]*slaveDevice{1: {pointGroup: groups}}
	for i := 0; i < 10; i++ {
		c.collectOnce(c.config)
	}
	if err := c.write(&writeValue{}); err != client.openError {
		t.Fatalf("write lost original error: %v", err)
	}
	if client.opens != 21 || client.requests != 0 || groups[0].TimeOutCount != 10 || groups[1].TimeOutCount != 10 {
		t.Fatalf("attempts or timeout accounting changed: %+v, %v", client, groups)
	}
	if logs.Len() != 1 || logs.All()[0].Level != zap.WarnLevel || len(c.collectLog.failures) != 0 {
		t.Fatalf("open failures must not produce group errors: %v", logs.All())
	}
	client.openError = nil
	client.nextError = modbus.ErrIllegalDataAddress
	c.collectOnce(c.config)
	recovered := logs.FilterMessage("modbus connection recovered").All()
	if len(recovered) != 1 || recovered[0].ContextMap()["totalFailures"] != uint64(21) {
		t.Fatalf("unexpected open recovery: %v", recovered)
	}
	if logs.FilterMessage("modbus collect read failed").Len() != 1 || logs.FilterMessage("modbus request failed, connection kept").Len() != 1 {
		t.Fatalf("real request failure was suppressed: %v", logs.All())
	}
	c.collectOnce(c.config)
	if logs.FilterMessage("modbus collect read recovered").Len() != 1 || logs.FilterMessage("modbus connection recovered").Len() != 1 {
		t.Fatalf("unexpected group recovery: %v", logs.All())
	}
}

func TestConnectorSuccessfulCloseRemainsQuiet(t *testing.T) {
	for _, mode := range []string{"tcp", "rtu"} {
		t.Run(mode, func(t *testing.T) {
			c, logs := logTestConnector(t, mode)
			c.mutex.Lock()
			c.closeModbusClient(nil)
			if logs.Len() != 0 || !c.keepAlive {
				t.Fatalf("successful close behavior changed: logs=%v keepAlive=%v", logs.All(), c.keepAlive)
			}
			if !c.mutex.TryLock() {
				t.Fatal("successful close must still unlock connector")
			}
			c.mutex.Unlock()
		})
	}
}

func TestModbusLogSubscription(t *testing.T) {
	c, err := newConnector(nil, &ConnectionConfig{Mode: "tcp", Address: "127.0.0.1:502"})
	if err != nil {
		t.Fatal(err)
	}
	sub := driverbox.SubscribeLog()
	defer sub.Close()
	if _, err = c.client.ReadRegisters(0, 0, modbus.HOLDING_REGISTER); err == nil {
		t.Fatal("zero quantity accepted")
	}
	sub.Close()
	if msg := <-sub.Entries(); !strings.HasPrefix(msg, "[MODBUS] ") || !strings.Contains(msg, "[error]: quantity of registers is 0") {
		t.Fatal(msg)
	}
}

func TestConnectorRequestErrorLogWindow(t *testing.T) {
	core, logs := observer.New(zap.InfoLevel)
	log := zap.New(core)
	c := &connector{config: &ConnectionConfig{
		BaseConnection: plugin.BaseConnection{ConnectionKey: "pcs-link"},
		Mode:           "tcp", Address: "192.0.2.10:502",
	}}
	key := requestFailureKey{operation: "read", unitID: 7, registerType: "HOLDING_REGISTER", address: 123, quantity: 2}
	reqFields := []zap.Field{
		zap.String("operation", "read"),
		zap.Uint8("unitID", 7),
		zap.String("registerType", "HOLDING_REGISTER"),
		zap.Uint16("address", 123),
		zap.Uint16("quantity", 2),
	}
	start := time.Unix(2000, 0)
	c.logRequestResult(log, key, modbus.ErrIllegalDataAddress, false, start, reqFields...)
	c.logRequestResult(log, key, modbus.ErrIllegalDataAddress, false, start.Add(29*time.Second), reqFields...)
	if logs.Len() != 1 {
		t.Fatalf("expected 1 log inside window, got %d: %v", logs.Len(), logs.All())
	}
	first := logs.All()[0].ContextMap()
	if _, hasTotal := first["totalFailures"]; hasTotal {
		t.Fatalf("first failure should keep original field set: %#v", first)
	}
	c.logRequestResult(log, key, modbus.ErrIllegalDataAddress, false, start.Add(30*time.Second), reqFields...)
	if logs.Len() != 2 {
		t.Fatalf("expected summary at 30s, got %d", logs.Len())
	}
	summary := logs.All()[1].ContextMap()
	if summary["totalFailures"] != uint64(3) || summary["newFailures"] != uint64(2) || summary["failureDuration"] != 30*time.Second {
		t.Fatalf("unexpected summary: %#v", summary)
	}
	c.logRequestResult(log, key, modbus.ErrIllegalFunction, false, start.Add(31*time.Second), reqFields...)
	if logs.Len() != 3 {
		t.Fatalf("changed error not logged immediately: %d", logs.Len())
	}
	changed := logs.All()[2].ContextMap()
	if changed["totalFailures"] != uint64(4) || changed["newFailures"] != uint64(1) || changed["error"] != modbus.ErrIllegalFunction.Error() {
		t.Fatalf("unexpected changed error log: %#v", changed)
	}
	c.logRequestResult(log, key, nil, false, start.Add(32*time.Second), reqFields...)
	if logs.Len() != 3 || len(c.requestFailures) != 0 {
		t.Fatalf("success should clear silently: logs=%d remaining=%d", logs.Len(), len(c.requestFailures))
	}
	c.logRequestResult(log, key, modbus.ErrIllegalDataAddress, false, start.Add(33*time.Second), reqFields...)
	if logs.Len() != 4 {
		t.Fatalf("new outage after clear was suppressed: %d", logs.Len())
	}
	if _, hasTotal := logs.All()[3].ContextMap()["totalFailures"]; hasTotal {
		t.Fatalf("new outage should keep original field set: %#v", logs.All()[3].ContextMap())
	}
}

func TestConnectorRequestErrorCacheEviction(t *testing.T) {
	core, logs := observer.New(zap.InfoLevel)
	log := zap.New(core)
	c := &connector{config: &ConnectionConfig{
		BaseConnection: plugin.BaseConnection{ConnectionKey: "pcs-link"},
		Mode:           "tcp", Address: "192.0.2.10:502",
	}}
	start := time.Unix(2500, 0)
	for i := 0; i < maxRequestFailureCache; i++ {
		key := requestFailureKey{operation: "read", unitID: 1, registerType: "HOLDING_REGISTER", address: uint16(i), quantity: 1}
		c.logRequestResult(log, key, modbus.ErrIllegalDataAddress, false, start)
	}
	if logs.Len() != maxRequestFailureCache || len(c.requestFailures) != maxRequestFailureCache {
		t.Fatalf("unexpected initial cache fill: logs=%d cache=%d", logs.Len(), len(c.requestFailures))
	}

	// Overflow while all entries are still active (<30s): log the new request
	// directly without clearing or dropping existing active throttle states.
	overflow := requestFailureKey{operation: "read", unitID: 1, registerType: "HOLDING_REGISTER", address: 9999, quantity: 1}
	c.logRequestResult(log, overflow, modbus.ErrIllegalDataAddress, false, start.Add(10*time.Second))
	if logs.Len() != maxRequestFailureCache+1 {
		t.Fatalf("expected overflow request to be logged directly, got %d logs", logs.Len())
	}
	if len(c.requestFailures) != maxRequestFailureCache {
		t.Fatalf("active entries should not be cleared, cache=%d", len(c.requestFailures))
	}
	if _, exists := c.requestFailures[overflow]; exists {
		t.Fatal("overflow key should not be inserted while cache is full of active entries")
	}

	// Repeat an active key within 30s: it must remain throttled.
	first := requestFailureKey{operation: "read", unitID: 1, registerType: "HOLDING_REGISTER", address: 0, quantity: 1}
	c.logRequestResult(log, first, modbus.ErrIllegalDataAddress, false, start.Add(15*time.Second))
	if logs.Len() != maxRequestFailureCache+1 {
		t.Fatalf("active key lost throttling after overflow: logs=%d", logs.Len())
	}

	// After 30s, expired entries are evicted while `first` (last seen at +15s) stays,
	// and the overflow key can now be tracked.
	c.logRequestResult(log, overflow, modbus.ErrIllegalDataAddress, false, start.Add(30*time.Second))
	if len(c.requestFailures) != 2 {
		t.Fatalf("expected stale entries evicted leaving only first and overflow keys, cache=%d", len(c.requestFailures))
	}
	if _, exists := c.requestFailures[first]; !exists {
		t.Fatal("expected recently seen active key to remain tracked")
	}
	if _, exists := c.requestFailures[overflow]; !exists {
		t.Fatal("expected overflow key to be tracked after evicting stale entries")
	}
}

type stubErrorListener struct {
	calls  atomic.Int32
	onCall func(int32)
}

func (l *stubErrorListener) Accept() (net.Conn, error) {
	n := l.calls.Add(1)
	if l.onCall != nil {
		l.onCall(n)
	}
	return nil, errors.New("too many open files")
}
func (l *stubErrorListener) Close() error   { return nil }
func (l *stubErrorListener) Addr() net.Addr { return nil }

func TestReverseAcceptLoopBackoffAndThrottle(t *testing.T) {
	core, logs := observer.New(zap.InfoLevel)
	prev := logger.Logger
	logger.Logger = zap.New(core)
	t.Cleanup(func() { logger.Logger = prev })

	rc := &reverseConnector{
		config: &ConnectionConfig{Address: "127.0.0.1:0"},
	}
	ln := &stubErrorListener{}
	ln.onCall = func(n int32) {
		if n >= 3 {
			rc.closed.Store(true)
		}
	}
	rc.listener = ln

	start := time.Now()
	rc.acceptLoop()
	elapsed := time.Since(start)

	if got := ln.calls.Load(); got != 3 {
		t.Fatalf("expected 3 accept calls, got %d", got)
	}
	if elapsed < 12*time.Millisecond {
		t.Fatalf("acceptLoop did not back off: elapsed=%v", elapsed)
	}
	warns := logs.FilterMessage("modbus reverse accept error").All()
	if len(warns) != 1 {
		t.Fatalf("expected 1 throttled accept warning, got %d: %v", len(warns), warns)
	}
	if _, ok := warns[0].ContextMap()["retryDelay"]; !ok {
		t.Fatalf("missing retryDelay field: %#v", warns[0].ContextMap())
	}
}
