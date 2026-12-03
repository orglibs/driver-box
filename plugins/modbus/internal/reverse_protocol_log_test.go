package internal

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/orglibs/driver-box/v2/driverbox/plugin"
	"github.com/orglibs/driver-box/v2/internal/logger"
	"github.com/orglibs/driver-box/v2/pkg/config"
	"github.com/orglibs/driver-box/v2/pkg/convutil"
	"go.uber.org/zap"
	"go.uber.org/zap/zaptest/observer"
)

type protocolLogTestConn struct {
	reader     io.Reader
	writeErr   error
	shortWrite bool
	closed     bool
}

func (c *protocolLogTestConn) Read(p []byte) (int, error) { return c.reader.Read(p) }

func (c *protocolLogTestConn) Write(p []byte) (int, error) {
	if c.writeErr != nil {
		return 0, c.writeErr
	}
	if c.shortWrite {
		return len(p) - 1, nil
	}
	return len(p), nil
}

func (c *protocolLogTestConn) Close() error {
	c.closed = true
	return nil
}

func (c *protocolLogTestConn) LocalAddr() net.Addr              { return &net.TCPAddr{} }
func (c *protocolLogTestConn) RemoteAddr() net.Addr             { return &net.TCPAddr{} }
func (c *protocolLogTestConn) SetDeadline(time.Time) error      { return nil }
func (c *protocolLogTestConn) SetReadDeadline(time.Time) error  { return nil }
func (c *protocolLogTestConn) SetWriteDeadline(time.Time) error { return nil }

func protocolLogTestFrame(txn uint16, unit byte, pdu ...byte) []byte {
	frame := make([]byte, 7+len(pdu))
	binary.BigEndian.PutUint16(frame[:2], txn)
	binary.BigEndian.PutUint16(frame[4:6], uint16(1+len(pdu)))
	frame[6] = unit
	copy(frame[7:], pdu)
	return frame
}

func observeReverseProtocol(t *testing.T) *observer.ObservedLogs {
	t.Helper()
	core, logs := observer.New(zap.InfoLevel)
	previous := logger.Logger
	logger.Logger = zap.New(core)
	t.Cleanup(func() { logger.Logger = previous })
	return logs
}

func reverseProtocolEntries(logs *observer.ObservedLogs, direction string) []observer.LoggedEntry {
	return logs.FilterMessage("modbus reverse protocol " + direction).All()
}

func TestReverseProtocolLogConfiguration(t *testing.T) {
	for _, tt := range []struct {
		wire string
		want bool
	}{
		{wire: `{}`},
		{wire: `{"protocolLogEnabled":false}`},
		{wire: `{"protocolLogEnabled": true }`, want: true},
		{wire: `{"protocolLogEnabled":"true"}`},
		{wire: `{"protocolLogEnabled":1}`},
		{wire: `{"protocolLogEnabled":null}`},
	} {
		t.Run(tt.wire, func(t *testing.T) {
			var parsed ConnectionConfig
			if err := json.Unmarshal([]byte(tt.wire), &parsed); err != nil || parsed.ProtocolLogEnabled != tt.want {
				t.Fatalf("JSON flag = %v error=%v", parsed.ProtocolLogEnabled, err)
			}
			var fields map[string]interface{}
			if err := json.Unmarshal([]byte(tt.wire), &fields); err != nil {
				t.Fatal(err)
			}
			var runtime ConnectionConfig
			if err := convutil.Struct(fields, &runtime); err != nil || runtime.ProtocolLogEnabled != tt.want {
				t.Fatalf("runtime flag = %v error=%v", runtime.ProtocolLogEnabled, err)
			}
		})
	}
}

func TestReverseProtocolLogProbeReadAndWrite(t *testing.T) {
	logs := observeReverseProtocol(t)
	// The reverse flag is connection-local, independent of the legacy transport
	// environment variable (which can enable another connection's logging).
	t.Setenv("DRIVERBOX_MODBUS_PROTOCOL_LOG_TARGETS", "0.0.0.0:12408")
	for _, enabled := range []bool{false, true} {
		t.Run(fmt.Sprint(enabled), func(t *testing.T) {
			logs.TakeAll()
			responses := append(protocolLogTestFrame(1, 1, 3, 2, 'A', 'B'), protocolLogTestFrame(2, 1, 3, 2, 0x12, 0x34)...)
			responses = append(responses, protocolLogTestFrame(3, 1, 6, 0, 100, 0, 7)...)
			c := &protocolLogTestConn{reader: bytes.NewReader(responses)}
			cf := &ConnectionConfig{ProtocolLogEnabled: enabled, Address: "0.0.0.0:12408", Timeout: 1000,
				Identify: &IdentifyConfig{Mode: identifyModeModbusRegister, UnitID: 1, StartAddress: 27, Quantity: 1, Format: "ascii"}}
			cf.ConnectionKey = "pile"
			rc := &reverseConnector{config: cf, pendingConns: map[net.Conn]struct{}{c: {}},
				deviceSessions: map[string]*reverseSession{}, connDevices: map[net.Conn]string{},
				devicesMeta: map[string]config.Device{"A": {ID: "A", Properties: map[string]string{"identifyValue": "AB"}}}}
			rc.handleIncomingConn(c)
			s, ok := rc.getSession("A")
			if !ok || len(rc.pendingConns) != 0 {
				t.Fatal("logging prevented identity binding or pending cleanup")
			}
			defer s.Close()
			if !enabled && s.conn != c {
				t.Fatal("disabled logging wrapped the transport")
			}
			v, err := s.readRegisters(1, 3, 100, 1)
			if err != nil || len(v) != 1 || v[0] != 0x1234 {
				t.Fatalf("read changed: %v %v", v, err)
			}
			if err := rc.Send(command{Mode: plugin.WriteMode, Value: []*writeValue{{DeviceId: "A", unitID: 1, Address: 100, RegisterType: HoldingRegister, Value: []uint16{7}}}}); err != nil {
				t.Fatal(err)
			}
			tx, rx := reverseProtocolEntries(logs, "tx"), reverseProtocolEntries(logs, "rx")
			if !enabled {
				if len(tx)+len(rx) != 0 {
					t.Fatal("disabled connection emitted protocol data")
				}
				return
			}
			if len(tx) != 3 || len(rx) != 6 { // Each response: MBAP header + PDU.
				t.Fatalf("probe/read/write logs missing: tx=%d rx=%d", len(tx), len(rx))
			}
			for i, want := range []string{"00 01 00 00 00 06 01 03 00 1B 00 01", "00 02 00 00 00 06 01 03 00 64 00 01", "00 03 00 00 00 06 01 06 00 64 00 07"} {
				fields := tx[i].ContextMap()
				if fields["data"] != want || fields["bytes"] != int64(12) || fields["connectionKey"] != "pile" || fields["remoteAddr"] != ":0" {
					t.Fatalf("TX is not the actual request: %+v", fields)
				}
			}
			if rx[1].ContextMap()["data"] != "03 02 41 42" {
				t.Fatal("identity response bytes were reconstructed or lost")
			}
		})
	}
}

func TestReverseProtocolLogOtherIdentityModes(t *testing.T) {
	logs := observeReverseProtocol(t)
	for _, mode := range []string{identifyModeSourceIP, identifyModeSingleDevice} {
		t.Run(mode, func(t *testing.T) {
			logs.TakeAll()
			underlying := &protocolLogTestConn{reader: bytes.NewReader(protocolLogTestFrame(1, 1, 3, 2, 0, 7))}
			c := remoteAddrConn{Conn: underlying, remoteAddr: &net.TCPAddr{IP: net.ParseIP("10.0.19.65"), Port: 7542}}
			rc := &reverseConnector{config: &ConnectionConfig{ProtocolLogEnabled: true, Timeout: 1000, Identify: &IdentifyConfig{Mode: mode}},
				pendingConns: map[net.Conn]struct{}{c: {}}, deviceSessions: map[string]*reverseSession{}, connDevices: map[net.Conn]string{},
				devicesMeta: map[string]config.Device{"A": {ID: "A", Properties: map[string]string{"identifyValue": "10.0.19.65"}}}}
			rc.handleIncomingConn(c)
			s, ok := rc.getSession("A")
			if !ok || len(rc.pendingConns) != 0 {
				t.Fatal("logging changed source IP or single-device identification")
			}
			defer s.Close()
			if _, err := s.readRegisters(1, 3, 100, 1); err != nil {
				t.Fatal(err)
			}
			entries := reverseProtocolEntries(logs, "tx")
			if len(entries) != 1 || entries[0].ContextMap()["remoteAddr"] != "10.0.19.65:7542" {
				t.Fatalf("wrong session metadata: %+v", entries)
			}
		})
	}
}

func TestReverseProtocolLogInvalidAndPartialReads(t *testing.T) {
	logs := observeReverseProtocol(t)
	for _, tt := range []struct {
		name    string
		data    []byte
		last    string
		wantErr string
	}{
		{"invalid_header", []byte{0, 1, 1, 0, 0, 5, 1, 3, 2, 0, 7}, "00 01 01 00 00 05 01", "invalid modbus protocol id"},
		{"partial_header", []byte{0, 1, 0}, "00 01 00", "modbus read header error: unexpected EOF"},
		{"partial_pdu", []byte{0, 1, 0, 0, 0, 5, 1, 3}, "03", "modbus read pdu error: unexpected EOF"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			logs.TakeAll()
			c := &protocolLogTestConn{reader: bytes.NewReader(tt.data)}
			s := &reverseSession{conn: wrapReverseProtocolLog(c, &ConnectionConfig{ProtocolLogEnabled: true}), timeout: time.Second}
			if _, err := s.readRegisters(1, 3, 0, 1); err == nil || !strings.Contains(err.Error(), tt.wantErr) || c.closed {
				t.Fatalf("logging changed the request result: err=%v closed=%v", err, c.closed)
			}
			var data []string
			for _, entry := range reverseProtocolEntries(logs, "rx") {
				if entry.ContextMap()["bytes"].(int64) > 0 {
					data = append(data, entry.ContextMap()["data"].(string))
				}
			}
			if len(data) == 0 || data[len(data)-1] != tt.last {
				t.Fatalf("invalid/partial bytes missing: %v", data)
			}
		})
	}
}

func TestReverseProtocolLogActualWriteLength(t *testing.T) {
	logs := observeReverseProtocol(t)
	for _, tt := range []struct {
		name string
		conn protocolLogTestConn
		data []byte
		want string
		n    int
	}{
		{"short", protocolLogTestConn{shortWrite: true}, []byte{1, 2, 3}, "01 02", 2},
		{"zero_short", protocolLogTestConn{shortWrite: true}, []byte{1}, "", 0},
		{"failed", protocolLogTestConn{writeErr: io.ErrClosedPipe}, []byte{1, 2, 3}, "", 0},
	} {
		t.Run(tt.name, func(t *testing.T) {
			logs.TakeAll()
			conn := wrapReverseProtocolLog(&tt.conn, &ConnectionConfig{ProtocolLogEnabled: true})
			n, err := conn.Write(tt.data)
			if n != tt.n || !errors.Is(err, tt.conn.writeErr) {
				t.Fatalf("write result changed: %d %v", n, err)
			}
			entries := reverseProtocolEntries(logs, "tx")
			if len(entries) != 1 || entries[0].ContextMap()["data"] != tt.want || entries[0].ContextMap()["bytes"] != int64(tt.n) || entries[0].ContextMap()["requestedBytes"] != int64(len(tt.data)) {
				t.Fatalf("unsent bytes logged: %+v", entries)
			}
		})
	}
}

func TestReverseProtocolLogTLSPlaintext(t *testing.T) {
	logs := observeReverseProtocol(t)
	f := newReverseTLSFixture(t)
	cf := &ConnectionConfig{Mode: "reverse_tcp", ProtocolLogEnabled: true, ServerTLS: f.serverPEM, ClientTLS: f.clientCA, Timeout: 1000,
		Identify: &IdentifyConfig{Mode: identifyModeModbusRegister, UnitID: 1, StartAddress: 27, Quantity: 3, Format: "ascii"}}
	cf.ConnectionKey = "tls-pile"
	serverCfg, err := reverseTLSConfig(cf)
	if err != nil {
		t.Fatal(err)
	}
	server, raw := net.Pipe()
	rc := &reverseConnector{config: cf, tlsConfig: serverCfg, pendingConns: map[net.Conn]struct{}{server: {}},
		deviceSessions: map[string]*reverseSession{}, connDevices: map[net.Conn]string{},
		devicesMeta: map[string]config.Device{"A": {ID: "A", Properties: map[string]string{"identifyValue": "PILE-A"}}}}
	done := make(chan struct{})
	go func() { defer close(done); rc.handleIncomingConn(server) }()
	var worker <-chan struct{}
	t.Cleanup(func() {
		_ = raw.Close()
		rc.Close()
		<-done
		if worker != nil {
			<-worker
		}
	})
	client := tls.Client(raw, &tls.Config{RootCAs: f.roots, ServerName: "localhost", MinVersion: tls.VersionTLS12, Certificates: []tls.Certificate{f.client}})
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if err := client.HandshakeContext(ctx); err != nil {
		t.Fatal(err)
	}
	slave := &stringSlave{}
	slave.set(27, []uint16{0x5049, 0x4c45, 0x2d41})
	slave.set(100, []uint16{7})
	finished := make(chan struct{})
	worker = finished
	go func() { defer close(finished); serveStringSlave(t, client, false, slave) }()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("TLS identity did not finish")
	}
	s, ok := rc.getSession("A")
	if !ok {
		t.Fatal("TLS logging prevented binding")
	}
	values, err := s.readRegisters(1, 3, 100, 1)
	if err != nil || len(values) != 1 || values[0] != 7 {
		t.Fatalf("TLS read changed: %v %v", values, err)
	}
	tx := reverseProtocolEntries(logs, "tx")
	if len(tx) != 2 || tx[0].ContextMap()["data"] != "00 01 00 00 00 06 01 03 00 1B 00 03" || tx[0].ContextMap()["connectionKey"] != "tls-pile" {
		t.Fatalf("TLS logs do not contain plaintext probe: %+v", tx)
	}
}
