package internal

import (
	"errors"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/orglibs/driver-box/v2/internal/logger"
	"github.com/orglibs/driver-box/v2/pkg/config"
	dlt "github.com/orglibs/driver-box/v2/plugins/dlt645/internal/core"
	"go.uber.org/zap"
)

func dlt645LiveFixture() config.DeviceConfig {
	return config.DeviceConfig{
		PluginName: ProtocolName,
		Connections: map[string]any{
			"line1": map[string]any{
				"enable":       true,
				"address":      "127.0.0.1:5001",
				"mode":         "tcp",
				"scanInterval": "1h",
				"virtual":      true,
			},
			"line2": map[string]any{
				"enable":       true,
				"address":      "127.0.0.1:5002",
				"mode":         "tcp",
				"scanInterval": "1h",
				"virtual":      true,
			},
		},
		DeviceModels: []config.DeviceModel{{
			Model: config.Model{
				Name: "meter", ModelID: "meter",
				DevicePoints: []config.Point{{
					"name":      "energy",
					"readWrite": "R",
					"valueType": "float",
					"duration":  "1s",
					"dataMaker": "00000000",
				}},
			},
			Devices: []config.Device{
				{ID: "m1", ConnectionKey: "line1", Properties: map[string]string{"slaveId": "000000000001"}},
				{ID: "m2", ConnectionKey: "line2", Properties: map[string]string{"slaveId": "000000000002"}},
			},
		}},
	}
}

func TestUpdateConnectionsIsolation(t *testing.T) {
	p := &Plugin{}
	base := dlt645LiveFixture()
	p.Initialize(base)
	defer p.Destroy()

	orig1 := p.connPool["line1"]
	orig2 := p.connPool["line2"]
	if orig1 == nil || orig2 == nil {
		t.Fatalf("expected both initial DL/T645 connectors, got line1=%v line2=%v", orig1, orig2)
	}

	// Commit failure must preserve existing connectors.
	reject := errors.New("commit failed")
	published := 0
	if err := p.UpdateConnections(base, []string{"line1"}, func() error { return reject }, func() { published++ }); !errors.Is(err, reject) {
		t.Fatalf("expected commit error, got %v", err)
	}
	if published != 0 || p.connPool["line1"] != orig1 || orig1.closed.Load() || p.connPool["line2"] != orig2 {
		t.Fatalf("failed commit mutated live DL/T645 connectors")
	}

	// Updating only line1 must replace line1 and keep line2 untouched.
	next := dlt645LiveFixture()
	next.Connections["line1"].(map[string]any)["address"] = "127.0.0.1:5011"
	if err := p.UpdateConnections(next, []string{"line1"}, func() error { return nil }, func() { published++ }); err != nil {
		t.Fatalf("UpdateConnections(line1): %v", err)
	}
	if published != 1 {
		t.Fatalf("expected 1 publish, got %d", published)
	}
	if p.connPool["line2"] != orig2 || orig2.closed.Load() {
		t.Fatalf("unchanged DL/T645 connection line2 was disrupted")
	}
	if p.connPool["line1"] == orig1 || !orig1.closed.Load() {
		t.Fatalf("changed DL/T645 connection line1 was not replaced/closed")
	}

	// Removing line2 must close only line2 and leave line1 running.
	live1 := p.connPool["line1"]
	removed := dlt645LiveFixture()
	delete(removed.Connections, "line2")
	removed.DeviceModels[0].Devices = []config.Device{{ID: "m1", ConnectionKey: "line1", Properties: map[string]string{"slaveId": "000000000001"}}}
	if err := p.UpdateConnections(removed, []string{"line2"}, func() error { return nil }, func() { published++ }); err != nil {
		t.Fatalf("UpdateConnections(remove line2): %v", err)
	}
	if p.connPool["line2"] != nil || !orig2.closed.Load() {
		t.Fatalf("removed line2 was not closed and deleted")
	}
	if p.connPool["line1"] != live1 || live1.closed.Load() {
		t.Fatalf("line1 was disrupted when removing line2")
	}
}

func TestLiveInvalidPointKeepsOtherStartupGroups(t *testing.T) {
	prev := logger.Logger
	logger.Logger = zap.NewNop()
	defer func() { logger.Logger = prev }()
	cfg := dlt645LiveFixture()
	model := &cfg.DeviceModels[0]
	model.DevicePoints = append(model.DevicePoints,
		config.Point{"name": "bad", "readWrite": "R", "quantity": "invalid"},
		config.Point{"name": "last", "readWrite": "R", "dataMaker": "00000001"})
	p := &Plugin{}
	p.Initialize(cfg)
	defer p.Destroy()
	old := p.connPool["line1"]
	groups := old.devices["000000000001"].pointGroup
	if len(groups) != 2 || groups[1].Points[0].Name() != "last" {
		t.Fatalf("normal startup lost valid points, got %d groups", len(groups))
	}
	assertRejectedUpdate(t, p, cfg)
}

func assertRejectedUpdate(t *testing.T, p *Plugin, cfg config.DeviceConfig) {
	t.Helper()
	old := p.connPool["line1"]
	err := p.UpdateConnections(cfg, []string{"line1"}, func() error { t.Error("unexpected commit"); return nil }, func() { t.Error("unexpected publish") })
	if err == nil || old.closed.Load() || p.connPool["line1"] != old || p.changing["line1"] {
		t.Fatalf("failed update did not preserve old connection: %v", err)
	}
}

func TestLiveSerialParametersRejectedBeforeCommit(t *testing.T) {
	p := &Plugin{}
	p.Initialize(dlt645LiveFixture())
	defer p.Destroy()
	port := filepath.Join(t.TempDir(), "offline")
	for _, tc := range []struct {
		field string
		value any
	}{
		{"address", ""}, {"address", "  "}, {"address", port + " "}, {"address", "invalid\x00port"},
		{"dataBits", 4}, {"dataBits", 9}, {"stopBits", 3}, {"parity", "bad"},
		{"baudRate", 12345},
	} {
		t.Run(tc.field, func(t *testing.T) {
			if tc.field == "baudRate" && runtime.GOOS == "windows" {
				t.Skip("Windows passes custom rates to the serial driver")
			}
			cfg := dlt645LiveFixture()
			line := cfg.Connections["line1"].(map[string]any)
			line["virtual"], line["address"] = false, port
			line[tc.field] = tc.value
			_, _, abort, err := p.PrepareConnections(cfg, []string{"line1"})
			if err == nil {
				abort()
				t.Fatalf("accepted %s=%#v", tc.field, tc.value)
			}
			if !strings.Contains(err.Error(), tc.field) {
				t.Fatalf("missing field in validation error: %v", err)
			}
		})
	}
}

func TestLiveSerialPortAliases(t *testing.T) {
	dir := t.TempDir()
	port, alias := filepath.Join(dir, "tty"), filepath.Join(dir, "by-id")
	if err := os.WriteFile(port, nil, 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink("tty", alias); err != nil {
		t.Skipf("symlinks unavailable: %v", err)
	}
	p := &Plugin{}
	p.Initialize(dlt645LiveFixture())
	defer p.Destroy()
	old := p.connPool["line2"]
	old.virtual, old.config.Address = false, port
	cfg := dlt645LiveFixture()
	for key, addr := range map[string]string{"line1": alias, "line2": port} {
		line := cfg.Connections[key].(map[string]any)
		line["virtual"], line["address"] = false, addr
	}
	for _, keys := range [][]string{{"line1"}, {"line1", "line2"}} {
		_, _, abort, err := p.PrepareConnections(cfg, keys)
		if err == nil {
			abort()
			t.Errorf("accepted aliased ports for %v", keys)
		} else if !strings.Contains(err.Error(), "line1") || !strings.Contains(err.Error(), "line2") {
			t.Errorf("missing conflicting keys: %v", err)
		}
		if p.connPool["line2"] != old || old.closed.Load() || len(p.changing) != 0 {
			t.Fatal("port validation disturbed the active connection")
		}
	}
}

func TestLiveSerialRetryChecksNewAlias(t *testing.T) {
	dir := t.TempDir()
	port, alias := filepath.Join(dir, "tty"), filepath.Join(dir, "by-id")
	if err := os.WriteFile(port, nil, 0600); err != nil {
		t.Fatal(err)
	}
	p := &Plugin{}
	p.Initialize(dlt645LiveFixture())
	defer p.Destroy()
	other := p.connPool["line2"]
	other.virtual, other.config.Address = false, port
	cfg := dlt645LiveFixture()
	line := cfg.Connections["line1"].(map[string]any)
	line["virtual"], line["address"] = false, alias
	prev := logger.Logger
	logger.Logger = zap.NewNop()
	defer func() { logger.Logger = prev }()
	if err := p.UpdateConnections(cfg, []string{"line1"}, func() error { return nil }, func() {}); err != nil {
		t.Fatal(err)
	}
	c := p.connPool["line1"]
	if !c.needsRestore() {
		t.Fatal("offline port not scheduled for retry")
	}
	if err := os.Symlink(port, alias); err != nil {
		t.Skipf("symlinks unavailable: %v", err)
	}
	client := &testMeterPort{Client: c.client.Client}
	c.client.Client = client
	if err := c.start(); err == nil || client.opens != 0 || !c.needsRestore() {
		t.Fatalf("retry did not protect the active port: err=%v opens=%d", err, client.opens)
	}
	if err := os.Remove(alias); err != nil {
		t.Fatal(err)
	}
	if err := c.start(); err != nil || client.opens != 1 || c.needsRestore() {
		t.Fatalf("retry failed after conflict cleared: err=%v opens=%d", err, client.opens)
	}
}

type testMeterPort struct {
	dlt.Client
	open          bool
	closes, opens int
}

func (p *testMeterPort) IsConnected() bool { return p.open }
func (p *testMeterPort) Close() error      { p.open = false; p.closes++; return nil }
func (p *testMeterPort) Connect() error    { p.open = true; p.opens++; return nil }

func TestLiveRejectBadMeterOrPortConflictAndRetryOfflineSerial(t *testing.T) {
	prev := logger.Logger
	logger.Logger = zap.NewNop()
	defer func() { logger.Logger = prev }()
	p := &Plugin{}
	p.Initialize(dlt645LiveFixture())
	defer p.Destroy()

	// Missing slaveId must be rejected before commit.
	cfg := dlt645LiveFixture()
	cfg.DeviceModels[0].Devices[0].Properties = nil
	assertRejectedUpdate(t, p, cfg)

	// Reusing another active connection's serial port (even unnormalized) must be rejected before commit.
	active2 := p.connPool["line2"]
	active2.virtual = false
	active2.config.Address = "/dev/ttyS1"
	conflict := dlt645LiveFixture()
	line1 := conflict.Connections["line1"].(map[string]any)
	line1["address"] = "/dev//ttyS1 "
	line1["virtual"] = false
	assertRejectedUpdate(t, p, conflict)

	// Offline serial port must not block a valid config release; old connector closes
	// and new connector marks restorePending for automatic retry on scan ticks.
	old := p.connPool["line1"]
	port := &testMeterPort{Client: old.client.Client, open: true}
	old.client.Client = port
	old.virtual = false
	old.config.Address = filepath.Join(t.TempDir(), "missing-port")
	cfg = dlt645LiveFixture()
	line := cfg.Connections["line1"].(map[string]any)
	line["address"] = old.config.Address
	line["virtual"] = false
	published := 0
	if err := p.UpdateConnections(cfg, []string{"line1"}, func() error { return nil }, func() { published++ }); err != nil {
		t.Fatalf("expected offline serial update to succeed for retry, got: %v", err)
	}
	if published != 1 || port.closes != 1 || !old.closed.Load() {
		t.Fatalf("expected old connector closed and published: pub=%d port=%+v", published, port)
	}
	next := p.connPool["line1"]
	if next == nil || next == old || !next.needsRestore() {
		t.Fatalf("expected new connector with restorePending=true, got %+v", next)
	}
}

func TestLiveDestroyWaitsForUpdate(t *testing.T) {
	p := &Plugin{}
	cfg := dlt645LiveFixture()
	p.Initialize(cfg)
	swap, activate, abort, err := p.PrepareConnections(cfg, []string{"line1"})
	if err != nil {
		t.Fatal(err)
	}
	defer abort()
	started, done := make(chan struct{}), make(chan struct{})
	go func() { close(started); p.Destroy(); close(done) }()
	<-started
	select {
	case <-done:
		t.Fatal("destroy ran during live update")
	case <-time.After(30 * time.Millisecond):
	}
	swap()
	activate()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("destroy blocked after activation")
	}
}

func TestLiveMeterFrameValidation(t *testing.T) {
	for _, tc := range []struct{ address, marker, want string }{
		{"1", "00000000", "6801000000000068110433333333b216"},
		{"000000000001", "000000ff", "6801000000000068110432333333b116"},
		{"123456789012", "00cdfeff", "68129078563412681104323100333116"},
	} {
		frame, err := (dlt.Dlt645ConfigClient{MeterNumber: tc.address, DataMarker: tc.marker}).ReadFrame()
		if err != nil || frame != tc.want {
			t.Errorf("address %s dataMaker %s: %s %v", tc.address, tc.marker, frame, err)
		}
	}
	p := &Plugin{}
	p.Initialize(dlt645LiveFixture())
	defer p.Destroy()
	for _, tc := range []struct{ address, marker string }{
		{"0000000000001", "00000000"}, {"12X", "00000000"}, {" 1", "00000000"},
		{"1", ""}, {"1", "0000000"}, {"1", "000000000"}, {"1", "0000000Z"},
	} {
		cfg := dlt645LiveFixture()
		cfg.DeviceModels[0].Devices[0].Properties["slaveId"] = tc.address
		cfg.DeviceModels[0].DevicePoints[0]["dataMaker"] = tc.marker
		assertRejectedUpdate(t, p, cfg)
	}
}

func TestLiveInactivePortsNotReserved(t *testing.T) {
	for _, empty := range []bool{false, true} {
		cfg := dlt645LiveFixture()
		port := filepath.Join(t.TempDir(), "offline")
		line := cfg.Connections["line2"].(map[string]any)
		line["address"], line["virtual"], line["enable"] = port, false, empty
		if empty {
			cfg.DeviceModels[0].Devices[1].PointSelection = &config.PointSelection{Mode: "selected", Names: []string{}}
		}
		p := &Plugin{}
		p.Initialize(cfg)
		defer p.Destroy()
		if p.connPool["line2"] != nil {
			t.Fatal("inactive connection reserved a port")
		}
		next := cfg.Connections["line1"].(map[string]any)
		next["address"], next["virtual"] = port, false
		_, _, abort, err := p.PrepareConnections(cfg, []string{"line1"})
		if err != nil {
			t.Fatal(err)
		}
		abort()
	}
}

func TestLiveReconnectChecksPortAfterDisconnect(t *testing.T) {
	prev := logger.Logger
	logger.Logger = zap.NewNop()
	defer func() { logger.Logger = prev }()
	dir := t.TempDir()
	addr, alias := filepath.Join(dir, "tty"), filepath.Join(dir, "by-id")
	if err := os.WriteFile(addr, nil, 0600); err != nil {
		t.Fatal(err)
	}
	p := &Plugin{}
	p.Initialize(dlt645LiveFixture())
	defer p.Destroy()
	c, other := p.connPool["line1"], p.connPool["line2"]
	c.virtual, c.config.Address, c.config.AutoReconnect = false, alias, true
	other.virtual, other.config.Address = false, addr
	port := &testMeterPort{Client: c.client.Client}
	c.client.Client = port
	if err := c.start(); err != nil {
		t.Fatal(err)
	}
	if err := port.Close(); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(addr, alias); err != nil {
		t.Skip(err)
	}
	// Simulate a scan immediately after losing an already started port.
	c.devices = nil
	c.collectOnce(c.config)
	if port.opens != 1 || !c.needsRestore() {
		t.Fatal("reconnected to a conflicting port")
	}
	if err := os.Remove(alias); err != nil {
		t.Fatal(err)
	}
	c.collectOnce(c.config)
	if port.opens != 2 || c.needsRestore() {
		t.Fatal("failed to recover after conflict cleared")
	}
	c.config.AutoReconnect = false
	if err := port.Close(); err != nil {
		t.Fatal(err)
	}
	c.collectOnce(c.config)
	if port.opens != 2 {
		t.Fatal("autoReconnect=false ignored")
	}
}
