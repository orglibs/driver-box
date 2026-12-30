package internal

import (
	"errors"
	"testing"
	"time"

	"github.com/orglibs/driver-box/v2/driverbox/plugin"
	"github.com/orglibs/driver-box/v2/pkg/config"
)

func iec104LiveFixture() config.DeviceConfig {
	return config.DeviceConfig{
		PluginName: ProtocolName,
		Connections: map[string]any{
			"line1": map[string]any{
				"enable":                true,
				"address":               "tcp://127.0.0.1:24041",
				"commonAddress":         1,
				"reconnectInterval":     "5s",
				"interrogationInterval": "0s",
			},
			"line2": map[string]any{
				"enable":                true,
				"address":               "tcp://127.0.0.1:24042",
				"commonAddress":         2,
				"reconnectInterval":     "5s",
				"interrogationInterval": "0s",
			},
		},
		DeviceModels: []config.DeviceModel{{
			Model: config.Model{
				Name: "m1", ModelID: "m1",
				DevicePoints: []config.Point{{
					"name":      "v1",
					"readWrite": "R",
					"valueType": "float",
					"ext":       map[string]any{"ioa": 1, "category": "telemetry"},
				}},
			},
			Devices: []config.Device{
				{ID: "dev1", ConnectionKey: "line1"},
				{ID: "dev2", ConnectionKey: "line2"},
			},
		}},
	}
}

// Exercise the real export worker without dialing a station.
type liveExportClient struct{ masterClient }

func (liveExportClient) Start() error      { return nil }
func (liveExportClient) IsConnected() bool { return true }

func TestLiveCloseDrainsExportWithEncodedRequest(t *testing.T) {
	cfg := iec104LiveFixture()
	s, err := parseSettings(cfg.Connections["line1"])
	if err != nil {
		t.Fatal(err)
	}
	s.ConnectionKey = "line1"
	p := &Plugin{}
	encoded, resume := make(chan struct{}), make(chan struct{})
	sent := make(chan error, 1)
	c, err := newConnector(s, cfg, func([]plugin.DeviceData) {
		conn, err := p.Connector("dev1")
		if err != nil {
			sent <- err
			return
		}
		req, err := conn.Encode("dev1", plugin.ReadMode, plugin.PointData{PointName: "v1"})
		if err != nil {
			sent <- err
			return
		}
		close(encoded)
		<-resume
		sent <- conn.Send(req)
	})
	if err != nil {
		t.Fatal(err)
	}
	p.connections = map[string]*connector{"line1": c}
	p.devices = map[string]*connector{"dev1": c}
	c.client = liveExportClient{c.client}
	if err := c.start(); err != nil {
		t.Fatal(err)
	}
	c.telemetry <- telemetryBatch{}
	select {
	case <-encoded:
	case err := <-sent:
		t.Fatalf("prepare export request: %v", err)
	case <-time.After(2 * time.Second):
		t.Fatal("export did not start")
	}

	// The callback already owns a connector when the update drains sends.
	done := make(chan error, 1)
	go func() {
		done <- p.UpdateConnections(config.DeviceConfig{}, []string{"line1"}, func() error {
			close(resume)
			return nil
		}, func() {})
	}()
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("update and export waited on each other")
	}
	select {
	case err := <-sent:
		if err == nil || (!errors.Is(err, errConnectionUpdating) && err.Error() != "IEC104 connection closed") {
			t.Fatalf("retired connector did not reject the old request: %v", err)
		}
	default:
		t.Fatal("update returned before the export finished")
	}
}

func TestUpdateConnectionsIsolation(t *testing.T) {
	p := &Plugin{}
	base := iec104LiveFixture()
	p.Initialize(base)
	defer p.Destroy()

	orig1 := p.connections["line1"]
	orig2 := p.connections["line2"]
	if orig1 == nil || orig2 == nil {
		t.Fatalf("expected both initial IEC104 connectors, got line1=%v line2=%v", orig1, orig2)
	}

	// Commit error must preserve existing connections untouched.
	reject := errors.New("commit rejected")
	published := 0
	if err := p.UpdateConnections(base, []string{"line1"}, func() error { return reject }, func() { published++ }); !errors.Is(err, reject) {
		t.Fatalf("expected commit error, got %v", err)
	}
	if published != 0 || p.connections["line1"] != orig1 || p.connections["line2"] != orig2 || orig1.ctx.Err() != nil {
		t.Fatalf("failed commit mutated live IEC104 connectors")
	}

	// Updating only line1 must replace line1 and keep line2 untouched.
	next := iec104LiveFixture()
	next.Connections["line1"].(map[string]any)["address"] = "tcp://127.0.0.1:24051"
	if err := p.UpdateConnections(next, []string{"line1"}, func() error { return nil }, func() { published++ }); err != nil {
		t.Fatalf("UpdateConnections(line1): %v", err)
	}
	if published != 1 {
		t.Fatalf("expected 1 publish, got %d", published)
	}
	if p.connections["line2"] != orig2 || orig2.ctx.Err() != nil {
		t.Fatalf("unchanged IEC104 connection line2 was disrupted")
	}
	if p.connections["line1"] == orig1 || orig1.ctx.Err() == nil {
		t.Fatalf("changed IEC104 connection line1 was not replaced/closed")
	}
	if p.devices["dev1"] != p.connections["line1"] || p.devices["dev2"] != orig2 {
		t.Fatalf("device routing mismatch after line1 reload")
	}

	// Duplicate device ID colliding with untouched line2 must fail before commit.
	dupCfg := iec104LiveFixture()
	dupCfg.DeviceModels[0].Devices = []config.Device{
		{ID: "dev2", ConnectionKey: "line1"},
		{ID: "dev2", ConnectionKey: "line2"},
	}
	committed := false
	if err := p.UpdateConnections(dupCfg, []string{"line1"}, func() error { committed = true; return nil }, func() {}); err == nil || committed {
		t.Fatalf("expected duplicate device error before commit, err=%v committed=%v", err, committed)
	}

	// Disabling/removing line2 must close only line2 and leave line1 running.
	live1 := p.connections["line1"]
	removed := iec104LiveFixture()
	delete(removed.Connections, "line2")
	removed.DeviceModels[0].Devices = []config.Device{{ID: "dev1", ConnectionKey: "line1"}}
	if err := p.UpdateConnections(removed, []string{"line2"}, func() error { return nil }, func() { published++ }); err != nil {
		t.Fatalf("UpdateConnections(remove line2): %v", err)
	}
	if p.connections["line2"] != nil || orig2.ctx.Err() == nil {
		t.Fatalf("removed line2 was not closed and removed")
	}
	if p.connections["line1"] != live1 || live1.ctx.Err() != nil {
		t.Fatalf("line1 was disrupted when removing line2")
	}
}

func TestLiveDestroyWaitsForUpdate(t *testing.T) {
	p := &Plugin{}
	cfg := iec104LiveFixture()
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

// A later plugin's PrepareConnections can wait on an export callback that
// encoded an IEC104 request before the batch started. It must finish before swap.
func TestLivePreparedSendDoesNotBlockOtherPlugins(t *testing.T) {
	cfg := iec104LiveFixture()
	s, err := parseSettings(cfg.Connections["line1"])
	if err != nil {
		t.Fatal(err)
	}
	s.ConnectionKey = "line1"
	c, err := newConnector(s, cfg, nil)
	if err != nil {
		t.Fatal(err)
	}
	p := &Plugin{connections: map[string]*connector{"line1": c}, devices: map[string]*connector{"dev1": c}}
	defer p.Destroy()
	req, err := c.Encode("dev1", plugin.ReadMode, plugin.PointData{PointName: "v1"})
	if err != nil {
		t.Fatal(err)
	}
	_, _, abort, err := p.PrepareConnections(config.DeviceConfig{}, []string{"line1"})
	if err != nil {
		t.Fatal(err)
	}
	defer abort()
	result := make(chan error, 1)
	go func() { result <- c.Send(req) }()
	select {
	case err := <-result:
		if !errors.Is(err, errConnectionUpdating) {
			t.Fatalf("prepared send: %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("send blocked while another plugin is draining")
	}
	abort()
	if err := c.Send(req); err == nil || err.Error() != "IEC104 data transfer is not active" {
		t.Fatalf("abort did not restore the original session: %v", err)
	}
}

func TestLivePublishPanicKeepsCommittedRoute(t *testing.T) {
	p := &Plugin{connections: map[string]*connector{}, devices: map[string]*connector{}}
	defer p.Destroy()
	func() {
		defer func() {
			if recover() != "publish" {
				t.Fatal("publish panic lost")
			}
		}()
		_ = p.UpdateConnections(iec104LiveFixture(), []string{"line1"}, func() error { return nil }, func() { panic("publish") })
	}()
	conn, err := p.Connector("dev1")
	if err != nil || !conn.(*connector).started.Load() || conn.(*connector).ctx.Err() != nil {
		t.Fatalf("lost committed route: %v", err)
	}
}
