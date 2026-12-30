package cache

import (
	"sync"
	"testing"

	"github.com/orglibs/driver-box/v2/driverbox/plugin"
	"github.com/orglibs/driver-box/v2/internal/logger"
	"github.com/orglibs/driver-box/v2/internal/shadow"
	"github.com/orglibs/driver-box/v2/pkg/config"
	"go.uber.org/zap"
)

type liveTestPlugin struct {
	plugin.Plugin
	calls int
}

func (p *liveTestPlugin) UpdateConnections(_ config.DeviceConfig, _ []string, commit func() error, publish func()) error {
	p.calls++
	if err := commit(); err != nil {
		return err
	}
	publish()
	return nil
}

func liveTestConfig() config.DeviceConfig {
	return config.DeviceConfig{
		PluginName:  "modbus",
		Connections: map[string]interface{}{"A": "addr1", "B": "addr2"},
		DeviceModels: []config.DeviceModel{{
			Model: config.Model{Name: "shared", ModelID: "m", DevicePoints: []config.Point{
				{"name": "U", "description": "voltage", "readWrite": "R", "valueType": "int", "reportMode": "change", "duration": "1s"},
			}},
			Devices: []config.Device{
				{ID: "live-a", ConnectionKey: "A", Properties: map[string]string{"unitID": "1"}},
				{ID: "live-b", ConnectionKey: "B", Properties: map[string]string{"unitID": "2"}},
			},
		}},
	}
}

func TestLiveCacheRequiresAllChangedKeys(t *testing.T) {
	old := logger.Logger
	logger.Logger = zap.NewNop()
	t.Cleanup(func() {
		logger.Logger = old
		for _, id := range []string{"live-a", "live-b", "live-c"} {
			_ = shadow.Shadow().DeleteDevice(id)
		}
	})
	p := &liveTestPlugin{}
	c := &cache{mutex: &sync.RWMutex{}, plugins: map[string]cachePlugin{"modbus": {plugin: p}},
		devices: map[string]cacheDevice{}, models: map[string]cacheModel{}, connections: map[string]cacheConnection{}}
	accept := func() error { return nil }
	if err := c.UpdateConnections(liveTestConfig(), []string{"A", "B"}, accept, func() {}); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name   string
		change func(config.DeviceConfig)
	}{
		{"connection", func(cfg config.DeviceConfig) { cfg.Connections["B"] = "addr3" }},
		{"new connection", func(cfg config.DeviceConfig) { cfg.Connections["C"] = "addr3" }},
		{"removed connection", func(cfg config.DeviceConfig) {
			delete(cfg.Connections, "B")
			cfg.DeviceModels[0].Devices = cfg.DeviceModels[0].Devices[:1]
		}},
		{"shared point", func(cfg config.DeviceConfig) { cfg.DeviceModels[0].DevicePoints[0]["duration"] = "60s" }},
		{"device property", func(cfg config.DeviceConfig) { cfg.DeviceModels[0].Devices[1].Properties["unitID"] = "3" }},
		{"device selection", func(cfg config.DeviceConfig) {
			cfg.DeviceModels[0].Devices[1].PointSelection = &config.PointSelection{Mode: "selected", Names: []string{}}
		}},
		{"removed device", func(cfg config.DeviceConfig) { cfg.DeviceModels[0].Devices = cfg.DeviceModels[0].Devices[:1] }},
		{"added device", func(cfg config.DeviceConfig) {
			m := &cfg.DeviceModels[0]
			m.Devices = append(m.Devices, config.Device{ID: "live-c", ConnectionKey: "B"})
		}},
		{"missing source", func(cfg config.DeviceConfig) { cfg.DeviceModels[0].Devices[1].ConnectionKey = "A" }},
		{"missing destination", func(cfg config.DeviceConfig) { cfg.DeviceModels[0].Devices[0].ConnectionKey = "B" }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := liveTestConfig()
			tc.change(cfg)
			if err := c.UpdateConnections(cfg, []string{"A"}, func() error { t.Fatal("committed incomplete plan"); return nil }, func() { t.Fatal("published incomplete plan") }); err == nil || p.calls != 1 {
				t.Fatalf("accepted incomplete plan: calls=%d err=%v", p.calls, err)
			}
			b, ok := c.GetDevice("live-b")
			if !ok || b.ConnectionKey != "B" || b.Properties["unitID"] != "2" {
				t.Fatal("old device lost")
			}
			if _, ok := shadow.Shadow().GetDevice("live-b"); !ok {
				t.Fatal("old shadow lost")
			}
			if _, ok := c.GetDevice("live-c"); ok {
				t.Fatal("unexpected new device")
			}
			if _, ok := shadow.Shadow().GetDevice("live-c"); ok {
				t.Fatal("unexpected new shadow")
			}
		})
	}
	next := liveTestConfig()
	next.DeviceModels[0].DevicePoints[0]["duration"] = "60s"
	if err := c.UpdateConnections(next, []string{"A", "B"}, accept, func() {}); err != nil {
		t.Fatal(err)
	}
	for _, id := range []string{"live-a", "live-b"} {
		point, ok := c.GetPointByDevice(id, "U")
		if !ok || point["duration"] != "60s" {
			t.Fatalf("point on %s was not updated", id)
		}
	}
}

func TestLiveCacheValidationAndShadowPreserve(t *testing.T) {
	old := logger.Logger
	logger.Logger = zap.NewNop()
	t.Cleanup(func() {
		logger.Logger = old
		for _, id := range []string{"live-p1", "live-p2"} {
			_ = shadow.Shadow().DeleteDevice(id)
		}
	})
	p := &liveTestPlugin{}
	c := &cache{mutex: &sync.RWMutex{}, plugins: map[string]cachePlugin{"modbus": {plugin: p}},
		devices: map[string]cacheDevice{}, models: map[string]cacheModel{}, connections: map[string]cacheConnection{}}
	accept := func() error { return nil }
	noop := func() {}

	// Base config with two devices on connection A
	base := func() config.DeviceConfig {
		return config.DeviceConfig{
			PluginName:  "modbus",
			Connections: map[string]interface{}{"A": "addr1"},
			DeviceModels: []config.DeviceModel{{
				Model: config.Model{Name: "m1", ModelID: "m", DevicePoints: []config.Point{
					{"name": "U", "description": "voltage", "readWrite": "R", "valueType": "int", "reportMode": "change", "duration": "1s"},
				}},
				Devices: []config.Device{
					{ID: "live-p1", ConnectionKey: "A", Properties: map[string]string{"unitID": "1"}},
					{ID: "live-p2", ConnectionKey: "A", Properties: map[string]string{"unitID": "2"}},
				},
			}},
		}
	}

	// Nil commit or publish must fail before invoking plugin
	if err := c.UpdateConnections(base(), []string{"A"}, nil, noop); err == nil || p.calls != 0 {
		t.Fatalf("nil commit accepted: calls=%d err=%v", p.calls, err)
	}
	if err := c.UpdateConnections(base(), []string{"A"}, accept, nil); err == nil || p.calls != 0 {
		t.Fatalf("nil publish accepted: calls=%d err=%v", p.calls, err)
	}

	// Blank model name must fail before invoking plugin
	blankModel := base()
	blankModel.DeviceModels[0].Name = ""
	if err := c.UpdateConnections(blankModel, []string{"A"}, accept, noop); err == nil || p.calls != 0 {
		t.Fatalf("blank model accepted: calls=%d err=%v", p.calls, err)
	}

	// Initial load
	if err := c.UpdateConnections(base(), []string{"A"}, accept, noop); err != nil {
		t.Fatal(err)
	}
	if err := shadow.Shadow().SetDevicePoint("live-p1", "U", 220); err != nil {
		t.Fatal(err)
	}
	if err := shadow.Shadow().SetDevicePoint("live-p2", "U", 230); err != nil {
		t.Fatal(err)
	}

	// Update connection A changing only live-p2; live-p1 must preserve its shadow value
	next := base()
	next.DeviceModels[0].Devices[1].Properties["unitID"] = "3"
	if err := c.UpdateConnections(next, []string{"A"}, accept, noop); err != nil {
		t.Fatal(err)
	}
	if v, err := shadow.Shadow().GetDevicePoint("live-p1", "U"); err != nil || v != 220 {
		t.Fatalf("unchanged device shadow lost: v=%v err=%v", v, err)
	}
	if v, err := shadow.Shadow().GetDevicePoint("live-p2", "U"); err != nil || v != nil {
		t.Fatalf("modified device shadow was not reset: v=%v err=%v", v, err)
	}

	// Concurrent UpdateConnections must return a conflict error
	entered := make(chan struct{})
	release := make(chan struct{})
	done := make(chan error, 1)
	go func() {
		done <- c.UpdateConnections(next, []string{"A"}, func() error {
			close(entered)
			<-release
			return nil
		}, noop)
	}()
	<-entered
	if err := c.UpdateConnections(next, []string{"A"}, accept, noop); err == nil {
		close(release)
		<-done
		t.Fatal("concurrent UpdateConnections was accepted")
	}
	close(release)
	if err := <-done; err != nil {
		t.Fatal(err)
	}
}
