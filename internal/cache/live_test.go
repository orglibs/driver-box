package cache

import (
	"errors"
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

type stagedTestPlugin struct {
	swaps     int
	activates int
	aborts    int
	failPrep  error
}

func (p *stagedTestPlugin) Initialize(config.DeviceConfig)             {}
func (p *stagedTestPlugin) Connector(string) (plugin.Connector, error) { return nil, nil }
func (p *stagedTestPlugin) Destroy() error                             { return nil }
func (p *stagedTestPlugin) UpdateConnections(config.DeviceConfig, []string, func() error, func()) error {
	return nil
}
func (p *stagedTestPlugin) PrepareConnections(config.DeviceConfig, []string) (func(), func(), func(), error) {
	if p.failPrep != nil {
		return nil, nil, nil, p.failPrep
	}
	return func() { p.swaps++ }, func() { p.activates++ }, func() { p.aborts++ }, nil
}

func TestUpdatePluginConnectionsBatchAtomicity(t *testing.T) {
	pA := &stagedTestPlugin{}
	pB := &stagedTestPlugin{}
	c := &cache{
		mutex: &sync.RWMutex{},
		plugins: map[string]cachePlugin{
			"iec104": {plugin: pA},
			"dlt645": {plugin: pB},
		},
		models:      map[string]cacheModel{},
		devices:     map[string]cacheDevice{},
		connections: map[string]cacheConnection{},
	}
	cfgA := config.DeviceConfig{
		PluginName:  "iec104",
		Connections: map[string]any{"iec1": map[string]any{"enable": true}},
		DeviceModels: []config.DeviceModel{{
			Model: config.Model{Name: "m-iec", ModelID: "m-iec", DevicePoints: []config.Point{
				{"name": "p1", "description": "p1", "readWrite": "R", "valueType": "float", "reportMode": "change"},
			}},
			Devices: []config.Device{{ID: "batch-iec-1", ConnectionKey: "iec1"}},
		}},
	}
	cfgB := config.DeviceConfig{
		PluginName:  "dlt645",
		Connections: map[string]any{"dlt1": map[string]any{"enable": true}},
		DeviceModels: []config.DeviceModel{{
			Model: config.Model{Name: "m-dlt", ModelID: "m-dlt", DevicePoints: []config.Point{
				{"name": "p2", "description": "p2", "readWrite": "R", "valueType": "float", "reportMode": "change"},
			}},
			Devices: []config.Device{{ID: "batch-dlt-1", ConnectionKey: "dlt1"}},
		}},
	}
	defer func() {
		_ = shadow.Shadow().DeleteDevice("batch-iec-1")
		_ = shadow.Shadow().DeleteDevice("batch-dlt-1")
	}()

	// Commit failure must abort both plugins and leave cache untouched.
	reject := errors.New("reject batch")
	published := 0
	if err := c.UpdatePluginConnections([]config.DeviceConfig{cfgA, cfgB}, [][]string{{"iec1"}, {"dlt1"}}, func() error { return reject }, func() { published++ }); !errors.Is(err, reject) {
		t.Fatalf("expected reject error, got %v", err)
	}
	if pA.aborts != 1 || pB.aborts != 1 || published != 0 || len(c.devices) != 0 {
		t.Fatalf("batch commit failure did not roll back cleanly: pA=%+v pB=%+v pub=%d devs=%d", pA, pB, published, len(c.devices))
	}

	// DL/T645 prepares first in name order. The next plugin can still veto
	// the batch, in which case the first plugin must restore its ports.
	pA.failPrep = errors.New("reject IEC104 preparation")
	err := c.UpdatePluginConnections([]config.DeviceConfig{cfgA, cfgB}, [][]string{{"iec1"}, {"dlt1"}},
		func() error { t.Fatal("unexpected commit"); return nil }, func() { published++ })
	if !errors.Is(err, pA.failPrep) || pA.aborts != 1 || pB.aborts != 2 || published != 0 || len(c.devices) != 0 {
		t.Fatalf("failed preparation did not abort earlier plans: %v, %+v, %+v", err, pA, pB)
	}
	pA.failPrep = nil

	// Successful batch updates both plugins in a single publish.
	if err := c.UpdatePluginConnections([]config.DeviceConfig{cfgA, cfgB}, [][]string{{"iec1"}, {"dlt1"}}, func() error { return nil }, func() { published++ }); err != nil {
		t.Fatalf("UpdatePluginConnections: %v", err)
	}
	if pA.swaps != 1 || pA.activates != 1 || pB.swaps != 1 || pB.activates != 1 || published != 1 {
		t.Fatalf("unexpected batch counts: pA=%+v pB=%+v pub=%d", pA, pB, published)
	}
	if _, ok := c.GetDevice("batch-iec-1"); !ok {
		t.Fatal("missing batch-iec-1 after batch update")
	}
	if _, ok := c.GetDevice("batch-dlt-1"); !ok {
		t.Fatal("missing batch-dlt-1 after batch update")
	}
}

func TestUpdatePluginConnectionsRejectsBatchCollisions(t *testing.T) {
	for _, kind := range []string{"device", "model", "connection"} {
		t.Run(kind, func(t *testing.T) {
			a, b := &stagedTestPlugin{}, &stagedTestPlugin{}
			c := &cache{
				mutex:   &sync.RWMutex{},
				plugins: map[string]cachePlugin{"iec104": {plugin: a}, "dlt645": {plugin: b}},
				models:  map[string]cacheModel{}, devices: map[string]cacheDevice{}, connections: map[string]cacheConnection{},
			}
			build := func(name string) config.DeviceConfig {
				cfg := liveTestConfig()
				cfg.PluginName = name
				key := name
				if kind == "connection" {
					key = "shared"
				}
				cfg.Connections = map[string]any{key: "addr"}
				m := &cfg.DeviceModels[0]
				if kind != "model" {
					m.Name = name
				}
				m.Devices = m.Devices[:1]
				m.Devices[0].ConnectionKey = key
				if kind != "device" {
					m.Devices[0].ID = name
				}
				return cfg
			}
			x, y := build("iec104"), build("dlt645")
			keys := [][]string{{x.DeviceModels[0].Devices[0].ConnectionKey}, {y.DeviceModels[0].Devices[0].ConnectionKey}}
			err := c.UpdatePluginConnections([]config.DeviceConfig{x, y}, keys, func() error { t.Error("committed collision"); return errors.New("unexpected commit") }, func() { t.Error("published collision") })
			if err == nil || a.aborts+b.aborts != 0 {
				t.Fatalf("expected rejection before prepare: %v", err)
			}
		})
	}
}

func TestUpdatePluginConnectionsAbortsOnPanic(t *testing.T) {
	for _, phase := range []string{"commit", "publish"} {
		t.Run(phase, func(t *testing.T) {
			a, b := &stagedTestPlugin{}, &stagedTestPlugin{}
			c := &cache{
				mutex:   &sync.RWMutex{},
				plugins: map[string]cachePlugin{"iec104": {plugin: a}, "dlt645": {plugin: b}},
			}
			cfg := []config.DeviceConfig{{PluginName: "iec104"}, {PluginName: "dlt645"}}
			func() {
				defer func() {
					if recover() != phase {
						t.Fatal("callback panic did not propagate")
					}
				}()
				c.UpdatePluginConnections(cfg, [][]string{nil, nil}, func() error {
					if phase == "commit" {
						panic(phase)
					}
					return nil
				}, func() { panic(phase) })
			}()
			wantAborts, wantActivates := 1, 0
			if phase == "publish" {
				wantAborts, wantActivates = 0, 1
			}
			if a.aborts != wantAborts || b.aborts != wantAborts || a.activates != wantActivates || b.activates != wantActivates || !c.liveMu.TryLock() {
				t.Fatalf("incomplete cleanup: a=%+v b=%+v", a, b)
			}
			c.liveMu.Unlock()
		})
	}
}

func TestLiveSnapshotIsIndependent(t *testing.T) {
	old := logger.Logger
	logger.Logger = zap.NewNop()
	t.Cleanup(func() { logger.Logger = old; _ = shadow.Shadow().DeleteDevice("live-a", "live-b") })
	p := &liveTestPlugin{}
	c := &cache{mutex: &sync.RWMutex{}, plugins: map[string]cachePlugin{"modbus": {plugin: p}},
		devices: map[string]cacheDevice{}, models: map[string]cacheModel{}, connections: map[string]cacheConnection{}}
	cfg := liveTestConfig()
	cfg.Connections["B"] = map[string]any{"address": "old", "extra": []any{map[string]any{"sub": uint64(1<<60 + 1)}}}
	m := &cfg.DeviceModels[0]
	m.DevicePoints[0]["ext"] = map[string]any{"address": 10}
	m.Devices[1].PointSelection = &config.PointSelection{Mode: "selected", Names: []string{"U"}}
	if err := c.UpdateConnections(cfg, []string{"A", "B"}, func() error { return nil }, func() {}); err != nil {
		t.Fatal(err)
	}
	conn := cfg.Connections["B"].(map[string]any)
	conn["address"] = "new"
	conn["extra"].([]any)[0].(map[string]any)["sub"] = uint64(2)
	m.Devices[1].Properties["unitID"] = "99"
	m.DevicePoints[0]["ext"].(map[string]any)["address"] = 20
	m.Devices[1].PointSelection.Names[0] = "other"
	_, cached := c.GetConnection("B")
	b, _ := c.GetDevice("live-b")
	point, ok := c.GetPointByDevice("live-b", "U")
	if !ok || b.Properties["unitID"] != "2" || b.PointSelection.Names[0] != "U" || point["ext"].(map[string]any)["address"] != 10 ||
		cached.(map[string]any)["address"] != "old" || cached.(map[string]any)["extra"].([]any)[0].(map[string]any)["sub"] != uint64(1<<60+1) {
		t.Fatalf("snapshot was modified: %#v %#v %#v", cached, b, point)
	}
	m.Devices[1].PointSelection.Names[0] = "U"
	if err := c.UpdateConnections(cfg, []string{"A"}, func() error { t.Fatal("committed B without its key"); return nil }, func() {}); err == nil {
		t.Fatal("accepted missing changed key")
	}
}

func TestLiveRejectsInvalidPointBeforeSelection(t *testing.T) {
	c := &cache{mutex: &sync.RWMutex{}, plugins: map[string]cachePlugin{"modbus": {plugin: &liveTestPlugin{}}}}
	for field, bad := range map[string]any{"name": 123, "description": nil, "scale": "bad", "valueType": true, "reportMode": 1, "decimals": []any{}, "units": false} {
		t.Run(field, func(t *testing.T) {
			cfg := liveTestConfig()
			m := &cfg.DeviceModels[0]
			m.Devices[0].PointSelection = &config.PointSelection{Mode: "selected", Names: []string{"U"}}
			if bad == nil {
				delete(m.DevicePoints[0], field)
			} else {
				m.DevicePoints[0][field] = bad
			}
			if err := c.UpdateConnections(cfg, []string{"A", "B"}, func() error { t.Fatal("committed invalid point"); return nil }, func() {}); err == nil {
				t.Fatal("expected validation error")
			}
		})
	}
}
