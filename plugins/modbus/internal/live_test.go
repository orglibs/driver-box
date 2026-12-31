package internal

import (
	"errors"
	"net"
	"os"
	"path/filepath"
	"runtime"
	"testing"
	"time"

	"github.com/orglibs/driver-box/v2/driverbox"
	"github.com/orglibs/driver-box/v2/driverbox/plugin"
	"github.com/orglibs/driver-box/v2/internal/testutil/exporttest"
	"github.com/orglibs/driver-box/v2/pkg/config"
	"github.com/orglibs/driver-box/v2/pkg/luautil"
)

func TestUpdateConnectionsIsolation(t *testing.T) {
	p := &Plugin{connPool: map[string]closeableConnector{}}
	defer p.Destroy()
	cfg := config.DeviceConfig{Connections: map[string]interface{}{}, DeviceModels: []config.DeviceModel{{}}}
	for _, k := range []string{"line1", "line2"} {
		cfg.Connections[k] = map[string]interface{}{"enable": true, "address": "127.0.0.1:502", "mode": "tcp"}
		cfg.DeviceModels[0].Devices = append(cfg.DeviceModels[0].Devices, config.Device{ID: k, ConnectionKey: k, Properties: map[string]string{"unitID": "1"}})
	}
	accept := func() error { return nil }
	published := 0
	publish := func() { published++ }
	if err := p.UpdateConnections(cfg, []string{"line1", "line2"}, accept, publish); err != nil {
		t.Fatal(err)
	}
	a, b := p.connPool["line1"].(*connector), p.connPool["line2"].(*connector)
	if err := p.UpdateConnections(cfg, []string{"line1"}, nil, publish); err == nil || p.connPool["line1"] != a || a.close.Load() || published != 1 {
		t.Fatalf("nil commit accepted or disturbed pool: %v", err)
	}
	if err := p.UpdateConnections(cfg, []string{"line1"}, accept, nil); err == nil || p.connPool["line1"] != a || a.close.Load() || published != 1 {
		t.Fatalf("nil publish accepted or disturbed pool: %v", err)
	}
	reject := errors.New("persist failed")
	if err := p.UpdateConnections(cfg, []string{"line1"}, func() error { return reject }, publish); !errors.Is(err, reject) || published != 1 || p.connPool["line1"] != a || a.close.Load() {
		t.Fatalf("rollback failed %v", err)
	}
	if err := p.UpdateConnections(cfg, []string{"line1"}, accept, publish); err != nil {
		t.Fatal(err)
	}
	if !a.close.Load() || b.close.Load() || p.connPool["line2"] != b || p.connPool["line1"] == a || published != 2 {
		t.Fatal("did not isolate changes")
	}
	if err := p.UpdateConnections(cfg, []string{"line2", "line2"}, accept, publish); err == nil {
		t.Fatal("duplicate lock accepted")
	}
	delete(cfg.Connections, "line2")
	if err := p.UpdateConnections(cfg, []string{"line2"}, accept, publish); err != nil || !b.close.Load() || p.connPool["line2"] != nil {
		t.Fatalf("remove failed: %v", err)
	}
}

// Use the real scheduler, cache, encoding and export callbacks. Only the
// Modbus transport is replaced, so the first register read can be paused.
func liveFixture(t *testing.T, p *Plugin) (*connector, *reuseTestClient) {
	t.Helper()
	point, _ := driverbox.CoreCache().GetPointByDevice("A", "U")
	for k, v := range writeOnlyTestPoint("U", 2, "RW") {
		point[k] = v
	}
	point["bitLen"] = 1
	p.connPool = make(map[string]closeableConnector)
	for _, id := range []string{"A", "B"} {
		d, _ := driverbox.CoreCache().GetDevice(id)
		d.ConnectionKey = id
		d.Properties = map[string]string{"unitID": "1"}
		if err := driverbox.CoreCache().AddOrUpdateDevice(d); err != nil {
			t.Fatal(err)
		}
		conf := &ConnectionConfig{ScanInterval: "5ms", Retry: 1}
		conf.ConnectionKey = id
		p.connPool[id] = &connector{config: conf, client: &reuseTestClient{}, devices: map[uint8]*slaveDevice{1: {unitID: 1}}}
	}
	a := p.connPool["A"].(*connector)
	client := a.client.(*reuseTestClient)
	client.requestStarted = make(chan struct{})
	client.requestRelease = make(chan struct{})
	return a, client
}

func waitForDrain(t *testing.T, c *connector) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for c.activity.TryRLock() {
		c.activity.RUnlock()
		if time.Now().After(deadline) {
			t.Fatal("update did not start draining the active read")
		}
		runtime.Gosched()
	}
}

type liveExport struct {
	batchRecorder
	onData func()
}

func (e *liveExport) ExportTo(plugin.DeviceData) { e.onData() }

func TestLiveScanDrainsWithoutBlockingOtherConnections(t *testing.T) {
	p := &Plugin{}
	exporttest.Run(t, ProtocolName, p, func(_ *exporttest.Recorder) {
		a, client := liveFixture(t, p)
		started := client.requestStarted
		for _, name := range []string{"U", "I"} {
			g := &pointGroup{UnitID: 1, Address: 2, Quantity: 1, RegisterType: HoldingRegister, Points: []*Point{
				{Point: writeOnlyTestPoint(name, 2, "R"), DeviceId: "A", Address: 2, Quantity: 1, RegisterType: HoldingRegister, RawType: "Uint16"},
			}}
			a.devices[1].pointGroup = append(a.devices[1].pointGroup, g)
		}
		// Re-enter both affected and unaffected routes during export and publication.
		check := func() {
			if _, err := p.Connector("A"); !errors.Is(err, errConnectionUpdating) {
				t.Errorf("changing route accessible: %v", err)
			}
			if _, err := p.Connector("B"); err != nil {
				t.Errorf("unrelated route: %v", err)
			}
		}
		exported := make(chan struct{}, 2)
		driverbox.EnableExport(&liveExport{onData: func() { check(); exported <- struct{}{} }})
		var err error
		a.collectTask, err = a.initCollectTask(a.config)
		if err != nil || a.collectTask == nil {
			t.Fatalf("scan not started: %v", err)
		}
		select {
		case <-started:
		case <-time.After(2 * time.Second):
			t.Fatal("scan did not start")
		}
		done := make(chan error, 1)
		go func() {
			done <- p.UpdateConnections(config.DeviceConfig{}, []string{"A"}, func() error {
				check()
				if len(exported) == 0 {
					return errors.New("commit before synchronous export")
				}
				b, err := p.Connector("B")
				if err != nil {
					return err
				}
				encoded, err := b.Encode("B", plugin.WriteMode, plugin.PointData{PointName: "U", Value: 1})
				if err != nil {
					return err
				}
				return b.Send(encoded)
			}, check)
		}()
		waitForDrain(t, a)
		check()
		close(client.requestRelease)
		select {
		case err := <-done:
			if err != nil {
				t.Fatal(err)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("update or export callback deadlocked")
		}
		if client.requests != 2 || !a.close.Load() {
			t.Fatalf("scan did not drain both groups: %d", client.requests)
		}
		if got := p.connPool["B"].(*connector).client.(*reuseTestClient).requests; got != 2 {
			t.Fatalf("B bit read/write requests = %d", got)
		}
	})
}

func TestLiveBitEncodeDrainsBeforeCommit(t *testing.T) {
	p := &Plugin{}
	exporttest.Run(t, ProtocolName, p, func(_ *exporttest.Recorder) {
		a, client := liveFixture(t, p)
		started := client.requestStarted
		encoded := make(chan interface{}, 1)
		go func() {
			data, err := a.Encode("A", plugin.WriteMode, plugin.PointData{PointName: "U", Value: 1})
			if err != nil {
				t.Errorf("bit encode failed: %v", err)
			}
			encoded <- data
		}()
		select {
		case <-started:
		case <-time.After(2 * time.Second):
			t.Fatal("bit read did not start")
		}
		committed := make(chan struct{})
		done := make(chan error, 1)
		go func() {
			done <- p.UpdateConnections(config.DeviceConfig{}, []string{"A"}, func() error { close(committed); return nil }, func() {})
		}()
		waitForDrain(t, a)
		select {
		case <-committed:
			t.Fatal("committed during bit read")
		default:
		}
		close(client.requestRelease)
		if err := <-done; err != nil {
			t.Fatal(err)
		}
		if err := a.Send(<-encoded); err == nil {
			t.Fatal("stale write was accepted")
		}
		if _, err := a.Encode("A", plugin.WriteMode, plugin.PointData{PointName: "U", Value: 1}); err == nil {
			t.Fatal("encoded on retired connector")
		}
		if !a.writeEncodeMu.TryLock() {
			t.Fatal("failed write leaked encoder lock")
		}
		a.writeEncodeMu.Unlock()
		if client.requests != 1 {
			t.Fatalf("retired connector performed additional I/O: %d", client.requests)
		}
	})
}

func TestLiveCallbackPanicReleasesLocks(t *testing.T) {
	for _, phase := range []string{"commit", "publish"} {
		t.Run(phase, func(t *testing.T) {
			old := &connector{}
			p := &Plugin{connPool: map[string]closeableConnector{"A": old}}
			func() {
				defer func() {
					if recover() != phase {
						t.Fatal("callback panic did not propagate")
					}
				}()
				p.UpdateConnections(config.DeviceConfig{}, []string{"A"}, func() error {
					if phase == "commit" {
						panic(phase)
					}
					return nil
				}, func() { panic(phase) })
			}()
			if !p.updateMu.TryLock() {
				t.Fatal("update mutex still held")
			}
			p.updateMu.Unlock()
			if !old.activity.TryRLock() {
				t.Fatal("old activity lock still held")
			}
			old.activity.RUnlock()
			if p.changing["A"] {
				t.Fatal("route still blocked")
			}
			if phase == "commit" && (p.connPool["A"] != old || old.close.Load()) {
				t.Fatal("old route lost before swap")
			}
			if phase == "publish" && (p.connPool["A"] != nil || !old.close.Load()) {
				t.Fatal("retired route restored after swap")
			}
		})
	}
}

func TestPluginDestroyDoesNotSleepAndDrainsVirtual(t *testing.T) {
	start := time.Now()
	if err := (&Plugin{}).Destroy(); err != nil {
		t.Fatal(err)
	}
	if elapsed := time.Since(start); elapsed >= 200*time.Millisecond {
		t.Fatalf("empty plugin Destroy slept too long: %v", elapsed)
	}

	v := &connector{virtual: true}
	mockMu.Lock()
	p := &Plugin{connPool: map[string]closeableConnector{"sim": v}}
	done := make(chan error, 1)
	go func() {
		done <- p.Destroy()
	}()
	deadline := time.Now().Add(time.Second)
	for !v.close.Load() && time.Now().Before(deadline) {
		runtime.Gosched()
	}
	select {
	case err := <-done:
		mockMu.Unlock()
		t.Fatalf("Destroy returned while Lua was in use: %v", err)
	default:
	}
	mockMu.Unlock()
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(time.Second):
		t.Fatal("Destroy did not finish after virtual activity drained")
	}
	if !v.close.Load() {
		t.Fatal("virtual connector was not closed")
	}
}

func TestLiveVirtualDestroyFromExport(t *testing.T) {
	p := &Plugin{}
	exporttest.Run(t, ProtocolName, p, func(_ *exporttest.Recorder) {
		script := filepath.Join(t.TempDir(), "mock.lua")
		if err := os.WriteFile(script, []byte(`function mockRead(...) return "[42]" end`), 0600); err != nil {
			t.Fatal(err)
		}
		var err error
		ls, err = luautil.InitLuaVM(script)
		if err != nil {
			t.Fatal(err)
		}
		v := &connector{virtual: true, config: &ConnectionConfig{}}
		p.connPool = map[string]closeableConnector{"sim": v}
		driverbox.EnableExport(&liveExport{onData: func() { _ = p.Destroy() }})
		g := &pointGroup{UnitID: 1, RegisterType: HoldingRegister, Quantity: 1, Points: []*Point{{
			Point: config.Point{"name": "U"}, DeviceId: "A", RegisterType: HoldingRegister, Quantity: 1, RawType: ValueTypeUint16,
		}}}
		done := make(chan error, 1)
		go func() { done <- v.Send(command{Mode: plugin.ReadMode, Value: g}) }()
		select {
		case err := <-done:
			if err != nil || !v.close.Load() || ls != nil {
				t.Fatalf("destroy from synchronous export failed: %v", err)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("destroy blocked on its own export")
		}
	})
}

func reserveReverseTestAddr(t *testing.T) string {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("reserve tcp addr: %v", err)
	}
	addr := l.Addr().String()
	_ = l.Close()
	return addr
}

func reverseConnMap(addr string) map[string]interface{} {
	return map[string]interface{}{
		"enable":       true,
		"address":      addr,
		"mode":         "reverse_tcp",
		"scanInterval": "50ms",
		"identify": map[string]interface{}{
			"mode": identifyModeSingleDevice,
		},
	}
}

func TestReverseUpdateConnectionsLiveReloadAndIsolation(t *testing.T) {
	addrA := reserveReverseTestAddr(t)
	addrB := reserveReverseTestAddr(t)

	p := &Plugin{connPool: map[string]closeableConnector{}}
	defer p.Destroy()

	cfg := config.DeviceConfig{
		Connections: map[string]interface{}{
			"revA": reverseConnMap(addrA),
			"revB": reverseConnMap(addrB),
		},
		DeviceModels: []config.DeviceModel{{
			Model: config.Model{
				Name: "revModel",
				DevicePoints: []config.Point{
					writeOnlyTestPoint("p1", 0, "R"),
				},
			},
			Devices: []config.Device{
				{ID: "devA", ConnectionKey: "revA", Properties: map[string]string{"unitID": "1"}},
				{ID: "devB", ConnectionKey: "revB", Properties: map[string]string{"unitID": "1"}},
			},
		}},
	}
	accept := func() error { return nil }
	noop := func() {}

	if err := p.UpdateConnections(cfg, []string{"revA", "revB"}, accept, noop); err != nil {
		t.Fatalf("initial reverse UpdateConnections: %v", err)
	}
	oldA := p.connPool["revA"].(*reverseConnector)
	oldB := p.connPool["revB"].(*reverseConnector)

	// Connect real TCP clients to both reverse listeners.
	clientA, err := net.DialTimeout("tcp", addrA, time.Second)
	if err != nil {
		t.Fatalf("dial revA: %v", err)
	}
	defer clientA.Close()
	clientB, err := net.DialTimeout("tcp", addrB, time.Second)
	if err != nil {
		t.Fatalf("dial revB: %v", err)
	}
	defer clientB.Close()

	// Reject listen address conflict with an unchanged reverse connection before commit.
	conflictCfg := config.DeviceConfig{
		Connections: map[string]interface{}{
			"revA": reverseConnMap(addrA),
			"revB": reverseConnMap(addrB),
			"revC": reverseConnMap(addrB),
		},
		DeviceModels: []config.DeviceModel{{
			Model: config.Model{
				Name:         "revModel",
				DevicePoints: cfg.DeviceModels[0].DevicePoints,
			},
			Devices: append(append([]config.Device(nil), cfg.DeviceModels[0].Devices...),
				config.Device{ID: "devC", ConnectionKey: "revC", Properties: map[string]string{"unitID": "1"}}),
		}},
	}
	committed := false
	if err := p.UpdateConnections(conflictCfg, []string{"revC"}, func() error { committed = true; return nil }, noop); err == nil || committed {
		t.Fatalf("expected conflict error without commit, err=%v committed=%v", err, committed)
	}
	if p.connPool["revA"] != oldA || p.connPool["revB"] != oldB || oldA.closed.Load() || oldB.closed.Load() {
		t.Fatal("failed conflict update disturbed existing reverse connectors")
	}

	// Reload revA on the SAME port with an updated point address; revB must remain untouched.
	cfg.DeviceModels[0].DevicePoints = []config.Point{writeOnlyTestPoint("p1", 10, "R")}
	if err := p.UpdateConnections(cfg, []string{"revA"}, accept, noop); err != nil {
		t.Fatalf("same-port revA reload: %v", err)
	}
	newA := p.connPool["revA"].(*reverseConnector)
	if !oldA.closed.Load() || newA == oldA || p.connPool["revB"] != oldB || oldB.closed.Load() {
		t.Fatal("same-port reverse reload did not isolate revA from revB")
	}
	// Old clientA connection should be closed by oldA.Close().
	_ = clientA.SetReadDeadline(time.Now().Add(time.Second))
	if _, err := clientA.Read(make([]byte, 1)); err == nil {
		t.Fatal("expected old revA client connection to be closed")
	}
	// New revA listener should accept connections on the exact same port.
	clientA2, err := net.DialTimeout("tcp", addrA, time.Second)
	if err != nil {
		t.Fatalf("dial reloaded revA on same port: %v", err)
	}
	_ = clientA2.Close()

	// Swap listen addresses between revA and revB in a single batch update.
	cfg.Connections["revA"] = reverseConnMap(addrB)
	cfg.Connections["revB"] = reverseConnMap(addrA)
	if err := p.UpdateConnections(cfg, []string{"revA", "revB"}, accept, noop); err != nil {
		t.Fatalf("reverse port swap: %v", err)
	}
	if !newA.closed.Load() || !oldB.closed.Load() {
		t.Fatal("port swap did not close previous listeners")
	}
	for _, addr := range []string{addrA, addrB} {
		c, err := net.DialTimeout("tcp", addr, time.Second)
		if err != nil {
			t.Fatalf("dial swapped listener %s: %v", addr, err)
		}
		_ = c.Close()
	}

	// Removing revA must close its listener and release the port.
	delete(cfg.Connections, "revA")
	cfg.DeviceModels[0].Devices = []config.Device{
		{ID: "devB", ConnectionKey: "revB", Properties: map[string]string{"unitID": "1"}},
	}
	if err := p.UpdateConnections(cfg, []string{"revA"}, accept, noop); err != nil {
		t.Fatalf("remove revA: %v", err)
	}
	if p.connPool["revA"] != nil {
		t.Fatal("revA remained in connPool after removal")
	}
	checkFree, err := net.Listen("tcp", addrB)
	if err != nil {
		t.Fatalf("removed revA did not release port %s: %v", addrB, err)
	}
	_ = checkFree.Close()
}

func TestReverseLiveUpdateDrainsActivity(t *testing.T) {
	// Verify activity drain before commit on reverseConnector.
	rcConf := &ConnectionConfig{}
	rcConf.ConnectionKey = "rev1"
	rc := &reverseConnector{
		config: rcConf,
		stopCh: make(chan struct{}),
	}
	rc.activity.RLock()
	p := &Plugin{connPool: map[string]closeableConnector{"rev1": rc}}
	defer p.Destroy()

	committed := make(chan struct{})
	done := make(chan error, 1)
	go func() {
		done <- p.UpdateConnections(config.DeviceConfig{}, []string{"rev1"}, func() error {
			close(committed)
			return nil
		}, func() {})
	}()

	deadline := time.Now().Add(2 * time.Second)
	for rc.activity.TryRLock() {
		rc.activity.RUnlock()
		if time.Now().After(deadline) {
			t.Fatal("reverse update did not begin draining activity")
		}
		runtime.Gosched()
	}
	if err := rc.Send(command{}); !errors.Is(err, errConnectionUpdating) {
		t.Fatalf("Send during drain = %v, want errConnectionUpdating", err)
	}
	select {
	case <-committed:
		t.Fatal("committed before reverse activity drained")
	default:
	}
	rc.activity.RUnlock()
	if err := <-done; err != nil {
		t.Fatalf("reverse drain update failed: %v", err)
	}
	if !rc.closed.Load() {
		t.Fatal("old reverseConnector was not closed")
	}
}

func TestReverseBusyPortRecovery(t *testing.T) {
	for _, mode := range []string{"startup", "reload"} {
		t.Run(mode, func(t *testing.T) {
			p := &Plugin{connPool: map[string]closeableConnector{}}
			defer p.Destroy()
			blocker, err := net.Listen("tcp", "127.0.0.1:0")
			if err != nil {
				t.Fatalf("bind blocker: %v", err)
			}
			busyAddr := blocker.Addr().String()
			cfg := config.DeviceConfig{
				Connections: map[string]interface{}{"revBusy": reverseConnMap(busyAddr)},
				DeviceModels: []config.DeviceModel{{
					Model: config.Model{
						Name:         "m",
						DevicePoints: []config.Point{writeOnlyTestPoint("p1", 0, "R")},
					},
					Devices: []config.Device{{ID: "d1", ConnectionKey: "revBusy", Properties: map[string]string{"unitID": "1"}}},
				}},
			}
			if mode == "startup" {
				p.Initialize(cfg)
			} else if err := p.UpdateConnections(cfg, []string{"revBusy"}, func() error { return nil }, func() {}); err != nil {
				_ = blocker.Close()
				t.Fatalf("UpdateConnections on busy port: %v", err)
			}
			_ = blocker.Close()

			staged, ok := p.connPool["revBusy"].(*reverseConnector)
			if !ok {
				t.Fatal("temporarily busy listener was discarded")
			}
			retryDeadline := time.Now().Add(2 * time.Second)
			for staged.listenAddr() == nil {
				if time.Now().After(retryDeadline) {
					t.Fatal("reverse listener did not recover after port was freed")
				}
				time.Sleep(20 * time.Millisecond)
			}
			conn, err := net.DialTimeout("tcp", busyAddr, time.Second)
			if err != nil {
				t.Fatalf("dial recovered reverse listener: %v", err)
			}
			_ = conn.Close()
		})
	}
}

func TestReverseAddressValidationAndConflictNormalization(t *testing.T) {
	p := &Plugin{connPool: map[string]closeableConnector{}}
	defer p.Destroy()

	// Invalid hosts must be rejected before commit.
	for _, badAddr := range []string{"999.999.999.999:5020", "bad host:5020"} {
		cfg := config.DeviceConfig{
			Connections: map[string]interface{}{"revBad": reverseConnMap(badAddr)},
			DeviceModels: []config.DeviceModel{{
				Model: config.Model{
					Name:         "m",
					DevicePoints: []config.Point{writeOnlyTestPoint("p1", 0, "R")},
				},
				Devices: []config.Device{{ID: "d1", ConnectionKey: "revBad", Properties: map[string]string{"unitID": "1"}}},
			}},
		}
		committed := false
		if err := p.UpdateConnections(cfg, []string{"revBad"}, func() error { committed = true; return nil }, func() {}); err == nil || committed {
			t.Fatalf("expected invalid host %q rejected before commit, err=%v committed=%v", badAddr, err, committed)
		}
	}

	// Normalized port and IP conflicts.
	for _, pair := range [][2]string{
		{"0.0.0.0:0502", "0.0.0.0:502"},
		{":5020", "127.0.0.1:5020"},
		{"127.0.0.1:5020", "[::ffff:127.0.0.1]:5020"},
	} {
		if !reverseListenConflict(pair[0], pair[1]) {
			t.Fatalf("expected conflict between %q and %q", pair[0], pair[1])
		}
	}

	// Whitespace-padded listen address must be trimmed and bind cleanly.
	addr := reserveReverseTestAddr(t)
	paddedAddr := " " + addr + " "
	cfg := config.DeviceConfig{
		Connections: map[string]interface{}{"revTrim": reverseConnMap(paddedAddr)},
		DeviceModels: []config.DeviceModel{{
			Model: config.Model{
				Name:         "m",
				DevicePoints: []config.Point{writeOnlyTestPoint("p1", 0, "R")},
			},
			Devices: []config.Device{{ID: "d1", ConnectionKey: "revTrim", Properties: map[string]string{"unitID": "1"}}},
		}},
	}
	if err := p.UpdateConnections(cfg, []string{"revTrim"}, func() error { return nil }, func() {}); err != nil {
		t.Fatalf("UpdateConnections with padded address: %v", err)
	}
	rc := p.connPool["revTrim"].(*reverseConnector)
	if rc.config.Address != addr {
		t.Fatalf("expected trimmed address %q, got %q", addr, rc.config.Address)
	}
	conn, err := net.DialTimeout("tcp", addr, time.Second)
	if err != nil {
		t.Fatalf("dial trimmed reverse listener: %v", err)
	}
	_ = conn.Close()
}
