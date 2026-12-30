package internal

import (
	"errors"
	"fmt"
	"sync/atomic"

	"github.com/orglibs/driver-box/v2/pkg/config"
	"github.com/orglibs/driver-box/v2/pkg/convutil"
)

var errConnectionUpdating = errors.New("modbus connection is being updated")

// UpdateConnections keeps unrelated sessions alive. A prepared scan cannot
// touch the wire before both the cache and application routes are published.
func (p *Plugin) UpdateConnections(cfg config.DeviceConfig, keys []string, commit func() error, publish func()) error {
	if commit == nil || publish == nil {
		return errors.New("commit and publish callbacks are required")
	}
	p.updateMu.Lock()
	defer p.updateMu.Unlock()
	staged := map[string]*connector{}
	var ready atomic.Bool
	defer func() {
		if !ready.Load() {
			for _, c := range staged {
				c.Close()
			}
		}
	}()
	temp := &Plugin{config: cfg}
	seen := map[string]bool{}
	for _, key := range keys {
		if key == "" || seen[key] {
			return errors.New("blank or duplicate connection key")
		}
		seen[key] = true
		raw, exists := cfg.Connections[key]
		if !exists || !config.HasDevice(key, cfg) {
			continue
		}
		conf := new(ConnectionConfig)
		if err := convutil.Struct(raw, conf); err != nil {
			return err
		}
		conf.ConnectionKey = key
		if !conf.Enable {
			continue
		}
		if conf.Mode == "reverse_tcp" {
			return errors.New("reverse listener requires a separate lifecycle")
		}
		if err := validateConnectionPoints(conf, cfg.DeviceModels); err != nil {
			return err
		}
		conn, err := newConnector(temp, conf)
		if err != nil {
			return err
		}
		if conn.virtual {
			return errors.New("live change of simulated Modbus connections unavailable")
		}
		for _, m := range cfg.DeviceModels {
			for _, d := range m.Devices {
				if d.ConnectionKey != key {
					continue
				}
				if _, err := getUnitId(d.Properties); err != nil {
					return err
				}
				conn.createPointGroup(conf, m, d)
			}
		}
		if len(conn.devices) == 0 {
			return fmt.Errorf("empty modbus connection %q", key)
		}
		conn.plugin = p
		conn.liveReady = &ready
		staged[key] = conn
		conn.collectTask, err = conn.initCollectTask(conf)
		if err != nil {
			return err
		}
	}

	// Block lookups only for changing routes. Never hold poolMu while waiting
	// for I/O or invoking a callback: exports can synchronously call Connector.
	old, err := p.beginUpdate(seen)
	if err != nil {
		return err
	}
	defer func() {
		p.poolMu.Lock()
		p.changing = nil
		p.poolMu.Unlock()
	}()
	for _, c := range old {
		c.activity.Lock()
		defer c.activity.Unlock()
	}
	if err := commit(); err != nil {
		return err
	}
	for _, c := range old {
		c.Close()
	}

	p.poolMu.Lock()
	for key := range seen {
		delete(p.connPool, key)
	}
	p.config = cfg
	for k, c := range staged {
		p.connPool[k] = c
	}
	p.poolMu.Unlock()

	// The pool now contains the new references, but both lookups and scans
	// stay gated while the device cache and host routes are switched.
	publish()
	ready.Store(true)
	return nil
}

func (p *Plugin) beginUpdate(keys map[string]bool) ([]*connector, error) {
	p.poolMu.Lock()
	defer p.poolMu.Unlock()
	if p.connPool == nil {
		return nil, errors.New("modbus plugin is not initialized")
	}
	old := make([]*connector, 0, len(keys))
	for key := range keys {
		if existing, ok := p.connPool[key]; ok {
			c, ok := existing.(*connector)
			if !ok {
				return nil, errors.New("connection is not reloadable")
			}
			old = append(old, c)
		}
	}
	p.changing = keys
	return old, nil
}
