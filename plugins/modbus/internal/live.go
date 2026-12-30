package internal

import (
	"errors"
	"fmt"
	"sort"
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
	commitAndSwap, activate, abort, err := p.PrepareConnections(cfg, keys)
	if err != nil {
		return err
	}
	defer abort()
	if err := commit(); err != nil {
		return err
	}
	commitAndSwap()
	// After swap the old routes are gone. Keep the committed routes usable
	// even if the host's publish callback panics. The panic still propagates.
	defer activate()
	publish()
	return nil
}

// PrepareConnections validates and stages changing Modbus connections while
// draining active I/O on old sessions. Callers must invoke either
// commitAndSwap+activate or abort.
func (p *Plugin) PrepareConnections(cfg config.DeviceConfig, keys []string) (commitAndSwap func(), activate func(), abort func(), err error) {
	p.updateMu.Lock()
	staged := map[string]*connector{}
	var ready atomic.Bool
	var old []*connector
	var lockedOld []*connector
	changingSet := false

	cleanup := func() {
		defer p.updateMu.Unlock()
		for _, c := range lockedOld {
			c.activity.Unlock()
		}
		lockedOld = nil
		if changingSet {
			p.poolMu.Lock()
			// Only a failed publication can leave staged entries in the pool.
			for key, c := range staged {
				if p.connPool[key] == c {
					delete(p.connPool, key)
				}
			}
			p.changing = nil
			p.poolMu.Unlock()
			changingSet = false
		}
		for _, c := range staged {
			c.Close()
		}
	}
	// Preparation owns cleanup until the callbacks are handed to the caller.
	defer func() {
		if abort == nil {
			cleanup()
		}
	}()

	temp := &Plugin{config: cfg}
	seen := map[string]bool{}
	sortedKeys := make([]string, 0, len(keys))
	for _, key := range keys {
		if key == "" || seen[key] {
			return nil, nil, nil, errors.New("blank or duplicate connection key")
		}
		seen[key] = true
		sortedKeys = append(sortedKeys, key)
	}
	sort.Strings(sortedKeys)

	for _, key := range sortedKeys {
		raw, exists := cfg.Connections[key]
		if !exists || !config.HasDevice(key, cfg) {
			continue
		}
		conf := new(ConnectionConfig)
		if err := convutil.Struct(raw, conf); err != nil {
			return nil, nil, nil, err
		}
		conf.ConnectionKey = key
		if !conf.Enable {
			continue
		}
		if conf.Mode == "reverse_tcp" {
			return nil, nil, nil, errors.New("reverse listener requires a separate lifecycle")
		}
		if err := validateConnectionPoints(conf, cfg.DeviceModels); err != nil {
			return nil, nil, nil, err
		}
		conn, err := newConnector(temp, conf)
		if err != nil {
			return nil, nil, nil, err
		}
		staged[key] = conn
		if conn.virtual {
			return nil, nil, nil, errors.New("live change of simulated Modbus connections unavailable")
		}
		for _, m := range cfg.DeviceModels {
			for _, d := range m.Devices {
				if d.ConnectionKey != key {
					continue
				}
				if _, err := getUnitId(d.Properties); err != nil {
					return nil, nil, nil, err
				}
				conn.createPointGroup(conf, m, d)
			}
		}
		if len(conn.devices) == 0 {
			return nil, nil, nil, fmt.Errorf("empty modbus connection %q", key)
		}
		conn.plugin = p
		conn.liveReady = &ready
		conn.collectTask, err = conn.initCollectTask(conf)
		if err != nil {
			return nil, nil, nil, err
		}
	}

	// Block lookups only for changing routes. Never hold poolMu while waiting
	// for I/O or invoking a callback: exports can synchronously call Connector.
	old, err = p.beginUpdate(sortedKeys, seen)
	if err != nil {
		return nil, nil, nil, err
	}
	changingSet = true
	for _, c := range old {
		c.activity.Lock()
		lockedOld = append(lockedOld, c)
	}

	var done atomic.Bool
	abort = func() {
		if done.CompareAndSwap(false, true) {
			cleanup()
		}
	}
	commitAndSwap = func() {
		for _, c := range old {
			c.Close()
		}
		for _, c := range lockedOld {
			c.activity.Unlock()
		}
		lockedOld = nil

		p.poolMu.Lock()
		for key := range seen {
			delete(p.connPool, key)
		}
		p.config = cfg
		for k, c := range staged {
			p.connPool[k] = c
		}
		p.poolMu.Unlock()
	}
	activate = func() {
		if done.CompareAndSwap(false, true) {
			defer p.updateMu.Unlock()
			p.poolMu.Lock()
			p.changing = nil
			p.poolMu.Unlock()
			ready.Store(true)
		}
	}
	return commitAndSwap, activate, abort, nil
}

func (p *Plugin) beginUpdate(sortedKeys []string, keys map[string]bool) ([]*connector, error) {
	p.poolMu.Lock()
	defer p.poolMu.Unlock()
	if p.connPool == nil {
		return nil, errors.New("modbus plugin is not initialized")
	}
	old := make([]*connector, 0, len(sortedKeys))
	for _, key := range sortedKeys {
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
