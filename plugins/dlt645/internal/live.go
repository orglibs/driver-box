package internal

import (
	"errors"
	"fmt"
	"sort"
	"sync/atomic"

	"github.com/orglibs/driver-box/v2/driverbox"
	"github.com/orglibs/driver-box/v2/pkg/config"
	"github.com/orglibs/driver-box/v2/pkg/convutil"
	"go.uber.org/zap"
)

var errConnectionUpdating = errors.New("dlt645 connection is being updated")

// UpdateConnections reloads only the changed DL/T645 connections while keeping
// unrelated serial sessions running.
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

// PrepareConnections validates and stages changing DL/T645 connections without
// touching existing serial ports until commit succeeds and old connections close.
// If a replacement serial port is temporarily unavailable on activation, it is
// logged and retried automatically on subsequent scan cycles (matching Initialize).
func (p *Plugin) PrepareConnections(cfg config.DeviceConfig, keys []string) (commitAndSwap func(), activate func(), abort func(), err error) {
	p.updateMu.Lock()
	staged := map[string]*connector{}
	var ready atomic.Bool
	var old []*connector
	var lockedOld []*connector
	changingSet := false

	cleanup := func() {
		defer p.updateMu.Unlock()
		for _, c := range staged {
			c.Close()
		}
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
	}
	// Preparation owns cleanup until the callbacks are handed to the caller.
	defer func() {
		if abort == nil {
			cleanup()
		}
	}()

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

	ports := map[string]string{}
	for _, key := range sortedKeys {
		raw, exists := cfg.Connections[key]
		if !exists || !config.HasDevice(key, cfg) {
			continue
		}
		conf := new(ConnectionConfig)
		if err := convutil.Struct(raw, conf); err != nil {
			return nil, nil, nil, fmt.Errorf("convert dlt645 connection %q: %w", key, err)
		}
		conf.ConnectionKey = key
		if !conf.Enable {
			continue
		}
		if !conf.Virtual {
			if err := validateSerialConfig(conf); err != nil {
				return nil, nil, nil, fmt.Errorf("invalid dlt645 connection %q: %w", key, err)
			}
		}
		conn := buildConnector(p, conf)
		staged[key] = conn
		for _, m := range cfg.DeviceModels {
			for _, d := range m.Devices {
				if d.ConnectionKey != key {
					continue
				}
				if err := conn.createPointGroup(conf, m, d); err != nil {
					return nil, nil, nil, fmt.Errorf("prepare dlt645 connection %q device %q: %w", key, d.ID, err)
				}
			}
		}
		if len(conn.devices) == 0 {
			delete(staged, key)
			conn.Close()
			continue
		}
		if !conn.virtual {
			portKey := normalizePortAddress(conf.Address)
			if other, ok := ports[portKey]; ok {
				return nil, nil, nil, fmt.Errorf("dlt645 connections %q and %q share port %q", other, key, conf.Address)
			}
			ports[portKey] = key
		}
		conn.liveReady = &ready
		conn.collectTask, err = conn.initCollectTask(conf)
		if err != nil {
			return nil, nil, nil, fmt.Errorf("schedule dlt645 connection %q: %w", key, err)
		}
	}

	if err := p.checkSerialPorts(ports, seen); err != nil {
		return nil, nil, nil, err
	}
	p.poolMu.Lock()
	if p.connPool == nil {
		p.poolMu.Unlock()
		return nil, nil, nil, errors.New("dlt645 plugin is not initialized")
	}
	for _, key := range sortedKeys {
		if existing, ok := p.connPool[key]; ok {
			old = append(old, existing)
		}
	}
	p.changing = seen
	changingSet = true
	p.poolMu.Unlock()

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
		for _, key := range sortedKeys {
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
			for _, key := range sortedKeys {
				c, ok := staged[key]
				if !ok {
					continue
				}
				if err := c.start(); err != nil {
					driverbox.Log().Error("start reloaded dlt645 connector error", zap.String("connection", key), zap.Error(err))
				}
			}
			ready.Store(true)
		}
	}
	return commitAndSwap, activate, abort, nil
}
