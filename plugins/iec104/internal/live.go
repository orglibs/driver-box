package internal

import (
	"errors"
	"fmt"
	"sort"
	"sync/atomic"

	"github.com/orglibs/driver-box/v2/driverbox"
	"github.com/orglibs/driver-box/v2/driverbox/plugin"
	"github.com/orglibs/driver-box/v2/pkg/config"
	"go.uber.org/zap"
)

var errConnectionUpdating = errors.New("iec104 connection is being updated")

// UpdateConnections reloads only the changed IEC104 connections while leaving
// unrelated sessions running untouched.
func (p *Plugin) UpdateConnections(cfg config.DeviceConfig, keys []string, commit func() error, publish func()) error {
	if commit == nil || publish == nil {
		return errors.New("commit and publish callbacks are required")
	}
	commitAndSwap, activate, abort, err := p.PrepareConnections(cfg, keys)
	if err != nil {
		return err
	}
	// abort is idempotent after activation. On panic, retire unpublished
	// resources and release the update lock before unwinding to the host.
	defer abort()
	if err := commit(); err != nil {
		return err
	}
	commitAndSwap()
	publish()
	activate()
	return nil
}

// PrepareConnections validates and stages changing IEC104 connections without
// dialing before commit and route publication complete.
func (p *Plugin) PrepareConnections(cfg config.DeviceConfig, keys []string) (commitAndSwap func(), activate func(), abort func(), err error) {
	p.updateMu.Lock()
	staged := map[string]*connector{}
	var old []*connector
	var lockedOld []*connector
	changingSet := false

	cleanup := func() {
		defer p.updateMu.Unlock()
		for _, c := range lockedOld {
			c.sendMu.Unlock()
		}
		lockedOld = nil
		if changingSet {
			p.mu.Lock()
			for key, c := range staged {
				if p.connections[key] == c {
					p.removeConnectionLocked(key)
				}
			}
			p.changing = nil
			p.mu.Unlock()
			changingSet = false
		}
		for _, c := range staged {
			_ = c.Close()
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

	p.mu.RLock()
	if p.connections == nil {
		p.mu.RUnlock()
		return nil, nil, nil, errors.New("iec104 plugin is not initialized")
	}
	unchangedDevices := make(map[string]string, len(p.devices))
	for devID, conn := range p.devices {
		if !seen[conn.settings.ConnectionKey] {
			unchangedDevices[devID] = conn.settings.ConnectionKey
		}
	}
	p.mu.RUnlock()

	stagedDevices := map[string]string{}
	for _, key := range sortedKeys {
		raw, exists := cfg.Connections[key]
		if !exists {
			continue
		}
		var base plugin.BaseConnection
		if err := convert(raw, &base); err != nil {
			return nil, nil, nil, fmt.Errorf("invalid IEC104 connection %q: %w", key, err)
		}
		if !base.Enable {
			continue
		}
		s, err := parseSettings(raw)
		if err != nil {
			return nil, nil, nil, fmt.Errorf("invalid IEC104 connection %q: %w", key, err)
		}
		s.ConnectionKey = key
		c, err := newConnector(s, cfg, driverbox.Export)
		if err != nil {
			return nil, nil, nil, fmt.Errorf("prepare IEC104 connection %q: %w", key, err)
		}
		if len(c.nodes) == 0 {
			_ = c.Close()
			continue
		}
		for devID := range c.nodes {
			if prev, dup := unchangedDevices[devID]; dup {
				_ = c.Close()
				return nil, nil, nil, fmt.Errorf("duplicate IEC104 device ID %q (also on %q)", devID, prev)
			}
			if prev, dup := stagedDevices[devID]; dup {
				_ = c.Close()
				return nil, nil, nil, fmt.Errorf("duplicate IEC104 device ID %q (also on %q)", devID, prev)
			}
			stagedDevices[devID] = key
		}
		staged[key] = c
	}

	p.mu.Lock()
	for _, key := range sortedKeys {
		if existing, ok := p.connections[key]; ok {
			old = append(old, existing)
		}
	}
	p.changing = seen
	changingSet = true
	p.mu.Unlock()

	for _, c := range old {
		c.sendMu.Lock()
		lockedOld = append(lockedOld, c)
	}

	var done atomic.Bool
	abort = func() {
		if done.CompareAndSwap(false, true) {
			cleanup()
		}
	}
	commitAndSwap = func() {
		// An export may already have encoded a request on any old session.
		// Invalidate all such requests under sendMu, then let them return
		// before Close waits for the export workers.
		for _, c := range lockedOld {
			c.cancel()
		}
		for _, c := range lockedOld {
			c.sendMu.Unlock()
		}
		lockedOld = nil
		for _, c := range old {
			_ = c.Close()
		}

		p.mu.Lock()
		for _, key := range sortedKeys {
			p.removeConnectionLocked(key)
		}
		for _, key := range sortedKeys {
			if c, ok := staged[key]; ok {
				p.connections[key] = c
				for devID := range c.nodes {
					p.devices[devID] = c
				}
			}
		}
		p.mu.Unlock()
	}
	activate = func() {
		if done.CompareAndSwap(false, true) {
			defer p.updateMu.Unlock()
			p.mu.Lock()
			p.changing = nil
			p.mu.Unlock()
			for _, key := range sortedKeys {
				c, ok := staged[key]
				if !ok {
					continue
				}
				if err := c.start(); err != nil {
					driverbox.Log().Error("start reloaded IEC104 connection", zap.String("connection", key), zap.Error(err))
				}
			}
		}
	}
	return commitAndSwap, activate, abort, nil
}

func (p *Plugin) removeConnectionLocked(key string) {
	if prev := p.connections[key]; prev != nil {
		for id := range prev.nodes {
			if p.devices[id] == prev {
				delete(p.devices, id)
			}
		}
		delete(p.connections, key)
	}
}
