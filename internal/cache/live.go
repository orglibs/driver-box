package cache

import (
	"fmt"
	"reflect"

	"github.com/orglibs/driver-box/v2/internal/shadow"
	"github.com/orglibs/driver-box/v2/pkg/config"
)

// This extension is optional. The hosting gateway serializes releases, owns
// persistence and selects the union of changed old/new connection keys.
type connectionUpdater interface {
	UpdateConnections(config.DeviceConfig, []string, func() error, func()) error
}

// UpdateConnections compiles immutable cache entries before touching the running
// plugin. Once old tasks are quiescent, commit can still reject the entire plan.
func (c *cache) UpdateConnections(cfg config.DeviceConfig, keys []string, commit func() error, publish func()) error {
	if commit == nil || publish == nil {
		return fmt.Errorf("commit and publish callbacks are required")
	}
	if !c.liveMu.TryLock() {
		return fmt.Errorf("another connection update is in progress")
	}
	defer c.liveMu.Unlock()
	if err := cfg.ValidatePointSelections(); err != nil {
		return err
	}
	name := cfg.PluginName
	changed := map[string]bool{}
	for _, k := range keys {
		changed[k] = true
	}
	models := map[string]cacheModel{}
	devices := map[string]cacheDevice{}
	for _, m := range cfg.DeviceModels {
		if _, dup := models[m.Name]; dup || m.Name == "" {
			return fmt.Errorf("duplicate or blank model %s", m.Name)
		}
		points := map[string]*config.Point{}
		for i := range m.DevicePoints {
			p := &m.DevicePoints[i]
			checkPoint(&m.Model, p)
			points[p.Name()] = p
		}
		models[m.Name] = cacheModel{Model: m.Model, pluginName: name, points: points}
		for _, d := range m.Devices {
			if _, dup := devices[d.ID]; dup || d.ID == "" {
				return fmt.Errorf("duplicate or blank device %s", d.ID)
			}
			if _, ok := cfg.Connections[d.ConnectionKey]; !ok {
				return fmt.Errorf("missing connection %s", d.ConnectionKey)
			}
			d.PluginName, d.ModelName = name, m.Name
			compiled, err := compileDevice(d, m.Model)
			if err != nil {
				return err
			}
			devices[d.ID] = compiled
		}
	}
	plugin, preserve, err := c.validateUpdate(cfg, changed, models, devices)
	if err != nil {
		return err
	}
	return plugin.UpdateConnections(cfg, keys, commit, func() {
		c.mutex.Lock()
		for key, old := range c.connections {
			if old.pluginName == name && changed[key] {
				delete(c.connections, key)
			}
		}
		for key, conn := range cfg.Connections {
			if changed[key] {
				c.connections[key] = cacheConnection{pluginName: name, connection: conn}
			}
		}
		for key, old := range c.models {
			if old.pluginName == name {
				delete(c.models, key)
			}
		}
		for key, m := range models {
			c.models[key] = m
		}
		for id, old := range c.devices {
			if old.PluginName == name && changed[old.ConnectionKey] && !preserve[id] {
				delete(c.devices, id)
				_ = shadow.Shadow().DeleteDevice(id)
			}
		}
		for id, dev := range devices {
			if !changed[dev.ConnectionKey] {
				continue
			}
			c.devices[id] = dev
			if !preserve[id] {
				shadow.Shadow().AddDevice(id, dev.ModelName)
			}
		}
		c.mutex.Unlock()
		publish()
	})
}

// validateUpdate checks both sides of a move or removal. Compare each shared
// model once, even if hundreds of devices use the same point table.
func (c *cache) validateUpdate(cfg config.DeviceConfig, changed map[string]bool, models map[string]cacheModel, devices map[string]cacheDevice) (connectionUpdater, map[string]bool, error) {
	c.mutex.RLock()
	defer c.mutex.RUnlock()
	name := cfg.PluginName
	plugin, ok := c.plugins[name].plugin.(connectionUpdater)
	if !ok {
		return nil, nil, fmt.Errorf("plugin %q unavailable for live update", name)
	}
	sameConn := make(map[string]bool, len(cfg.Connections))
	for key, next := range cfg.Connections {
		old, exists := c.connections[key]
		if exists && old.pluginName != name {
			return nil, nil, fmt.Errorf("connection %q belongs to another plugin", key)
		}
		sameConn[key] = exists && reflect.DeepEqual(old.connection, next)
		if !changed[key] && !sameConn[key] {
			return nil, nil, fmt.Errorf("missing update key for new or modified connection %q", key)
		}
	}
	for key, old := range c.connections {
		if _, exists := cfg.Connections[key]; old.pluginName == name && !exists && !changed[key] {
			return nil, nil, fmt.Errorf("missing update key for removed connection %q", key)
		}
	}
	sameModel := make(map[string]bool, len(models))
	for key, next := range models {
		old, exists := c.models[key]
		if exists && old.pluginName != name {
			return nil, nil, fmt.Errorf("model %q belongs to another plugin", key)
		}
		sameModel[key] = exists && reflect.DeepEqual(old.Model, next.Model)
	}
	preserve := map[string]bool{}
	for id, next := range devices {
		old, exists := c.devices[id]
		if exists && old.PluginName != name {
			return nil, nil, fmt.Errorf("device %q belongs to another plugin", id)
		}
		if exists && sameConn[next.ConnectionKey] && sameModel[next.ModelName] && reflect.DeepEqual(old.Device, next.Device) {
			preserve[id] = true
		} else if !changed[next.ConnectionKey] {
			return nil, nil, fmt.Errorf("missing update key %q for device %q or its model", next.ConnectionKey, id)
		}
	}
	for id, old := range c.devices {
		if old.PluginName == name && !changed[old.ConnectionKey] && !preserve[id] {
			return nil, nil, fmt.Errorf("missing update key %q for previous device %q", old.ConnectionKey, id)
		}
	}
	return plugin, preserve, nil
}
