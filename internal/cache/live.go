package cache

import (
	"fmt"
	"reflect"
	"sort"

	"github.com/orglibs/driver-box/v2/internal/shadow"
	"github.com/orglibs/driver-box/v2/pkg/config"
)

// This extension is optional. The hosting gateway serializes releases, owns
// persistence and selects the union of changed old/new connection keys.
type connectionUpdater interface {
	UpdateConnections(config.DeviceConfig, []string, func() error, func()) error
}

type stagedConnectionUpdater interface {
	PrepareConnections(config.DeviceConfig, []string) (commitAndSwap func(), activate func(), abort func(), err error)
}

type compiledPluginUpdate struct {
	name     string
	cfg      config.DeviceConfig
	keys     []string
	changed  map[string]bool
	models   map[string]cacheModel
	devices  map[string]cacheDevice
	preserve map[string]bool
	plugin   connectionUpdater
}

func (c *cache) compileUpdate(cfg config.DeviceConfig, keys []string) (*compiledPluginUpdate, error) {
	if err := cfg.ValidatePointSelections(); err != nil {
		return nil, err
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
			return nil, fmt.Errorf("duplicate or blank model %s", m.Name)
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
				return nil, fmt.Errorf("duplicate or blank device %s", d.ID)
			}
			if _, ok := cfg.Connections[d.ConnectionKey]; !ok {
				return nil, fmt.Errorf("missing connection %s", d.ConnectionKey)
			}
			d.PluginName, d.ModelName = name, m.Name
			compiled, err := compileDevice(d, m.Model)
			if err != nil {
				return nil, err
			}
			devices[d.ID] = compiled
		}
	}
	plugin, preserve, err := c.validateUpdate(cfg, changed, models, devices)
	if err != nil {
		return nil, err
	}
	return &compiledPluginUpdate{
		name:     name,
		cfg:      cfg,
		keys:     keys,
		changed:  changed,
		models:   models,
		devices:  devices,
		preserve: preserve,
		plugin:   plugin,
	}, nil
}

func (c *cache) applyCompiled(updates ...*compiledPluginUpdate) {
	c.mutex.Lock()
	defer c.mutex.Unlock()
	for _, u := range updates {
		c.applyCompiledLocked(u)
	}
}

func (c *cache) applyCompiledLocked(u *compiledPluginUpdate) {
	name := u.name
	for key, old := range c.connections {
		if old.pluginName == name && u.changed[key] {
			delete(c.connections, key)
		}
	}
	for key, conn := range u.cfg.Connections {
		if u.changed[key] {
			c.connections[key] = cacheConnection{pluginName: name, connection: conn}
		}
	}
	for key, old := range c.models {
		if old.pluginName == name {
			delete(c.models, key)
		}
	}
	for key, m := range u.models {
		c.models[key] = m
	}
	for id, old := range c.devices {
		if old.PluginName == name && u.changed[old.ConnectionKey] && !u.preserve[id] {
			delete(c.devices, id)
			_ = shadow.Shadow().DeleteDevice(id)
		}
	}
	for id, dev := range u.devices {
		if !u.changed[dev.ConnectionKey] {
			continue
		}
		c.devices[id] = dev
		if !u.preserve[id] {
			shadow.Shadow().AddDevice(id, dev.ModelName)
		}
	}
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
	u, err := c.compileUpdate(cfg, keys)
	if err != nil {
		return err
	}
	return u.plugin.UpdateConnections(cfg, keys, commit, func() {
		c.applyCompiled(u)
		publish()
	})
}

// Each plan was checked against the same old cache. Also check new names
// against each other before any plugin starts draining its connections.
func checkBatchOwners[T any](owners map[string]string, entries map[string]T, kind, name string) error {
	for key := range entries {
		if prev, exists := owners[key]; exists {
			return fmt.Errorf("duplicate %s %q in plugins %q and %q", kind, key, prev, name)
		}
		owners[key] = name
	}
	return nil
}

// UpdatePluginConnections atomically updates changed connections across one or
// more protocol plugins in a single commit/publish transaction.
func (c *cache) UpdatePluginConnections(configs []config.DeviceConfig, keys [][]string, commit func() error, publish func()) error {
	if commit == nil || publish == nil {
		return fmt.Errorf("commit and publish callbacks are required")
	}
	if len(configs) == 0 || len(configs) != len(keys) {
		return fmt.Errorf("mismatched plugin update configs and keys")
	}
	if len(configs) == 1 {
		return c.UpdateConnections(configs[0], keys[0], commit, publish)
	}
	if !c.liveMu.TryLock() {
		return fmt.Errorf("another connection update is in progress")
	}
	defer c.liveMu.Unlock()

	seenPlugins := make(map[string]bool, len(configs))
	connections, models, devices := map[string]string{}, map[string]string{}, map[string]string{}
	compiled := make([]*compiledPluginUpdate, 0, len(configs))
	for i := range configs {
		name := configs[i].PluginName
		if name == "" || seenPlugins[name] {
			return fmt.Errorf("blank or duplicate plugin %q in batch update", name)
		}
		seenPlugins[name] = true
		u, err := c.compileUpdate(configs[i], keys[i])
		if err != nil {
			return err
		}
		if err := checkBatchOwners(connections, u.cfg.Connections, "connection", name); err != nil {
			return err
		}
		if err := checkBatchOwners(models, u.models, "model", name); err != nil {
			return err
		}
		if err := checkBatchOwners(devices, u.devices, "device", name); err != nil {
			return err
		}
		compiled = append(compiled, u)
	}
	sort.Slice(compiled, func(i, j int) bool { return compiled[i].name < compiled[j].name })

	type prepared struct {
		commitAndSwap func()
		activate      func()
		abort         func()
	}
	staged := make([]prepared, 0, len(compiled))
	// A callback may panic. Release all plans still awaiting activation and
	// let the original panic propagate to the host.
	defer func() {
		for i := len(staged) - 1; i >= 0; i-- {
			staged[i].abort()
		}
	}()
	for _, u := range compiled {
		preparer, ok := u.plugin.(stagedConnectionUpdater)
		if !ok {
			return fmt.Errorf("plugin %q unavailable for batch live update", u.name)
		}
		swapFn, activateFn, abortFn, err := preparer.PrepareConnections(u.cfg, u.keys)
		if err != nil {
			return err
		}
		staged = append(staged, prepared{swapFn, activateFn, abortFn})
	}
	if err := commit(); err != nil {
		return err
	}
	for _, s := range staged {
		s.commitAndSwap()
	}
	c.applyCompiled(compiled...)
	publish()
	for len(staged) > 0 {
		staged[0].activate()
		staged = staged[1:]
	}
	return nil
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
