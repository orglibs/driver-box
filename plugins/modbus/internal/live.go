package internal

import (
	"errors"
	"fmt"
	"net"
	"reflect"
	"sort"
	"strconv"
	"strings"
	"sync/atomic"

	"github.com/orglibs/driver-box/v2/pkg/config"
	"github.com/orglibs/driver-box/v2/pkg/convutil"
	"github.com/orglibs/driver-box/v2/pkg/crontab"
)

var errConnectionUpdating = errors.New("modbus connection is being updated")

type liveConnector interface {
	closeableConnector
	lockActivity()
	unlockActivity()
	activateLive()
}

func (c *connector) lockActivity()   { c.activity.Lock() }
func (c *connector) unlockActivity() { c.activity.Unlock() }
func (c *connector) activateLive()   {}

func (rc *reverseConnector) lockActivity()   { rc.activity.Lock() }
func (rc *reverseConnector) unlockActivity() { rc.activity.Unlock() }
func (rc *reverseConnector) activateLive()   { rc.Start() }

// reverseListenConflict reports whether two reverse TCP listen addresses would
// compete for the same local port. Port 0 requests an ephemeral OS port.
func reverseListenConflict(a, b string) bool {
	ta, errA := parseReverseListenAddr(a)
	tb, errB := parseReverseListenAddr(b)
	if errA == nil && errB == nil {
		if ta.Port != tb.Port || ta.Port == 0 {
			return false
		}
		if len(ta.IP) == 0 || ta.IP.IsUnspecified() || len(tb.IP) == 0 || tb.IP.IsUnspecified() {
			return true
		}
		return ta.IP.Equal(tb.IP)
	}
	hostA, portTextA, errA := net.SplitHostPort(strings.TrimSpace(a))
	hostB, portTextB, errB := net.SplitHostPort(strings.TrimSpace(b))
	if errA != nil || errB != nil {
		return false
	}
	portA, errA := strconv.Atoi(portTextA)
	portB, errB := strconv.Atoi(portTextB)
	if errA != nil || errB != nil || portA != portB || portA == 0 {
		return false
	}
	isWildcard := func(h string) bool {
		return h == "" || h == "0.0.0.0" || h == "::"
	}
	if isWildcard(hostA) || isWildcard(hostB) {
		return true
	}
	ipA, ipB := net.ParseIP(hostA), net.ParseIP(hostB)
	if ipA != nil && ipB != nil {
		return ipA.Equal(ipB)
	}
	return strings.EqualFold(hostA, hostB)
}

// UpdateConnections keeps unrelated sessions alive. A prepared scan or reverse
// listener cannot touch the wire before both the cache and application routes
// are published.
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

// PrepareConnections validates and stages changing Modbus connections (both
// forward and reverse_tcp) while draining active I/O on old sessions. Callers
// must invoke either commitAndSwap+activate or abort.
func (p *Plugin) PrepareConnections(cfg config.DeviceConfig, keys []string) (commitAndSwap func(), activate func(), abort func(), err error) {
	type reverseInPlacePlan struct {
		existing        *reverseConnector
		staged          *reverseConnector
		newCollectTask  *crontab.Future
		hasReadGroups   bool
		restoreSessions map[*reverseSession]func()
	}

	p.updateMu.Lock()
	staged := map[string]liveConnector{}
	stagedReverseAddrs := map[string]string{}
	inPlace := map[string]*reverseInPlacePlan{}
	var ready atomic.Bool
	var oldByKey map[string]liveConnector
	var lockedOld []liveConnector
	changingSet := false

	cleanup := func() {
		defer p.updateMu.Unlock()
		p.pendingShadowRestore = nil
		for _, plan := range inPlace {
			if plan.newCollectTask != nil {
				plan.newCollectTask.Disable()
			}
		}
		for _, c := range lockedOld {
			c.unlockActivity()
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
		if err := validateConnectionPoints(conf, cfg.DeviceModels); err != nil {
			return nil, nil, nil, err
		}
		if conf.Mode == "reverse_tcp" {
			for otherKey, otherAddr := range stagedReverseAddrs {
				if reverseListenConflict(otherAddr, conf.Address) {
					return nil, nil, nil, fmt.Errorf("modbus reverse connections %q and %q share listen address %q", otherKey, key, conf.Address)
				}
			}
			rc, err := newStagedReverseConnector(p, conf)
			if err != nil {
				return nil, nil, nil, err
			}
			staged[key] = rc
			for _, m := range cfg.DeviceModels {
				for _, d := range m.Devices {
					if d.ConnectionKey != key {
						continue
					}
					if err := rc.addDeviceStrict(m, d); err != nil {
						return nil, nil, nil, err
					}
				}
			}
			if len(rc.devicesMeta) == 0 {
				return nil, nil, nil, fmt.Errorf("empty modbus reverse connection %q", key)
			}
			if err := rc.validateDeviceBinding(); err != nil {
				return nil, nil, nil, err
			}
			rc.liveReady = &ready
			rc.collectTask, err = rc.initCollectTask()
			if err != nil {
				return nil, nil, nil, err
			}
			stagedReverseAddrs[key] = conf.Address
			continue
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
	oldByKey, err = p.beginUpdate(sortedKeys, seen, stagedReverseAddrs)
	if err != nil {
		return nil, nil, nil, err
	}
	changingSet = true
	for _, key := range sortedKeys {
		if c, ok := oldByKey[key]; ok {
			c.lockActivity()
			lockedOld = append(lockedOld, c)
		}
	}
	// When a reverse_tcp connection's transport/listener config is unchanged,
	// swap its device metadata and point groups in place so the TCP listener
	// and active client sessions stay connected without interruption.
	for _, key := range sortedKeys {
		oldRC, okOld := oldByKey[key].(*reverseConnector)
		stagedRC, okStaged := staged[key].(*reverseConnector)
		if !okOld || !okStaged || oldRC.closed.Load() || !reflect.DeepEqual(oldRC.config, stagedRC.config) {
			continue
		}
		// Old scans are drained. Carry forward only scheduling state, keeping
		// the freshly compiled points and the old configuration independent.
		for id, groups := range stagedRC.devicePointGroups {
			if oldDev, ok := oldRC.devicesMeta[id]; ok && reflect.DeepEqual(oldDev, stagedRC.devicesMeta[id]) {
				preserveReverseSchedule(oldRC.devicePointGroups[id], groups)
			}
		}
		hasReadGroups := stagedRC.hasReadGroups()
		var newTask *crontab.Future
		if hasReadGroups && oldRC.collectTask == nil {
			newTask, err = oldRC.newCollectTask()
			if err != nil {
				return nil, nil, nil, err
			}
		}
		inPlace[key] = &reverseInPlacePlan{
			existing:       oldRC,
			staged:         stagedRC,
			newCollectTask: newTask,
			hasReadGroups:  hasReadGroups,
		}
	}

	var done atomic.Bool
	abort = func() {
		if done.CompareAndSwap(false, true) {
			cleanup()
		}
	}
	commitAndSwap = func() {
		for _, key := range sortedKeys {
			if plan, ok := inPlace[key]; ok {
				plan.staged.Close()
				plan.existing.liveReady = &ready
				plan.restoreSessions = plan.existing.applyInPlace(
					plan.staged.devicesMeta,
					plan.staged.devicePointGroups,
					plan.newCollectTask,
					plan.hasReadGroups,
				)
				plan.newCollectTask = nil
				continue
			}
			if c, ok := oldByKey[key]; ok {
				c.Close()
			}
		}
		for _, c := range lockedOld {
			c.unlockActivity()
		}
		lockedOld = nil

		p.poolMu.Lock()
		for key := range seen {
			if _, ok := inPlace[key]; ok {
				continue
			}
			delete(p.connPool, key)
		}
		p.config = cfg
		for k, c := range staged {
			if _, ok := inPlace[k]; ok {
				continue
			}
			p.connPool[k] = c
		}
		p.poolMu.Unlock()
		if len(inPlace) > 0 {
			p.pendingShadowRestore = func() {
				for _, key := range sortedKeys {
					if plan, ok := inPlace[key]; ok {
						plan.existing.restoreActiveSessionsOnline(plan.restoreSessions)
					}
				}
			}
		}
	}
	activate = func() {
		if done.CompareAndSwap(false, true) {
			defer p.updateMu.Unlock()
			p.pendingShadowRestore = nil
			p.poolMu.Lock()
			p.changing = nil
			p.poolMu.Unlock()
			for _, key := range sortedKeys {
				if plan, ok := inPlace[key]; ok {
					plan.existing.restoreActiveSessionsOnline(plan.restoreSessions)
					continue
				}
				if c, ok := staged[key]; ok {
					c.activateLive()
				}
			}
			ready.Store(true)
		}
	}
	return commitAndSwap, activate, abort, nil
}

// RestoreLiveShadow restores preserved Shadow connection health right after the
// core cache replaces Shadow entries and before the host's publish callback
// reads Shadow online state (e.g. for northbound IEC104 online points).
// Called on the update goroutine while updateMu is held.
func (p *Plugin) RestoreLiveShadow() {
	if p.pendingShadowRestore != nil {
		p.pendingShadowRestore()
	}
}

func (p *Plugin) beginUpdate(sortedKeys []string, keys map[string]bool, stagedReverseAddrs map[string]string) (map[string]liveConnector, error) {
	p.poolMu.Lock()
	defer p.poolMu.Unlock()
	if p.connPool == nil {
		return nil, errors.New("modbus plugin is not initialized")
	}
	if len(stagedReverseAddrs) > 0 {
		for existingKey, existing := range p.connPool {
			if keys[existingKey] {
				continue
			}
			rc, ok := existing.(*reverseConnector)
			if !ok || rc.config == nil {
				continue
			}
			for stagedKey, stagedAddr := range stagedReverseAddrs {
				if reverseListenConflict(rc.config.Address, stagedAddr) {
					return nil, fmt.Errorf("modbus reverse connections %q and %q share listen address %q", existingKey, stagedKey, stagedAddr)
				}
			}
		}
	}
	old := make(map[string]liveConnector, len(sortedKeys))
	for _, key := range sortedKeys {
		if existing, ok := p.connPool[key]; ok {
			c, ok := existing.(liveConnector)
			if !ok {
				return nil, errors.New("connection is not reloadable")
			}
			old[key] = c
		}
	}
	p.changing = keys
	return old, nil
}

// A changed read plan must be sampled immediately, even if the old registers
// were in backoff. Compare all groups before copying any scheduling state.
func preserveReverseSchedule(old, next []*pointGroup) {
	if len(old) != len(next) {
		return
	}
	for i, a := range old {
		b := next[i]
		if a.UnitID != b.UnitID || a.RegisterType != b.RegisterType || a.Address != b.Address ||
			a.Quantity != b.Quantity || a.Duration != b.Duration || !reflect.DeepEqual(a.Points, b.Points) {
			return
		}
	}
	for i, a := range old {
		next[i].LatestTime = a.LatestTime
		next[i].TimeOutCount = a.TimeOutCount
	}
}
