package internal

import (
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/orglibs/driver-box/v2/driverbox"
	"github.com/orglibs/driver-box/v2/driverbox/plugin"
	"github.com/orglibs/driver-box/v2/pkg/config"
	"github.com/orglibs/driver-box/v2/pkg/convutil"
	"github.com/orglibs/driver-box/v2/pkg/crontab"
	dlt "github.com/orglibs/driver-box/v2/plugins/dlt645/internal/core"
	"github.com/orglibs/driver-box/v2/plugins/dlt645/internal/core/dltcon"
	"go.uber.org/zap"
)

func buildConnector(p *Plugin, cf *ConnectionConfig) *connector {
	if cf.MinInterval == 0 {
		cf.MinInterval = 100
	}
	if cf.Retry == 0 {
		cf.Retry = 3
	}
	if cf.Timeout <= 0 {
		cf.Timeout = 1000
	}

	provider := dlt.NewClientProvider()
	provider.Address = cf.Address
	provider.BaudRate = int(cf.BaudRate)
	provider.DataBits = int(cf.DataBits)
	provider.Parity = cf.Parity
	provider.StopBits = int(cf.StopBits)
	provider.Timeout = time.Duration(cf.Timeout) * time.Millisecond

	client := dltcon.NewClient(provider)
	client.LogMode(cf.ProtocolLogEnabled)
	if cf.AutoReconnect {
		client.SetAutoReconnect(1)
	} else {
		client.SetAutoReconnect(0)
	}
	return &connector{
		config:  cf,
		plugin:  p,
		client:  client,
		virtual: cf.Virtual,
		devices: make(map[string]*slaveDevice),
	}
}

func (c *connector) start() error {
	c.mutex.Lock()
	defer c.mutex.Unlock()
	if c.virtual || c.client == nil || c.closed.Load() || c.started {
		return nil
	}
	// An offline by-id link can appear or change targets after preparation.
	if c.liveReady != nil || c.restorePending {
		key := c.config.ConnectionKey
		ports := map[string]string{normalizePortAddress(c.config.Address): key}
		if err := c.plugin.checkSerialPorts(ports, map[string]bool{key: true}); err != nil {
			c.restorePending = true
			return err
		}
	}
	if err := c.client.Start(); err != nil {
		c.restorePending = true
		return err
	}
	c.started = true
	c.restorePending = false
	return nil
}

func (c *connector) needsRestore() bool {
	c.mutex.Lock()
	defer c.mutex.Unlock()
	return c.restorePending
}

func newConnector(p *Plugin, cf *ConnectionConfig) (*connector, error) {
	conn := buildConnector(p, cf)
	err := conn.start()
	return conn, err
}

func (c *connector) initCollectTask(conf *ConnectionConfig) (*crontab.Future, error) {
	if !conf.Enable {
		driverbox.Log().Warn("dlt645 connection is disabled, ignore collect task", zap.String("key", c.config.ConnectionKey))
		return nil, nil
	}
	if len(c.devices) == 0 {
		driverbox.Log().Warn("dlt645 connection has no device to collect", zap.String("key", c.config.ConnectionKey))
		return nil, nil
	}

	scanInterval, err := crontab.ParseDurationOrDefault(conf.ScanInterval, time.Second)
	if err != nil {
		return nil, fmt.Errorf("invalid scanInterval: %w", err)
	}

	//注册定时采集任务
	return driverbox.AddFunc(scanInterval.String(), func() {
		if c.liveReady != nil && !c.liveReady.Load() {
			return
		}
		c.activity.Lock()
		defer c.activity.Unlock()
		if c.closed.Load() {
			return
		}
		if c.needsRestore() {
			if err := c.start(); err != nil {
				driverbox.Log().Error("retry dlt645 port open", zap.String("connection", conf.ConnectionKey), zap.Error(err))
				return
			}
		}
		//遍历所有通讯设备
		for unitID, device := range c.devices {
			if len(device.pointGroup) == 0 {
				driverbox.Log().Warn("device has none read point", zap.String("slaveId", unitID))
				continue
			}
			//批量遍历通讯设备下的点位，并将结果关联至物模型设备
			for i, group := range device.pointGroup {
				if c.closed.Load() {
					driverbox.Log().Warn("dlt645 connection is closed, ignore collect task!", zap.String("key", c.config.ConnectionKey))
					break
				}

				//采集时间未到
				if group.LatestTime.Add(group.Duration).After(time.Now()) {
					continue
				}

				driverbox.Log().Debug("timer read dlt645", zap.Any("group", i), zap.Any("latestTime", group.LatestTime), zap.Any("duration", group.Duration))
				bac := command{
					Mode:  plugin.ReadMode,
					Value: group,
				}
				if err := c.Send(bac); err != nil {
					driverbox.Log().Error("read error", zap.Any("connection", conf), zap.Any("group", group), zap.Error(err))
					//通讯失败，触发离线
					devices := make(map[string]interface{})
					for _, point := range group.Points {
						if devices[point.DeviceId] != nil {
							continue
						}
						devices[point.DeviceId] = point.Name
						_ = driverbox.Shadow().MayBeOffline(point.DeviceId)
					}
				}
				group.LatestTime = time.Now()
			}

		}
	})
}

// 普通启动保留所有能解析的点位。热更新调用方检查返回值，拒绝不完整的分组。
func (c *connector) createPointGroup(conf *ConnectionConfig, model config.DeviceModel, dev config.Device) error {
	groupIndex := 0
	var firstErr error
	if _, err := getMeterAddress(dev.Properties); err != nil {
		return err
	}
	points, selectionErr := model.PointsFor(dev)
	if selectionErr != nil {
		driverbox.Log().Error("invalid device point selection", zap.Error(selectionErr))
		return selectionErr
	}
	for _, point := range points {
		if point.ReadWrite() != config.ReadWrite_R && point.ReadWrite() != config.ReadWrite_RW {
			continue
		}
		ext, err := convToPointExtend(point)
		if err != nil {
			if firstErr == nil {
				firstErr = fmt.Errorf("invalid point %v: %w", point["name"], err)
			}
			continue
		}
		duration, err := time.ParseDuration(ext.Duration)
		if err != nil {
			driverbox.Log().Error("error dlt645 duration config", zap.String("deviceId", dev.ID), zap.Any("config", point), zap.Error(err))
			duration = time.Second
		}

		device, err := c.createDevice(dev.Properties)
		if err != nil {
			return err
		}

		ext.DeviceId = dev.ID
		device.pointGroup = append(device.pointGroup, &pointGroup{
			index:    groupIndex,
			Duration: duration,
			Quantity: ext.Quantity,
			Points: []*Point{
				ext,
			},
			SlaveId:   dev.Properties["slaveId"],
			DataMaker: ext.DataMaker,
		})
		groupIndex++
	}
	return firstErr
}

// Send 发送数据
func (c *connector) Send(data interface{}) (err error) {
	cmd := data.(command)
	switch cmd.Mode {
	// 读
	case plugin.ReadMode:
		group := cmd.Value.(*pointGroup)
		return c.sendReadCommand(group)
	case plugin.WriteMode:
	default:
		return errors.New("not support mode error")
	}

	return
}

// Release 释放资源
func (c *connector) Release() (err error) {
	return
}

func (c *connector) Close() {
	c.closed.Store(true)
	if c.collectTask != nil {
		c.collectTask.Disable()
	}
	c.mutex.Lock()
	defer c.mutex.Unlock()
	c.restorePending = false
	c.started = false
	if c.client != nil {
		_ = c.client.Close()
	}
}

// ensureInterval 确保与前一次IO至少间隔minInterval毫秒
func (c *connector) ensureInterval() {
	np := c.latestIoTime.Add(time.Duration(c.config.MinInterval) * time.Millisecond)
	if time.Now().Before(np) {
		time.Sleep(time.Until(np))
	}
	c.latestIoTime = time.Now()
}

func (c *connector) sendReadCommand(group *pointGroup) error {

	var value float64
	var err error
	if c.virtual {
		value = 0
	} else {
		value, err = c.read(group.SlaveId, group.DataMaker)
	}

	if err != nil {
		return err
	}
	// 保留本次读取的批次边界，由 Export 按设备合并点位。
	var batches []plugin.DeviceData
	for _, point := range group.Points {
		pointReadValue := plugin.PointReadValue{
			ID:        point.DeviceId,
			PointName: point.Name(),
			Value:     value,
		}
		res, err := c.Decode(pointReadValue)
		if err != nil {
			driverbox.Log().Error("error dlt645 callback", zap.Any("data", pointReadValue), zap.Error(err))
		} else {
			batches = append(batches, res...)
		}
	}
	driverbox.Export(batches)
	return nil
}

func (c *connector) resetCollectTime(group *pointGroup) {
	for _, device := range c.devices {
		if device.address == group.Address {
			for _, g := range device.pointGroup {
				g.LatestTime = time.Now().Add(-group.Duration)
			}
			break
		}
	}
}

func (c *connector) sendWriteCommand() error {
	return nil
}

// read 读操作
// 首次读取失败，将尝试重连 dlt645 连接
func (c *connector) read(address, dataMaker string) (values float64, err error) {
	readconfig := &dlt.Dlt645ConfigClient{MeterNumber: address, DataMarker: dataMaker}
	value, err := readconfig.SendMessageToSerial(c.client)
	if err != nil {
		driverbox.Log().Error("dlt645 client error", zap.Any("dlt645", c.config), zap.Error(err))
	}
	return value, err
}

// write 写操作
func (c *connector) write() (err error) {
	return
}

func convToPointExtend(extends config.Point) (*Point, error) {
	extend := new(Point)
	extend.Point = extends
	if err := convutil.Struct(extends, extend); err != nil {
		return nil, err
	}
	//未设置，则默认每秒采集一次
	if extend.Duration == "" {
		extend.Duration = "1s"
	}
	return extend, nil
}

func (c *connector) createDevice(properties map[string]string) (d *slaveDevice, err error) {
	address, err := getMeterAddress(properties)
	if err != nil {
		return nil, err
	}
	d, ok := c.devices[address]
	if ok {
		return d, nil
	}

	var group []*pointGroup
	d = &slaveDevice{
		address:    address,
		pointGroup: group,
	}
	c.devices[address] = d
	return d, nil
}

func getMeterAddress(properties map[string]string) (string, error) {
	address := properties["slaveId"]
	if strings.TrimSpace(address) == "" {
		return "", errors.New("missing dlt645 slaveId")
	}
	return address, nil
}
