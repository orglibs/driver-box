package internal

import (
	"encoding/binary"
	"errors"
	"fmt"
	"log"
	"math"
	"strconv"
	"strings"
	"time"

	"github.com/orglibs/driver-box/v2/driverbox"
	"github.com/orglibs/driver-box/v2/driverbox/plugin"
	"github.com/orglibs/driver-box/v2/internal/logger"
	"github.com/orglibs/driver-box/v2/pkg/config"
	"github.com/orglibs/driver-box/v2/pkg/convutil"
	"github.com/orglibs/driver-box/v2/pkg/crontab"
	"github.com/simonvetter/modbus"
	"github.com/spf13/cast"
	"go.uber.org/zap"
)

func newConnector(p *Plugin, cf *ConnectionConfig) (*connector, error) {
	if cf.ServerTLS != "" || cf.ClientTLS != "" {
		return nil, errors.New("serverTls and clientTls are only supported in reverse_tcp mode")
	}
	if cf.MinInterval == 0 {
		cf.MinInterval = 100
	}
	if cf.Retry == 0 {
		cf.Retry = 3
	}
	if cf.Timeout <= 0 {
		cf.Timeout = 1000
	}
	if cf.BatchReadLen == 0 {
		cf.BatchReadLen = 32
	}

	client, err := modbus.NewClient(&modbus.ClientConfiguration{
		URL:      fmt.Sprintf("%s://%s", cf.Mode, cf.Address),
		Logger:   log.New(logger.ProtocolOutput("MODBUS"), "", 0),
		Speed:    cf.BaudRate,
		DataBits: cf.DataBits,
		Parity:   cf.Parity,
		StopBits: cf.StopBits,
		Timeout:  time.Duration(cf.Timeout) * time.Millisecond,
	})
	conn := &connector{
		config:  cf,
		plugin:  p,
		client:  client,
		virtual: cf.Virtual || config.IsVirtual(),
		devices: make(map[uint8]*slaveDevice),
	}

	return conn, err
}

func (c *connector) initCollectTask(conf *ConnectionConfig) (*crontab.Future, error) {
	readGroups := 0
	for _, device := range c.devices {
		readGroups += len(device.pointGroup)
	}
	if readGroups == 0 {
		return nil, nil
	}
	scanInterval, err := crontab.ParseDurationOrDefault(conf.ScanInterval, time.Second)
	if err != nil {
		return nil, fmt.Errorf("invalid scanInterval: %w", err)
	}

	//注册定时采集任务
	return driverbox.AddFunc(scanInterval.String(), func() {
		c.activity.RLock()
		defer c.activity.RUnlock()
		if !c.close.Load() && (c.liveReady == nil || c.liveReady.Load()) {
			c.collectOnce(conf)
		}
	})
}

// collectOnce preserves the scheduler's read/backoff decisions; diagnostics are
// flushed even when every due group yields to a write.
func (c *connector) collectOnce(conf *ConnectionConfig) {
	defer func() { c.collectLog.flush(driverbox.Log(), conf.ConnectionKey, time.Now()) }()
	//遍历所有通讯设备
	for _, device := range c.devices {
		if len(device.pointGroup) == 0 {
			continue
		}
		//批量遍历通讯设备下的点位，并将结果关联至物模型设备
		for i, group := range device.pointGroup {
			if c.close.Load() {
				driverbox.Log().Warn("modbus connection is closed, ignore collect task!", zap.String("key", c.config.ConnectionKey))
				return
			}

			duration := group.Duration
			if group.TimeOutCount > 0 {
				duration = duration * time.Duration(1<<group.TimeOutCount)
				//最大不超过一分钟
				if duration > time.Minute {
					duration = time.Minute
				} else if duration < 0 { //溢出，重置
					group.TimeOutCount = 0
					duration = group.Duration
				}
			}
			//采集时间未到
			if group.LatestTime.Add(duration).After(time.Now()) {
				continue
			}

			//最近发生过写操作，推测当前时段可能存在其他设备的写入需求，采集任务主动避让
			if c.writeSemaphore.Load() > 0 || c.latestWriteTime.Add(time.Duration(conf.MinInterval)).After(time.Now()) {
				c.collectLog.deferRead(group, time.Now())
				continue
			}

			driverbox.Log().Debug("timer read modbus", zap.Any("group", i), zap.Any("latestTime", group.LatestTime), zap.Any("duration", group.Duration))
			// The scan already owns the activity read lock. A nested RLock
			// would wait forever if an update queued a writer between groups.
			if openFailed, err := c.readGroup(group); err != nil {
				// Open failures are already reported once per connection.
				if !openFailed {
					c.collectLog.readFailed(driverbox.Log(), conf.ConnectionKey, group, err, time.Now())
				}
				//发生读超时，设备可能离线或者当前group点位配置有问题。将当前group的采集时间设置为未来值，跳过数个采集周期
				if errors.Is(err, modbus.ErrRequestTimedOut) {
					group.TimeOutCount += 1
				}
				//通讯失败，触发离线
				devices := make(map[string]interface{})
				for _, point := range group.Points {
					if devices[point.DeviceId] != nil {
						continue
					}
					devices[point.DeviceId] = point.Name
					_ = driverbox.Shadow().MayBeOffline(point.DeviceId)
				}
			} else {
				group.TimeOutCount = 0
			}
			group.LatestTime = time.Now()
		}

	}
}

func (c *connector) readBarriersForSlave(conf *ConnectionConfig, model config.DeviceModel, unitID uint8) ([]*Point, error) {
	if c.plugin == nil || len(c.plugin.config.DeviceModels) == 0 {
		return writeOnlyReadBarriers(model.DevicePoints)
	}
	var barriers []*Point
	// Include the complete shared model, even when this device disables its W points.
	for _, otherModel := range c.plugin.config.DeviceModels {
		for _, otherDev := range otherModel.Devices {
			if otherDev.ConnectionKey != conf.ConnectionKey {
				continue
			}
			if otherUnit, err := getUnitId(otherDev.Properties); err == nil && otherUnit == unitID {
				points, err := writeOnlyReadBarriers(otherModel.DevicePoints)
				if err != nil {
					return nil, fmt.Errorf("model %q: %w", otherModel.Name, err)
				}
				barriers = append(barriers, points...)
				break
			}
		}
	}
	return barriers, nil
}

// 采集任务分组
func (c *connector) createPointGroup(conf *ConnectionConfig, model config.DeviceModel, dev config.Device) {
	// Register the device even when every point is write-only.
	device, err := c.createDevice(dev.Properties)
	if err != nil {
		driverbox.Log().Error("error modbus device config", zap.String("deviceId", dev.ID), zap.Error(err))
		return
	}
	groupIndex := len(device.pointGroup)
	var barriers []*Point
	if conf.SkipWriteOnlyInBatchRead {
		barriers, err = c.readBarriersForSlave(conf, model, device.unitID)
		if err != nil {
			driverbox.Log().Error("invalid Modbus write-only read barrier", zap.String("connectionKey", conf.ConnectionKey), zap.String("deviceId", dev.ID), zap.Error(err))
			device.pointGroup = nil
			return
		}
	}
	points, selectionErr := model.PointsFor(dev)
	if selectionErr != nil {
		driverbox.Log().Error("invalid device point selection", zap.Error(selectionErr))
		return
	}
	for _, point := range points {
		if point.ReadWrite() != config.ReadWrite_R && point.ReadWrite() != config.ReadWrite_RW {
			continue
		}
		ext, err := convToPointExtend(point)
		if err != nil {
			driverbox.Log().Error("error modbus point config", zap.String("deviceId", dev.ID), zap.Any("point", point), zap.Error(err))
			continue
		}
		if blocked := overlappingWriteOnlyPoint(uint32(ext.Address), uint32(ext.Address)+uint32(ext.Quantity), ext.RegisterType, barriers); blocked != nil {
			driverbox.Log().Error("skip readable Modbus point overlapping write-only registers", zap.String("connectionKey", conf.ConnectionKey),
				zap.String("deviceId", dev.ID), zap.String("pointName", point.Name()), zap.String("writeOnlyPoint", blocked.Name()))
			continue
		}
		ext.DeviceId = dev.ID
		duration, err := time.ParseDuration(ext.Duration)
		if err != nil {
			driverbox.Log().Error("error modbus duration config", zap.String("deviceId", dev.ID), zap.Any("config", point), zap.Error(err))
			duration = time.Second
		}

		ok := false
		//同一寄存器地址可能通过位运算对应多个点位，也需要将该点加入group
		for _, group := range device.pointGroup {
			//相同采集频率为同一组
			if group.Duration != duration {
				continue
			}
			//不同寄存器类型不为一组
			if group.RegisterType != ext.RegisterType {
				continue
			}

			if start, quantity, merge := mergeReadWindow(group, ext, conf, barriers); merge {
				group.Points = append(group.Points, ext)
				ok = true
				group.Address = start
				group.Quantity = quantity
				break
			}
		}
		//新增一个点位组
		if !ok {
			ext.DeviceId = dev.ID
			device.pointGroup = append(device.pointGroup, &pointGroup{
				index:        groupIndex,
				UnitID:       device.unitID,
				Duration:     duration,
				RegisterType: ext.RegisterType,
				Address:      ext.Address,
				Quantity:     ext.Quantity,
				Points: []*Point{
					ext,
				},
			})
			groupIndex++
		}
	}

}

// An export callback may re-enter a connector while an update waits for
// the original read to finish. Reject that request instead of waiting on it.
func (c *connector) beginActivity() error {
	if !c.activity.TryRLock() {
		return errConnectionUpdating
	}
	if c.close.Load() {
		c.activity.RUnlock()
		return errors.New("connection closed")
	}
	if c.liveReady != nil && !c.liveReady.Load() {
		c.activity.RUnlock()
		return errConnectionUpdating
	}
	return nil
}

// Send 发送数据
func (c *connector) Send(data interface{}) (err error) {
	cmd := data.(command)
	if cmd.Mode == plugin.WriteMode {
		// Encode keeps the write lock until Send, even if this route retires.
		defer c.writeEncodeMu.Unlock()
	}
	if err := c.beginActivity(); err != nil {
		return err
	}
	defer c.activity.RUnlock()
	switch cmd.Mode {
	// 读
	case plugin.ReadMode:
		group := cmd.Value.(*pointGroup)
		err = c.sendReadCommand(group)
	case plugin.WriteMode:
		values := cmd.Value.([]*writeValue)
		for _, value := range values {
			// fix: 修复错误信息可能会被覆盖问题，当前版本仅返回最后一次执行错误信息
			if e := c.sendWriteCommand(value); e != nil {
				err = e
			}
		}
	case BatchReadMode:
		groups := cmd.Value.([]*pointGroup)
		for _, group := range groups {
			err = c.sendReadCommand(group)
			if err != nil {
				return err
			}
		}
	default:
		return errors.New("not support mode error")
	}

	return
}

// Release 释放资源
// 不释放连接资源，经测试该包不支持频繁创建连接
func (c *connector) Release() (err error) {
	return
}

func (c *connector) Close() {
	c.close.Store(true)
	if c.collectTask != nil {
		c.collectTask.Disable()
	}
	c.mutex.Lock()
	defer c.mutex.Unlock()
	if c.keepAlive {
		_ = c.client.Close()
		c.keepAlive = false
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
	_, err := c.readGroup(group)
	return err
}

func (c *connector) readGroup(group *pointGroup) (openFailed bool, err error) {
	if group.Quantity == 0 {
		return false, errors.New("read quantity is zero")
	}

	//存在写指令，读操作临时避让，同时提升下一次读优先级

	if c.writeSemaphore.Load() > 0 {
		c.resetCollectTime(group)
		c.collectLog.deferRead(group, time.Now())
		return false, nil
	}

	connectionKey := ""
	if c.config != nil {
		connectionKey = c.config.ConnectionKey
	}
	c.collectLog.readStarted(driverbox.Log(), connectionKey, group, time.Now())

	var values []uint16
	if c.virtual {
		values, err = c.mockRead(group.UnitID, string(group.RegisterType), group.Address, group.Quantity)
	} else {
		values, openFailed, err = c.readWithStatus(group.UnitID, string(group.RegisterType), group.Address, group.Quantity)
	}

	if err != nil {
		return openFailed, err
	}
	c.collectLog.readSucceeded(driverbox.Log(), connectionKey, group, time.Now())
	// 保留本次读取的批次边界；同一从机的点位可能属于多个物模型设备。
	var batches []plugin.DeviceData
	for _, point := range group.Points {
		var value interface{}
		window, err := pointReadWindow(values, group.Address, point)
		if err != nil {
			modbusLog().Error("Modbus point decode error", zap.String("deviceId", point.DeviceId), zap.String("pointName", point.Name()), zap.Error(err))
			continue
		}
		if strings.EqualFold(point.RawType, ValueTypeString) {
			value, err = decodeModbusString(window, point.ByteSwap, point.WordSwap)
			if err != nil {
				modbusLog().Error("Modbus String decode error", zap.String("deviceId", point.DeviceId), zap.String("pointName", point.Name()), zap.Error(err))
				continue
			}
		} else {
			// Numeric decoding keeps its historical order on a private window.
			rawValues := append([]uint16(nil), window...)
			reverseUint16s(rawValues)
			switch point.RegisterType {
			case Coil, DiscreteInput: // 线圈和离散都是单个长度，直接返回值即可
				value = rawValues[0]
			case InputRegister, HoldingRegister: // 输入寄存器和保持寄存器需要根据大小端还有bit位进行处理
				switch strings.ToUpper(point.RawType) {
				case strings.ToUpper(ValueTypeUint16), strings.ToUpper(ValueTypeInt16):
					out := getBytesFromUint16s(rawValues, point.ByteSwap)
					val := binary.BigEndian.Uint16(out)
					// 根据bit位读取数据
					if point.BitLen > 0 {
						value = getBitsFromPosition(val, point.Bit, point.BitLen)
					} else {
						if strings.ToUpper(point.RawType) == strings.ToUpper(ValueTypeInt16) {
							value = int16(val)
						} else {
							value = val
						}
					}
				case strings.ToUpper(ValueTypeUint32), strings.ToUpper(ValueTypeInt32), strings.ToUpper(ValueTypeFloat32):
					out := getBytesFromUint16s(rawValues, point.ByteSwap)
					out = swapWords(out, point.WordSwap)
					val := binary.BigEndian.Uint32(out)
					switch strings.ToUpper(point.RawType) {
					case strings.ToUpper(ValueTypeUint32):
						value = val
					case strings.ToUpper(ValueTypeInt32):
						value = int32(val)
					case strings.ToUpper(ValueTypeFloat32):
						value = math.Float32frombits(val)
					}
				case strings.ToUpper(ValueTypeUint64), strings.ToUpper(ValueTypeInt64), strings.ToUpper(ValueTypeFloat64):
					out := getBytesFromUint16s(rawValues, point.ByteSwap)
					out = swapWords(out, point.WordSwap)
					val := binary.BigEndian.Uint64(out)
					switch strings.ToUpper(point.RawType) {
					case strings.ToUpper(ValueTypeUint64):
						value = val
					case strings.ToUpper(ValueTypeInt64):
						value = int64(val)
					case strings.ToUpper(ValueTypeFloat64):
						value = math.Float64frombits(val)
					}

				default:
					driverbox.Log().Error(fmt.Sprintf("unsupported raw type: %v", point))
					continue
				}
			}
		}
		pointReadValue := plugin.PointReadValue{
			ID:        point.DeviceId,
			PointName: point.Name(),
			Value:     value,
		}
		res, err := c.Decode(pointReadValue)
		if err != nil {
			driverbox.Log().Error("error modbus callback", zap.Any("data", pointReadValue), zap.Error(err))
			continue
		}
		batches = append(batches, res...)
	}
	// Shadow、点位加工和变化过滤仍由框架执行；每个设备收到一个完整批次。
	if len(batches) > 0 {
		driverbox.Export(batches)
	}
	return false, nil
}

func (c *connector) resetCollectTime(group *pointGroup) {
	for _, device := range c.devices {
		if device.unitID == group.UnitID {
			for _, g := range device.pointGroup {
				g.LatestTime = time.Now().Add(-group.Duration)
			}
			break
		}
	}
}

func getBytesFromUint16s(values []uint16, byteSwap bool) (out []byte) {
	for _, value := range values {
		bytes := make([]byte, 2)
		if byteSwap {
			binary.LittleEndian.PutUint16(bytes, value)
		} else {
			binary.BigEndian.PutUint16(bytes, value)
		}
		out = append(out, bytes...)
	}
	return
}

func swapWords(in []byte, wordSwap bool) (out []byte) {
	if len(in) >= 4 {
		for i := 0; i < len(in); i += 4 {
			if wordSwap {
				out = append(out, []byte{
					in[i+2], in[i+3], in[i], in[i+1],
				}...)
			} else {
				out = append(out, []byte{
					in[i], in[i+1], in[i+2], in[i+3],
				}...)
			}
		}
	} else {
		out = in
	}
	return
}

// 获取从指定位置开始的指定位数的值
func getBitsFromPosition(num uint16, startPos, bitCount uint8) uint16 {
	// 将指定位置后的位清零
	mask := uint16(((1 << bitCount) - 1) << startPos)
	num = num & mask
	num = num >> startPos
	return num
}

func mergeBitsIntoUint16(num int, startPos, bitCount uint8, regValue uint16) uint16 {
	// 创建掩码，用于清除要替换的位
	mask := uint16((1<<bitCount)-1) << startPos

	// 清除要替换的位
	clearedValue := regValue &^ mask

	// 将v的二进制表示左移i位，然后与清除后的值进行按位或操作
	replacedValue := clearedValue | uint16(num<<startPos)

	return replacedValue
}

func (c *connector) sendWriteCommand(pc *writeValue) error {
	// fix：当写入数据长度为 0 时，直接返回错误
	if len(pc.Value) == 0 {
		return errors.New("write data is empty")
	}

	c.writeSemaphore.Add(1)
	defer func() {
		c.latestWriteTime = time.Now()
		c.writeSemaphore.Add(-1)
	}()
	var err error
	for i := 0; i < c.config.Retry; i++ {
		if c.virtual {
			err = c.mockWrite(pc.unitID, pc.RegisterType, pc.Address, pc.Value)
		} else {
			err = c.write(pc)
		}
		if err == nil {
			break
		}
	}
	if err != nil {
		return fmt.Errorf("write [%v] error: %v", pc, err)
	}
	return nil
}

func reverseUint16s(in []uint16) {
	for i, j := 0, len(in)-1; i < j; i, j = i+1, j-1 {
		in[i], in[j] = in[j], in[i]
	}
}

// castModbusAddress modbus 地址转换
func castModbusAddress(i interface{}) (address uint16, err error) {
	s := cast.ToString(i)
	if strings.HasPrefix(s, "0x") { //check hex format
		addr, err := strconv.ParseInt(s[2:], 16, 32)
		if err != nil {
			return 0, err
		}
		return cast.ToUint16(addr), nil
	} else if strings.HasSuffix(s, "d") {
		addr, err := strconv.Atoi(strings.ReplaceAll(s, "d", ""))
		if err != nil {
			return 0, err
		}
		return cast.ToUint16(addr), nil
	} else if len(s) == 5 { //handle modbus format
		res, err := cast.ToUint16E(s)
		if err != nil {
			return 0, err
		}
		if res > 0 && res < 10000 {
			return res - 1, nil
		} else if res > 10000 && res < 20000 {
			return res - 10001, nil
		} else if res > 30000 && res < 40000 {
			return res - 30001, nil
		} else if res > 40000 && res < 50000 {
			return res - 40001, nil
		} else {
			return 0, fmt.Errorf("invalid modbus address: %v", s)
		}
	}

	res, err := cast.ToUint16E(i)
	if err != nil {
		return 0, err
	}
	return res, nil
}

func (c *connector) read(slaveId uint8, registerType string, address, quantity uint16) ([]uint16, error) {
	values, _, err := c.readWithStatus(slaveId, registerType, address, quantity)
	return values, err
}

// Report the failure stage separately so callers still receive the original error.
func (c *connector) readWithStatus(slaveId uint8, registerType string, address, quantity uint16) (values []uint16, openFailed bool, err error) {
	err = c.openModbusClient()
	if err != nil {
		return nil, true, err
	}
	defer func() {
		c.closeModbusClientWithKey(err, requestFailureKey{
			operation:    "read",
			unitID:       slaveId,
			registerType: strings.ToUpper(registerType),
			address:      address,
			quantity:     quantity,
		},
			zap.String("operation", "read"),
			zap.Uint8("unitID", slaveId),
			zap.String("registerType", strings.ToUpper(registerType)),
			zap.Uint16("address", address),
			zap.Uint16("quantity", quantity))
	}()
	if err = c.client.SetUnitId(slaveId); err != nil {
		return nil, false, err
	}
	c.ensureInterval()
	switch strings.ToUpper(registerType) {
	case string(Coil):
		responseData, err := c.client.ReadCoils(address, quantity)
		if err != nil {
			return nil, false, err
		}
		values = boolSliceToUint16(responseData)
	case string(DiscreteInput):
		responseData, err := c.client.ReadDiscreteInputs(address, quantity)
		if err != nil {
			return nil, false, err
		}
		values = boolSliceToUint16(responseData)
	case string(InputRegister):
		values, err = c.client.ReadRegisters(address, quantity, modbus.INPUT_REGISTER)
	case string(HoldingRegister):
		values, err = c.client.ReadRegisters(address, quantity, modbus.HOLDING_REGISTER)
	default:
		return nil, false, fmt.Errorf("unsupported register type %v", registerType)
	}
	return
}

func (c *connector) openModbusClient() error {
	c.mutex.Lock()
	if c.close.Load() {
		c.mutex.Unlock()
		return errors.New("modbus connector is closed")
	}
	//modbus连接已打开
	if c.keepAlive {
		return nil
	}
	err := c.client.Open()
	c.logOpenResult(modbusLog(), err, time.Now())
	if err != nil {
		c.mutex.Unlock()
	} else {
		c.keepAlive = true
	}
	return err
}

func (c *connector) closeModbusClient(e error, requestFields ...zap.Field) {
	c.closeModbusClientWithKey(e, requestFailureKey{}, requestFields...)
}

func (c *connector) closeModbusClientWithKey(e error, key requestFailureKey, requestFields ...zap.Field) {
	defer func() {
		c.mutex.Unlock()
	}()
	closeClient := shouldCloseModbusClient(e)
	c.logRequestResult(modbusLog(), key, e, closeClient, time.Now(), requestFields...)
	if closeClient {
		c.keepAlive = false
		_ = c.client.Close()
	}
}

// A valid exception response rejects this request without invalidating the link.
// Unknown, transport and malformed-response errors conservatively discard it.
func shouldCloseModbusClient(err error) bool {
	if err == nil {
		return false
	}
	for _, reusable := range []error{
		modbus.ErrIllegalFunction, modbus.ErrIllegalDataAddress, modbus.ErrIllegalDataValue,
		modbus.ErrServerDeviceFailure, modbus.ErrAcknowledge, modbus.ErrServerDeviceBusy,
		modbus.ErrMemoryParityError, modbus.ErrGWPathUnavailable, modbus.ErrGWTargetFailedToRespond,
		modbus.ErrUnexpectedParameters,
	} {
		if errors.Is(err, reusable) {
			return false
		}
	}
	return true
}

func boolSliceToUint16(arr []bool) []uint16 {
	if arr == nil {
		return *new([]uint16)
	}
	result := make([]uint16, len(arr))
	for i, b := range arr {
		if b {
			result[i] = 1
		} else {
			result[i] = 0
		}
	}
	return result
}

func uint16SliceToBool(arr []uint16) []bool {
	if arr == nil {
		return []bool{}
	}
	result := make([]bool, len(arr))
	for i, v := range arr {
		result[i] = v&1 == 1
	}
	return result
}

// write 写操作
func (c *connector) write(wv *writeValue) (err error) {
	slaveID := wv.unitID
	registerType := wv.RegisterType
	address := wv.Address
	values := wv.Value
	err = c.openModbusClient()
	if err != nil {
		return err
	}
	defer func() {
		c.closeModbusClientWithKey(err, requestFailureKey{
			operation:    "write",
			unitID:       slaveID,
			registerType: string(registerType),
			address:      address,
			quantity:     uint16(len(values)),
		},
			zap.String("operation", "write"),
			zap.Uint8("unitID", slaveID),
			zap.String("registerType", string(registerType)),
			zap.Uint16("address", address),
			zap.Int("quantity", len(values)))
	}()
	err = c.client.SetUnitId(slaveID)
	if err != nil {
		return
	}
	c.ensureInterval()
	switch registerType {
	case Coil:
		// fix: 单线圈和多线圈采用不同的功能码
		bools := uint16SliceToBool(values)
		if len(bools) == 0 {
			return
		}
		if len(bools) == 1 {
			return c.client.WriteCoil(address, bools[0])
		}
		return c.client.WriteCoils(address, bools)
	case HoldingRegister:
		// fix：单寄存器和多寄存器采用不同的功能码
		if len(values) == 0 {
			return
		}
		if len(values) == 1 && !wv.MultiWrite {
			return c.client.WriteRegister(address, values[0])
		}
		return c.client.WriteRegisters(address, values)
	default:
		return errors.New("unsupport write command register type")
	}
}

func convToPointExtend(extends config.Point) (*Point, error) {
	_, err := extends.Offset()
	if err != nil {
		return nil, err
	}
	var stringQuantity uint16
	if isStringPoint(extends) {
		var err error
		stringQuantity, err = validateStringPoint(extends)
		if err != nil {
			return nil, err
		}
	}
	extend := new(Point)
	extend.Point = extends
	if err := convutil.Struct(extends, extend); err != nil {
		driverbox.Log().Error("error modbus config", zap.Any("config", extends), zap.Error(err))
		return nil, err
	}
	if extend.RegisterType == HoldingRegister && extends.ReadWrite() == config.ReadWrite_W && extend.BitLen > 0 {
		return nil, fmt.Errorf("write-only HOLDING_REGISTER cannot use bitLen > 0: bit writes require reading the original register; set bitLen=0 and write the complete register value")
	}
	//未设置，则默认每秒采集一次
	if extend.Duration == "" {
		extend.Duration = "1s"
	}
	//寄存器地址换算
	startAddress, ok := extends["startAddress"]
	if !ok {
		return nil, fmt.Errorf("start address missed")
	}
	var address uint16
	if stringQuantity != 0 {
		address, err = stringPointAddress(startAddress)
	} else {
		address, err = castModbusAddress(startAddress)
	}
	if err != nil {
		return nil, fmt.Errorf("convert start address error: %s", err.Error())
	}
	extend.Address = address
	if stringQuantity != 0 {
		if uint32(address)+uint32(stringQuantity) > 65536 {
			return nil, fmt.Errorf("String startAddress + quantity exceeds 65536")
		}
		extend.Quantity = stringQuantity
		return extend, nil
	}

	switch extend.RegisterType {
	case Coil, DiscreteInput: // 线圈及离散输入仅支持读一个
		extend.Quantity = 1
	case InputRegister, HoldingRegister:
		switch strings.ToUpper(extend.RawType) {
		case strings.ToUpper(ValueTypeUint16), strings.ToUpper(ValueTypeInt16):
			extend.Quantity = 1
		case strings.ToUpper(ValueTypeUint32), strings.ToUpper(ValueTypeInt32), strings.ToUpper(ValueTypeFloat32):
			extend.Quantity = 2
		case strings.ToUpper(ValueTypeUint64), strings.ToUpper(ValueTypeInt64), strings.ToUpper(ValueTypeFloat64):
			extend.Quantity = 4
		default:
			return nil, fmt.Errorf("unsupported raw type %s", extend.RawType)
		}
	default:
		return nil, fmt.Errorf("unsuported register type: %s", extend.RegisterType)
	}
	return extend, nil
}

func (c *connector) createDevice(properties map[string]string) (d *slaveDevice, err error) {
	unitID, err := getUnitId(properties)
	if err != nil {
		return nil, err
	}
	d, ok := c.devices[unitID]
	if ok {
		return d, nil
	}

	var group []*pointGroup
	d = &slaveDevice{
		unitID:     unitID,
		pointGroup: group,
	}
	c.devices[unitID] = d
	return d, nil
}

func getUnitId(properties map[string]string) (uint8, error) {
	unitID := properties["unitID"]
	if len(unitID) == 0 {
		return 0, errors.New("none unitID")
	}
	v, e := strconv.ParseUint(unitID, 10, 8)
	if e != nil {
		return 0, e
	} else {
		return uint8(v), nil
	}
}
