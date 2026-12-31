package internal

import (
	"errors"
	"sync"
	"sync/atomic"
	"time"

	"github.com/orglibs/driver-box/v2/driverbox"
	"github.com/orglibs/driver-box/v2/driverbox/plugin"
	"github.com/orglibs/driver-box/v2/pkg/config"
	"github.com/orglibs/driver-box/v2/pkg/convutil"
	"github.com/orglibs/driver-box/v2/pkg/crontab"
	"github.com/simonvetter/modbus"
	"go.uber.org/zap"
)

const ProtocolName = "modbus"

type closeableConnector interface {
	plugin.Connector
	Close()
}

// Plugin 驱动插件
type Plugin struct {
	updateMu             sync.Mutex // serialize initialization, live commits and shutdown
	pendingShadowRestore func()     // guarded by updateMu; runs right after cache replaces Shadow, before host publish
	poolMu               sync.RWMutex
	changing             map[string]bool               // affected routes stay unavailable until the host publishes
	connPool             map[string]closeableConnector // 连接器
	config               config.DeviceConfig
}

// modbusClient keeps external I/O replaceable without replacing connector policy.
type modbusClient interface {
	Open() error
	Close() error
	SetUnitId(uint8) error
	ReadCoils(uint16, uint16) ([]bool, error)
	ReadDiscreteInputs(uint16, uint16) ([]bool, error)
	ReadRegisters(uint16, uint16, modbus.RegType) ([]uint16, error)
	WriteCoil(uint16, bool) error
	WriteCoils(uint16, []bool) error
	WriteRegister(uint16, uint16) error
	WriteRegisters(uint16, []uint16) error
}

var _ modbusClient = (*modbus.ModbusClient)(nil)

// connector 连接器
type connector struct {
	activity  sync.RWMutex
	liveReady *atomic.Bool
	config    *ConnectionConfig
	plugin    *Plugin
	client    modbusClient
	//串口保持打开状态
	keepAlive    bool
	latestIoTime time.Time // 最近一次执行IO的时间
	mutex        sync.Mutex
	//通讯设备集合
	retry uint8

	devices map[uint8]*slaveDevice
	//当前连接的定时扫描任务
	collectTask *crontab.Future
	//当前连接是否已关闭
	close atomic.Bool
	//是否虚拟链接
	virtual bool

	//写操作信号量
	writeSemaphore  atomic.Int32
	latestWriteTime time.Time //最近一次写操作时间

	writeEncodeMu sync.Mutex

	openFailure     *collectFailure                       // protected by mutex, shared by reads and writes
	requestFailures map[requestFailureKey]*collectFailure // protected by mutex
	collectLog      collectDiagnostics
}

// Initialize 插件初始化
func (p *Plugin) Initialize(c config.DeviceConfig) {
	p.updateMu.Lock()
	defer p.updateMu.Unlock()
	p.destroyLocked()
	p.config = c
	//初始化连接池
	p.initNetworks(c)
}

// 初始化Modbus连接池
func (p *Plugin) initNetworks(config config.DeviceConfig) {
	pool := make(map[string]closeableConnector)
	//某个连接配置有问题，不影响其他连接的建立
	for key, connConfig := range config.Connections {
		connectionConfig := new(ConnectionConfig)
		if err := convutil.Struct(connConfig, connectionConfig); err != nil {
			driverbox.Log().Error("convert connector config error", zap.String("connectionKey", key), zap.Error(err))
			continue
		}
		connectionConfig.ConnectionKey = key
		if err := validateConnectionPoints(connectionConfig, config.DeviceModels); err != nil {
			continue
		}

		if connectionConfig.Mode == "reverse_tcp" {
			// 与热更新共用 Start 的监听和退避重试，端口暂被占用时保留连接。
			rc, err := newStagedReverseConnector(p, connectionConfig)
			if err != nil {
				driverbox.Log().Error("init reverse connector error", zap.String("connectionKey", key), zap.Error(err))
				continue
			}

			// 生成反向连接的点位采集组和设备映射
			for _, model := range config.DeviceModels {
				for _, dev := range model.Devices {
					if dev.ConnectionKey != connectionConfig.ConnectionKey {
						continue
					}
					rc.addDevice(model, dev)
				}
			}

			if len(rc.devicesMeta) == 0 {
				_ = driverbox.CoreCache().DeleteConnection(connectionConfig.ConnectionKey)
				driverbox.Log().Warn("delete idle reverse connection", zap.String("connectionKey", key))
				rc.Close()
				continue
			}
			if err := rc.validateDeviceBinding(); err != nil {
				driverbox.Log().Error("invalid modbus reverse device binding", zap.String("connectionKey", key), zap.Error(err))
				rc.Close()
				continue
			}
			if !connectionConfig.Enable {
				driverbox.Log().Warn("modbus reverse connection is disabled, ignore collect task", zap.String("key", key))
				rc.Close()
				continue
			}

			// 启动反向采集任务和监听循环
			rc.collectTask, err = rc.initCollectTask()
			if err != nil {
				driverbox.Log().Error("init reverse connector collect task error", zap.String("connectionKey", key), zap.Error(err))
				rc.Close()
				continue
			}
			pool[key] = rc
			rc.Start()
			continue
		}

		conn, err := newConnector(p, connectionConfig)
		if err != nil {
			driverbox.Log().Error("init connector error", zap.String("connectionKey", key), zap.Error(err))
			continue
		}
		if conn.virtual {
			InitMockLua()
		}

		//生成点位采集组
		for _, model := range config.DeviceModels {
			//如果模型不存在关联设备,清理该模型
			if len(model.Devices) == 0 {
				e := driverbox.CoreCache().DeleteModel(model.Name)
				if e != nil {
					driverbox.Log().Error("delete model error", zap.Any("model", model), zap.Error(e))
				} else {
					driverbox.Log().Warn("delete idle model", zap.Any("model", model))
				}
				continue
			}
			for _, dev := range model.Devices {
				if dev.ConnectionKey != conn.config.ConnectionKey {
					continue
				}
				conn.createPointGroup(connectionConfig, model, dev)
			}
		}

		if len(conn.devices) == 0 {
			err = driverbox.CoreCache().DeleteConnection(conn.config.ConnectionKey)
			if err != nil {
				driverbox.Log().Error("delete connection error", zap.String("connectionKey", key), zap.Error(err))
			} else {
				driverbox.Log().Warn("delete idle connection", zap.String("connectionKey", key))
			}
			continue
		}
		if !connectionConfig.Enable {
			driverbox.Log().Warn("modbus connection is disabled, ignore collect task", zap.String("key", key))
			continue
		}

		//启动采集任务
		conn.collectTask, err = conn.initCollectTask(connectionConfig)
		pool[key] = conn
		if err != nil {
			driverbox.Log().Error("init connector collect task error", zap.String("connectionKey", key), zap.Error(err))
		}
	}
	p.poolMu.Lock()
	p.connPool = pool
	p.changing = nil
	p.poolMu.Unlock()
}

// Connector 连接器
func (p *Plugin) Connector(deviceId string) (conn plugin.Connector, err error) {
	p.poolMu.RLock()
	defer p.poolMu.RUnlock()
	// 获取连接key
	device, ok := driverbox.CoreCache().GetDevice(deviceId)
	if !ok {
		return nil, errors.New("not found device connection key")
	}
	if p.changing[device.ConnectionKey] {
		return nil, errConnectionUpdating
	}
	c, ok := p.connPool[device.ConnectionKey]
	if !ok {
		driverbox.Log().Error("not found connection key, key is ", zap.String("key", device.ConnectionKey), zap.Any("connections", p.connPool))
		return nil, errors.New("not found connection key, key is " + device.ConnectionKey)
	}
	return c, nil
}

// Destroy 销毁驱动插件
func (p *Plugin) Destroy() error {
	p.updateMu.Lock()
	defer p.updateMu.Unlock()
	p.destroyLocked()
	closeMockLua()
	return nil
}

func (p *Plugin) destroyLocked() {
	p.poolMu.Lock()
	old := p.connPool
	p.connPool = nil
	p.changing = nil
	p.poolMu.Unlock()
	for _, conn := range old {
		conn.Close()
	}
}
