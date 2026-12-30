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
	"github.com/orglibs/driver-box/v2/plugins/dlt645/internal/core/dltcon"
	"go.uber.org/zap"
)

const ProtocolName = "dlt645"

// Plugin 驱动插件
type Plugin struct {
	updateMu sync.Mutex
	poolMu   sync.RWMutex
	connPool map[string]*connector // 连接器
	changing map[string]bool
	config   config.DeviceConfig
}

// connector 连接器
type connector struct {
	config         *ConnectionConfig
	plugin         *Plugin
	client         *dltcon.Client
	keepAlive      bool      //串口保持打开状态
	latestIoTime   time.Time // 最近一次执行IO的时间
	mutex          sync.Mutex
	activity       sync.Mutex
	started        bool  // mutex protects client.Start() lifecycle
	restorePending bool  // mutex protects retries after a failed serial open
	retry          uint8 //通讯设备集合
	devices        map[string]*slaveDevice
	collectTask    *crontab.Future //当前连接的定时扫描任务
	closed         atomic.Bool     //当前连接是否已关闭
	liveReady      *atomic.Bool
	virtual        bool //是否虚拟链接
	openFailure    *dlt645LogFailure
	readFailures   map[*pointGroup]*dlt645LogFailure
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

// 初始化DL/T645连接池
func (p *Plugin) initNetworks(cfg config.DeviceConfig) {
	pool := make(map[string]*connector)
	//某个连接配置有问题，不影响其他连接的建立
	for key, connConfig := range cfg.Connections {
		// 按照串口采集
		connectionConfig := new(ConnectionConfig)
		if err := convutil.Struct(connConfig, connectionConfig); err != nil {
			driverbox.Log().Error("convert connector config error", zap.Any("connection", connConfig), zap.Error(err))
			continue
		}
		connectionConfig.ConnectionKey = key
		if !connectionConfig.Enable || !config.HasDevice(key, cfg) {
			continue
		}
		conn := buildConnector(p, connectionConfig)
		//生成点位采集组
		for _, model := range cfg.DeviceModels {
			for _, dev := range model.Devices {
				if dev.ConnectionKey != conn.config.ConnectionKey {
					continue
				}
				if err := conn.createPointGroup(connectionConfig, model, dev); err != nil {
					driverbox.Log().Error("invalid dlt645 point group", zap.String("deviceId", dev.ID), zap.Error(err))
				}
			}
		}

		if len(conn.devices) == 0 {
			conn.Close()
			continue
		}
		pool[key] = conn
	}
	// Publish the complete pool before opening ports so initial opens and
	// subsequent reconnects check the same set of configured devices.
	p.poolMu.Lock()
	p.connPool = pool
	p.changing = nil
	p.poolMu.Unlock()
	for key, conn := range pool {
		if err := conn.start(); err != nil {
			driverbox.Log().Error("init dlt645 connector error", zap.String("connection", key), zap.Error(err))
		}
		var err error
		conn.collectTask, err = conn.initCollectTask(conn.config)
		if err != nil {
			driverbox.Log().Error("init connector collect task error", zap.String("connection", key), zap.Error(err))
		}
	}
}

// Connector 连接器
func (p *Plugin) Connector(deviceId string) (conn plugin.Connector, err error) {
	// 获取连接key
	device, ok := driverbox.CoreCache().GetDevice(deviceId)
	if !ok {
		return nil, errors.New("not found device connection key")
	}
	p.poolMu.RLock()
	if p.changing[device.ConnectionKey] {
		p.poolMu.RUnlock()
		return nil, errConnectionUpdating
	}
	_, ok = p.connPool[device.ConnectionKey]
	p.poolMu.RUnlock()
	if !ok {
		driverbox.Log().Error("not found connection key, key is ", zap.String("key", device.ConnectionKey))
		return nil, errors.New("not found connection key, key is " + device.ConnectionKey)
	}
	return nil, nil
}

// Destroy 销毁驱动插件
func (p *Plugin) Destroy() error {
	p.updateMu.Lock()
	defer p.updateMu.Unlock()
	p.destroyLocked()
	return nil
}

func (p *Plugin) destroyLocked() {
	p.poolMu.Lock()
	pool := p.connPool
	p.connPool = nil
	p.changing = nil
	p.poolMu.Unlock()
	for _, conn := range pool {
		conn.Close()
	}
}
