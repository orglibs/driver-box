package internal

import (
	"time"

	"github.com/orglibs/driver-box/v2/driverbox/plugin"
	"github.com/orglibs/driver-box/v2/pkg/config"
)

type primaryTable string

const BatchReadMode plugin.EncodeMode = "batchRead"
const (
	Coil            primaryTable = "COIL"             // 线圈
	DiscreteInput   primaryTable = "DISCRETE_INPUT"   // 离散输入
	InputRegister   primaryTable = "INPUT_REGISTER"   // 离散寄存器
	HoldingRegister primaryTable = "HOLDING_REGISTER" // 保持寄存器
)
const (
	ValueTypeBool         = "Bool"
	ValueTypeString       = "String"
	ValueTypeUint8        = "Uint8"
	ValueTypeUint16       = "Uint16"
	ValueTypeUint32       = "Uint32"
	ValueTypeUint64       = "Uint64"
	ValueTypeInt8         = "Int8"
	ValueTypeInt16        = "Int16"
	ValueTypeInt32        = "Int32"
	ValueTypeInt64        = "Int64"
	ValueTypeFloat32      = "Float32"
	ValueTypeFloat64      = "Float64"
	ValueTypeBinary       = "Binary"
	ValueTypeBoolArray    = "BoolArray"
	ValueTypeStringArray  = "StringArray"
	ValueTypeUint8Array   = "Uint8Array"
	ValueTypeUint16Array  = "Uint16Array"
	ValueTypeUint32Array  = "Uint32Array"
	ValueTypeUint64Array  = "Uint64Array"
	ValueTypeInt8Array    = "Int8Array"
	ValueTypeInt16Array   = "Int16Array"
	ValueTypeInt32Array   = "Int32Array"
	ValueTypeInt64Array   = "Int64Array"
	ValueTypeFloat32Array = "Float32Array"
	ValueTypeFloat64Array = "Float64Array"
	ValueTypeObject       = "Object"
)

// IdentifyConfig 反向模式设备身份识别配置
type IdentifyConfig struct {
	Mode         string `json:"mode"`                   // 识别方式：modbus_register、source_ip、single_device
	UnitID       uint8  `json:"unitID,omitempty"`       // 探针使用的从站 ID，默认 1
	StartAddress uint16 `json:"startAddress,omitempty"` // 探测寄存器起始地址，如 27 (0x001B)
	Quantity     uint16 `json:"quantity,omitempty"`     // 探测寄存器长度，如 16
	Format       string `json:"format,omitempty"`       // 解析格式：ascii 或 hex，默认 ascii
	Timeout      uint16 `json:"timeout,omitempty"`      // 寄存器探测超时时间(ms)，默认 3000
}

// ConnectionConfig 连接器配置
type ConnectionConfig struct {
	plugin.BaseConnection
	Address       string          `json:"address"`              // 地址：例如：127.0.0.1:502，反向模式为监听地址 0.0.0.0:12407
	Mode          string          `json:"mode"`                 // 连接模式：rtuovertcp、rtu、tcp、reverse_tcp
	BaudRate      uint            `json:"baudRate"`             // 波特率（仅串口模式）
	DataBits      uint            `json:"dataBits"`             // 数据位（仅串口模式）
	StopBits      uint            `json:"stopBits"`             // 停止位（仅串口模式）
	Parity        uint            `json:"parity"`               // 奇偶性校验（仅串口模式）
	BatchReadLen  uint16          `json:"batchReadLen"`         // 最长连续读个数
	MaxReadGap    *uint16         `json:"maxReadGap,omitempty"` // 允许合并的地址空洞，未配置时跟随有效 batchReadLen，0 表示只合并连续区间
	BatchWriteLen uint16          `json:"batchWriteLen"`        // 支持连续写的最大长度
	MinInterval   uint16          `json:"minInterval"`          // 最小读取间隔
	Timeout       uint16          `json:"timeout"`              // 请求超时
	Retry         int             `json:"retry"`                // 重试次数
	ScanInterval  string          `json:"scanInterval"`         // 采集任务扫描周期，默认1s
	Identify      *IdentifyConfig `json:"identify,omitempty"`   // 反向连接设备识别配置
	ServerTLS     string          `json:"serverTls,omitempty"`  // 反向 TLS：服务端证书链和私钥的合并 PEM
	ClientTLS     string          `json:"clientTls,omitempty"`  // 反向双向 TLS：验证设备客户端证书的可信 CA PEM

	ProtocolLogEnabled bool `json:"protocolLogEnabled,omitempty"` // 连接级原始收发日志；反向连接直接读取

	// Skip addresses of write-only points when batching reads; false preserves legacy batching.
	SkipWriteOnlyInBatchRead bool `json:"skipWriteOnlyInBatchRead"`
}

// Point modbus点位
type Point struct {
	config.Point
	//冗余设备相关信息
	DeviceId string

	//点位采集周期
	Duration     string `json:"duration"`
	Address      uint16
	RegisterType primaryTable `json:"primaryTable"`
	// Runtime register count: String explicitly parses quantity from Point;
	// numeric types derive their fixed width and ignore configured quantity.
	Quantity uint16 `json:"-"`
	Bit      uint8  `json:"bit"`
	BitLen   uint8  `json:"bitLen"`
	RawType  string `json:"rawType"`
	ByteSwap bool   `json:"byteSwap"`
	WordSwap bool   `json:"wordSwap"`
	//写操作是否强制要求多寄存器写接口。某些设备点位虽然只占据一个寄存器地址，但要求采用多寄存器写接口
	MultiWrite bool `json:"multiWrite"`
}

// 采集组
type slaveDevice struct {
	// 通讯设备，采集点位可以对应多个物模型设备
	unitID uint8
	//分组
	pointGroup []*pointGroup
}

type pointGroup struct {
	//分组索引
	index int
	// 从机地址
	UnitID uint8
	//采集间隔
	Duration time.Duration
	//寄存器类型
	RegisterType primaryTable
	//上一次采集时间
	LatestTime time.Time
	//记录最近连续超时次数
	TimeOutCount int
	//起始地址
	Address uint16
	//数量
	Quantity uint16
	Points   []*Point
}

// Connector#Send接入入参
type command struct {
	reverseVersion uint64            // Reverse TCP configuration used by Encode.
	Mode           plugin.EncodeMode // 模式
	Value          interface{}
}

// 写操作时 command的value类型
type writeValue struct {
	DeviceId string // 目标设备ID
	// 从机地址
	unitID  uint8
	Address uint16
	Value   []uint16
	//写操作是否强制要求多寄存器写接口
	MultiWrite   bool
	RegisterType primaryTable `json:"primaryTable"`
}
