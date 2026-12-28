package driverbox

import (
	"github.com/orglibs/driver-box/v2/internal/logger"
	"go.uber.org/zap"
)

// Log 获取日志记录器实例
// 返回系统默认的zap日志记录器，用于记录系统运行时的各种日志信息
// 该记录器已经过初始化配置，可以直接使用
//
// 返回值:
//   - *zap.Logger: 预配置的zap日志记录器实例，支持结构化日志记录
//
// 使用示例:
//
//	driverbox.Log().Info("Service started", zap.String("version", "1.0.0"))
//	driverbox.Log().Error("Failed to connect", zap.Error(err))
//	driverbox.Log().Debug("Debug information", zap.Any("data", data))
func Log() *zap.Logger {
	return logger.Logger
}

// LogSubscription 是独立的只读日志订阅，使用完毕后调用 Close。
type LogSubscription = logger.Subscription

// SubscribeLog 订阅后续 Zap 日志和 Modbus、DL/T645 的底层日志。
// 每个订阅缓存 128 条，每条最多 4 KiB 加截断标记。队列满时丢弃新消息，
// 用 TakeDropped 读取并清零丢弃计数。订阅不改变本地日志等级或协议报文开关。
func SubscribeLog() *LogSubscription {
	return logger.Subscribe()
}
