# Shadow 上线计时修复

适用于 driver-box v2.2.7 及以上版本。

## 问题与处理

反向 Modbus 完成设备绑定时会通知 Shadow，首次采样可能稍后才到达。
此前 Shadow 只使用真实采样时间判断离线：新设备的该时间为零，重连设备则可能保留很久以前的时间。
每 5 秒的 TTL 检查会把刚上线的设备立即标记离线，后续收到数据又恢复在线。
旧的失败计数也可能使重连后的失败判断提前触发。这些 Shadow 离线事件不等于 TCP 已经断开，
但可能进一步触发使用该事件的 MQTT 生命周期处理。

内部设备在离线转在线或反向 Modbus 新连接绑定时，用 `onlineSince` 记录当前时间并清零失败计数。
TTL 检查和采集失败检查以 `max(onlineSince, updatedAt)` 为计时起点：

- 首次上线、离线后重连，以及 Shadow 仍显示在线时的新连接替换，都从本次绑定开始计时。
- TTL 仍使用设备原有配置；默认仍为 24 小时。
- `MayBeOffline` 仍要求超过 60 秒且连续至少 3 次采集失败。
- 收到真实采样后，使用新的采样时间并清零失败计数。
- 重复调用 `SetOnline`、设备已经在线时，不刷新这个计时起点或清零失败计数，避免一直掩盖采样中断。
- `SetOffline` 及协议明确断线仍然立即生效；没有修改反向会话的关闭、替换和回收逻辑。

设备和点位公开的 `UpdatedAt` 继续表示真实采样时间。上线通知不会创建点位、刷新旧点值，
也不会使已超过 TTL 的点值重新成为有效读值。配置、公开字段、依赖及公开 API 沿用原有接口。
该修改位于共享 Shadow，适用于调用同一接口的驱动。
它不会修改网关依赖真实数据来建立 MQTT 连接的策略。

## 回归范围

- 首次上线没有数据、旧数据超期后重连、失败计数清零以及真实时间戳保留。
- 真实 `SetOnline → checkOffline → SetDevicePoint` 调用链；明确离线立即生效。
- 反向 Modbus 新连接替换时清除旧失败记录，保留真实采样时间，首帧前继续在线。
- 无首帧时最终仍按 TTL 离线、超过 60 秒且达到 3 次失败后离线。
- 重复在线通知不会续期，真实新采样会续期，多个 goroutine 读写和切换状态。
- 原有 `TestMaybeOffline` 补足超过 60 秒的前置条件，避免把原有立即离线缺陷当作正确行为。
- 原有 `shadow_test.go` 引用了已移除的 `SetOnlineChangeCallback`，导致整个包无法编译；
  本补丁将该过期测试替换为现有公开 `SetOnline/SetOffline/IsOnline` 的状态转换断言。
  在线事件分发实现不作修改。

首次上线和重连两项测试在未修改生产实现前均复现了立即误判离线。
修复后的整个 Shadow 包已通过 `-race` 检查。
测试通过调整内部计时起点验证时间边界，不需要等待 60 秒，也不依赖外部设备。

通过临时 modfile 将网关依赖指向补丁源码验证：网关的 Exporter、Redis、算法、5 个驱动适配包及控制包，
共 9 个包通过 `-race`；其中 Exporter 的 2 项真实 TCP 集成测试因监听端口受限而跳过，不能视为实机通过。
网关全工程构建通过。上游 IEC104 和 driverbox 包通过 `-race`；
Modbus 的会话回收、回读 I/O 失败和会话回收日志专项测试也通过 `-race`。
上游 Modbus 包完整测试中，`TestReverseConnector_HandshakeAndCollect`、
`TestReverseConnector_KickOffStaleConnection`、`TestReverseTLSIntegration` 和
`TestModbusStringIntegration` 因环境返回 `listen tcp ... socket: operation not permitted` 失败；
最后一组的初始化子测试也因无法创建监听器而无法通过。该包未达到完整通过。
真实设备和网关部署后的长时间运行未在本次验证范围内。

## 生效方式

发布包含本修复的 driver-box 版本后，网关需要升级依赖并重新构建。
