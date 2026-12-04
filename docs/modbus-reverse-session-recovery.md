# 反向 Modbus 会话故障回收

适用于 driver-box v2.2.6 及以上版本。会话回收无需额外配置或依赖。

## 行为

- 以单个设备的 TCP 会话记录最后成功通信时间和连续超时次数。绑定新会话时从当前时间开始统计。
- 未发生部分帧收发的 I/O 超时保留短暂容忍：连续至少 3 次超时，且至少 60 秒没有正常响应时，移除该设备会话和连接索引，关闭 socket 并标记离线。窗口按最后成功通信计算，不是累计运行时长；扫描周期和原有读取组退避可能使实际回收晚于 60 秒。
- 成功读写或完整合法的 Modbus 异常响应重置通信健康状态。异常响应仍向调用者返回原错误，不能因某个寄存器非法就关闭健康连接。
- EOF、断连、不能识别的事务号、协议头/长度/功能码错误、无效数据长度、部分帧超时及短写使字节流不可安全复用，立即回收。设置 I/O deadline 失败同样立即返回错误并回收，不继续执行可能无限阻塞的读写。
- 本次基于 v2.2.7 的补丁为已记录超时事务增加有限容忍：完整合法的迟到帧可丢弃后继续等待当前响应，遵循同一个 deadline，且每次最多丢弃 4 帧。没有记录的事务号仍立即回收。详情见[迟到响应处理](modbus-reverse-late-responses.md)；此前版本对所有事务号错位均立即回收。
- 周期采集、主动读取/写后回读、读改写中的原寄存器读取和写操作使用相同的会话结果处理，不改变控制值或自动重发写命令。
- 只关闭故障设备的连接；共享监听器和其他设备会话继续工作。反向连接仍由设备端主动重建，网关不会主动拨号。设备不重试建连时，回收 socket 本身不能保证设备恢复。
- 新连接识别成功后复用原有替换机制。旧连接的迟到失败及采集状态更新不能删除新连接或把新连接标记离线。

Shadow 的原有离线判定、轮询配置、点位选择、写入权限及读取组退避不变。业务离线不直接等价于断开所有 TCP：仍有合法异常响应的设备通信链路是活跃的；没有可读点且没有主动 I/O 的设备也不通过本补丁推断通信超时。

实际回收设备当前会话时记录一条 `modbus reverse session unusable, closing`，包含 `connectionKey`、`deviceId`、`remoteAddr`、`reason` 和 `error`。`reason` 为 `continuous-timeouts` 或 `transport-or-protocol-error`。

## 回归与复现

新增 `TestReverseSessionRecovery`，通过独立测试子进程隔离 Shadow 定时器和异步事件，使用内存连接/外部 I/O 替身运行真实读取、编码、调度、会话替换和关闭逻辑。测试注入最后成功时间以验证 60 秒边界，没有实际等待 60 秒或模拟运行两天。覆盖：

- 主动读、写后回读使用的读入口、读改写和写入均按阈值回收；少于 3 次或不足 60 秒不提前回收。
- 成功响应和合法异常响应清除失败历史；不吞掉异常响应的调用错误。
- 未知事务号、坏帧、部分响应超时、EOF 和短写立即回收；后续请求不能继续复用坏流。新增迟到响应回归覆盖已记录事务的有限丢弃，原有未知事务号回收测试继续保留。
- 实际定时采集回收一个设备时，另一个设备仍可读取；识别新连接后可以继续读取。
- 正在读取的旧连接被替换后，旧请求的错误不能影响新会话。

原 `TestReverseReadbackIOError` 现在同时验证底层错误原因保留及坏会话移除。已经关闭的内存连接可以在设置 deadline 阶段即报错，故检查 `errors.Is(err, io.ErrClosedPipe)`，不再把错误必须来自 Write 阶段当作断言。

补丁在网关的依赖环境中通过临时 `-modfile` 指向修改副本验证，未修改网关 go.mod：新增回收套件和原主动回读错误用例的 race 检查通过；网关相关 10 包 race 检查和全工程构建通过。Exporter 的 `TestExpressionRedisAndLuaUsePublicValues`、`TestRedisHeartbeatUsesNativeOnlineDespiteChangeFiltering` 因 TCP 监听限制跳过，不计作通过。

driver-box 的 Modbus、配置和公共驱动包也执行了 race 回归。配置和公共驱动包通过；Modbus 包中的 `TestReverseConnector_HandshakeAndCollect`、`TestReverseConnector_KickOffStaleConnection`、`TestReverseTLSIntegration`、`TestModbusStringIntegration` 因 `listen tcp 127.0.0.1:0: socket: operation not permitted` 未通过。String initialization 子用例同样因合法反向监听器不能创建而得到空连接池，不能视为通过。未跳过这些失败用例，没有做真实 TCP/硬件部署验证。

具备上游依赖和监听权限后，可在 driver-box 仓库运行以下复现命令：

```bash
GOWORK=off go test -race -count=1 -timeout 90s -run '^TestReverse(SessionRecovery|ReadbackIOError)$' ./plugins/modbus/internal
GOWORK=off go test -race -count=1 -timeout 180s ./plugins/modbus/... ./pkg/config ./driverbox
```
