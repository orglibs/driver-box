# 反向 Modbus TCP 报文日志

在 driver-box 的 `reverse_tcp` 连接 JSON 中设置 `protocolLogEnabled: true`，并将运行日志级别设为 Info 或 Debug。省略该字段或使用 `false` 时关闭。旧配置中的非布尔值按关闭处理。

```json
{
  "mode": "reverse_tcp",
  "address": "0.0.0.0:12408",
  "protocolLogEnabled": true,
  "identify": {"mode": "source_ip"}
}
```

每个连接单独配置。更新后按现有连接激活或重启流程生效。`zggatewayv2` 已透传已有的“协议日志”开关，升级 driver-box 依赖并重新构建后即可使用。

日志覆盖寄存器识别探针、周期采集、主动回读和写入。TLS 连接在握手后记录解密的 Modbus 数据。日志字段如下。

- `modbus reverse protocol tx` 记录实际写出的字节，`requestedBytes` 是本次请求写入的字节数。
- `modbus reverse protocol rx` 记录每次读取返回的字节。一条 RX 日志可能只有帧头或部分正文，拼接同一连接的连续 RX 记录可查看驱动实际读到的内容。
- 两种日志都带有 `connectionKey`、`remoteAddr`、`bytes` 和十六进制 `data`。底层 I/O 返回错误时还会记录 `error`。

日志记录的是应用层已经收发的字节。查看驱动尚未读取的字节或完整的线路流量时，请使用抓包。
