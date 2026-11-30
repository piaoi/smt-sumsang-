# TCP MES Server 程序审计说明

更新日期：2026-07-04

本文用于给内部审计、领导评审、上线交接说明程序设计边界、资源管理方式、失败处理方式和上线注意事项。本文只描述当前 `tcp_mes_server.py` 与 `config.json` 的实际行为。

## 1. 程序目标

本程序部署在 Windows 客户端电脑上，作为 TCP Server 接收贴片机长连接数据，将生产数据转换为 MES 要求的 JSON 文件，并通过 MES HTTP 接口上传。

程序当前处理两类设备消息：

| 消息类型 | 处理方式 |
|---|---|
| `LSMTPD` | 生产数据，解析后查询工单和物料用量，生成 JSON，写 MongoDB 附件，再上传 MES。 |
| `LSMTAL` | 设备报警数据，只写日志、归档并展示到 GUI 报警区域，暂不上传 MES。 |

## 2. 启动与运行方式

默认启动方式是 GUI 界面。用户在 GUI 中确认监听 IP、端口、日志路径后点击“启动”。

启动后程序会初始化以下资源：

| 资源 | 当前策略 |
|---|---|
| TCP Server | 按 GUI 或配置监听指定 IP 和端口，默认端口 `2222`。 |
| Oracle | 启动时创建一个 Oracle 单连接，不使用连接池。 |
| MongoDB | 启动时创建 PyMongo 客户端，用于写入 `PGPG.atts` 附件数据。 |
| MES HTTP | 启动时创建 `requests.Session`，复用 HTTP 连接。 |
| 日志目录 | 按日期创建 `logs/yyyyMMdd/` 下的分类目录。 |
| 业务线程池 | 使用 `server.worker_threads` 处理消息，当前配置为 `5`。 |

停止服务或关闭程序时，会按相反顺序关闭 HTTP、MongoDB、Oracle 和 TCP 相关资源。

## 3. Oracle 资源审计

当前 Oracle 已按现场要求优化为单连接模式：

- 程序启动时只创建一个 Oracle 连接。
- 所有 Oracle SQL 查询都必须先获得全局锁，同一时间只允许一个线程访问 Oracle。
- 查询前会先 `ping()` 检查连接可用性。
- 连接异常或查询异常时最多重试 3 次。
- 3 次仍失败，异常会交给消息处理流程，写入 `failed` 目录。
- 查不到工单属于业务失败，不触发 Oracle 重连。
- 停止服务时关闭唯一 Oracle 连接，并清空工单和物料用量缓存。

这样设计的目标是避免现场出现多个 Oracle 会话、连接池耗尽、`DPY-4005` 等资源问题。

## 4. 缓存策略

程序使用内存缓存降低 Oracle 查询频率：

| 缓存 | key | 刷新规则 |
|---|---|---|
| 当前工单缓存 | `设备编码 + 产线编码` | 缓存有效期由 `database.mo_cache_ttl_seconds` 控制，当前为 `180` 秒。 |
| 物料用量缓存 | `mo_id` | 同一工单只查询一次，直到程序重启或切换到新 `mo_id`。 |

支持两台或多台设备同时接入。工单缓存包含设备编码和产线编码，因此不同设备的数据不会共用同一条缓存记录。

## 5. 并发与队列保护

TCP 接收和业务处理是分层设计：

| 层级 | 说明 |
|---|---|
| TCP 连接线程 | 每个客户端连接一个读线程，负责接收字节流并按 STX/ETX 拆包。 |
| 业务线程池 | 完整消息提交到线程池处理，避免上传慢阻塞 TCP 接收。 |
| Oracle 查询锁 | 即使业务线程池并发，Oracle SQL 仍串行执行。 |
| 待处理上限 | `server.max_pending_tasks` 控制待处理消息数量，当前为 `1000`。 |

如果数据库或 MES 变慢，待处理任务达到上限，程序会拒绝新任务并把该条消息写入失败目录，避免内存无限上涨。

## 6. 日志与落盘审计

所有日志和业务证据按日期保存，便于按天追溯：

```text
logs/
  yyyyMMdd/
    server/
      server.log
    received/
      <message_id>_raw.json
    alarms/
      <message_id>_alarm.json
    payloads/
      <message_id>_<payload_id>.json
      <message_id>_<payload_id>_retry_2.json
    failed/
      <HHmmss>_<uuid>.json
outbox/
  upload_<uuid>_<upload_filename>
```

说明：

- `received` 保存每次接收到的原始设备消息。
- `payloads` 保存每次准备上传 MES 的 JSON，包括重试时刷新 ID 后的 JSON。
- `failed` 保存最终失败的消息、错误、MES 响应、原始消息和 payload。
- `alarms` 保存 `LSMTAL` 报警消息。
- `outbox` 是临时上传目录，上传结束后会删除临时文件，不作为审计归档。

程序跨天运行时，首次写入新日期目录会自动创建新目录。

## 7. MES 上传审计

MES 上传使用 `multipart/form-data`，上传内容是生成的 JSON 文件。

成功判断：

```json
{
  "body": {
    "resultCode": "0000"
  }
}
```

失败处理：

- HTTP 异常、网络异常、JSON 解析异常、MES 返回非 `0000` 都视为失败。
- MES 上传失败后按 `mes.retry_times` 重试，当前配置为 `2`，即总共最多上传 3 次。
- 每次重试前会刷新 payload `_id` 和附件 `_id`，避免 MES/MongoDB duplicate key。
- 最终失败后写入 `logs/yyyyMMdd/failed/`。

## 8. MongoDB 附件审计

当前 MES JSON 的 `atts` 只携带附件引用：

```json
[
  {
    "name": "test.u01",
    "_id": "<随机uuid>"
  }
]
```

实际附件内容由程序单独写入 MongoDB：

| 字段 | 说明 |
|---|---|
| `_id` | 与 MES JSON 中 `atts[0]._id` 一致。 |
| `time` | 写入 MongoDB 的当前时间，精确到毫秒。 |
| `data` | 二进制 BLOB，来自配置中的 `attachment.content_text`。 |

当前使用 `pymongo==4.10.1`，用于兼容现场 MongoDB wire version。

## 9. 失败场景处理

| 场景 | 处理方式 |
|---|---|
| 设备消息格式错误 | 记录异常并写入 `failed`。 |
| 非 `LSMTPD` 且非 `LSMTAL` | 记录 warning，随后按生产数据解析；若解析失败则落盘。 |
| 查不到工单 | 不上传 MES，直接写入 `failed`。 |
| 物料用量查不到某个料号 | `mountQty=0`，记录 warning，继续上传。 |
| Oracle 连接异常 | 单连接最多重连 3 次，仍失败则落盘。 |
| MongoDB 附件写入失败 | 本次消息失败并落盘。 |
| MES 返回非 `0000` | 重试，最终失败则落盘并保留完整响应。 |
| 业务队列满 | 原始消息落盘并写入失败记录。 |

## 10. 已确认上线决策

以下点已按现场测试结果保留：

- `events` 当前使用对象数组结构：`[{"it自研": "测试"}]`。
- `productId` 当前传空字符串。
- 上线监听 IP 建议使用 `0.0.0.0`，避免绑定到不存在的本机网卡 IP。
- Oracle 使用单连接，不恢复连接池。
- 工单缓存暂不缩短，当前为 180 秒。

## 11. 上线前检查清单

上线电脑启动前建议确认：

- `config.json` 与 exe 位于同一目录，或已按打包方式内置默认配置。
- `server.host` 使用 `0.0.0.0` 或本机真实网卡 IP。
- `server.port` 未被其他程序占用。
- Oracle 地址、端口、服务名、账号密码可连接。
- MongoDB 地址、端口、账号密码可连接。
- MES URL 可访问。
- Windows 防火墙允许设备连接 TCP 监听端口。
- 日志路径有写入权限和足够磁盘空间。

## 12. 当前残余风险

| 风险 | 说明 | 建议 |
|---|---|---|
| 配置明文密码 | Oracle/MongoDB 密码保存在 `config.json`。 | 现场控制文件权限，后续如有安全要求可改为加密或系统凭据。 |
| 内存计数重启清零 | 产量累计和抛料累计保存在内存中。 | 程序重启后重新计数；如需跨重启连续累计，后续增加持久化。 |
| 单 Oracle 连接串行 | 保护数据库资源，但并发查询会排队。 | 当前 1 秒 1 条消息可接受；如后续产线大幅增加再评估。 |
| 自动补传未实现 | 失败消息已落盘，但没有自动补传队列。 | 上线先人工排查失败目录，后续可开发补传功能。 |
