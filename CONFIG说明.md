# config.json 配置说明

## server

TCP 服务监听和并发配置。

| 配置项 | 说明 |
|---|---|
| `host` | 监听 IP。`0.0.0.0` 表示监听本机所有网卡。 |
| `port` | 监听端口，默认 `2222`。 |
| `encoding` | 设备报文编码，当前为 `utf-8`。 |
| `backlog` | TCP 等待 accept 的连接队列长度。 |
| `recv_buffer_size` | 单次 socket 接收缓冲区大小。 |
| `worker_threads` | 业务处理线程数。 |
| `max_pending_tasks` | 待处理消息上限，防止 MES 或数据库变慢时内存无限上涨。 |

## mes

MES 文件上传接口配置。

| 配置项 | 说明 |
|---|---|
| `url` | MES 上传接口地址。 |
| `file_field` | multipart/form-data 文件字段名。 |
| `upload_filename` | 上传给 MES 时展示的文件名。 |
| `timeout_seconds` | 单次 HTTP 请求超时时间。 |
| `retry_times` | 失败重试次数，不含第一次请求。`2` 表示最多请求 3 次。 |
| `retry_interval_seconds` | 每次重试之间等待秒数。 |
| `http_pool_size` | HTTP 连接池大小，用于复用到 MES 的连接。 |
| `headers` | MES 要求的固定请求头。 |

## database

Oracle 数据库和连接池配置。

| 配置项 | 说明 |
|---|---|
| `host` / `port` / `service_name` | Oracle 连接地址。 |
| `user` / `password` | Oracle 账号密码。 |
| `pool_min` / `pool_max` / `pool_increment` | Oracle 连接池规模。 |
| `pool_timeout_seconds` | 空闲连接可回收时间。 |
| `pool_wait_timeout_seconds` | 连接池满时等待连接的最长秒数。 |
| `pool_max_lifetime_seconds` | 单个连接最大生命周期。 |
| `pool_ping_interval_seconds` | 空闲连接借出前健康检查间隔。 |
| `pool_ping_timeout_seconds` | 健康检查超时秒数。 |
| `tcp_connect_timeout_seconds` | Oracle TCP 连接超时秒数。 |
| `mo_cache_ttl_seconds` | 工单缓存时间，单位秒；同一设备编码 + 产线编码在缓存有效期内不重复查询 Oracle，当前值以 `config.json` 为准。 |
| `query_mo_sql` | 按设备报文中的产线编码查询当前启用工单。参数名必须是 `:pl_code`。 |
| `query_material_usage_sql` | 按 `MO_ID` 查询工单物料用量。参数名必须是 `:mo_id`。 |

当前工单查询逻辑：

```sql
SELECT bm.MO_ID, bm.MO_CODE
FROM BS_MO bm
LEFT JOIN BS_MO_PROG bmp ON bmp.mo_id = bm.mo_id
LEFT JOIN BS_PL bp ON bp.PL_ID = bmp.PL_ID
WHERE bp.PL_CODE = :pl_code
  AND bm.MO_STAT = 2
```

其中 `:pl_code` 来自设备报文产线编码，例如 `SMT07`、`SMT08`。

## payload

MES JSON 固定字段配置。

| 配置项 | 说明 |
|---|---|
| `type` | 固定为 `Content`。 |
| `partnerCode` | 固定为 `PGPG`。 |
| `devCode` | 设备报文中的设备编码为空或异常时使用的兜底值，默认 `TEST00000000`。正常情况下上传 `devCode` 从设备报文取。 |
| `deviceType` | 固定为 `SMT`。 |
| `subType` | 固定为 `std`。 |

## paths

运行目录配置。相对路径会以 `config.json` 所在目录为基准。

| 配置项 | 说明 |
|---|---|
| `logs_dir` | 所有长期排查日志根目录。程序会在下面按 `yyyyMMdd` 创建日期文件夹。 |
| `outbox_dir` | 临时上传文件目录。文件仅用于 multipart/form-data 上传 MES，上传完成后删除，不作为长期归档目录。 |

GUI 界面提供“日志路径”输入框和“选择”按钮。用户在 GUI 中选择日志路径后，本次启动会优先使用界面选择的路径；未选择时使用 `config.json` 中的 `paths.logs_dir`。

当前日志目录结构：

```text
logs/
  20260628/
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
```

排查某一天问题时，只需要打开对应日期目录，例如 `logs/20260628/`，即可同时查看 server 日志、原始接收报文、报警记录、上传 JSON 和失败落盘文件。

## 消息类型处理说明

- `LSMTPD` 是生产数据消息，会按业务逻辑解析并上传 MES。
- `LSMTAL` 是设备报警消息，当前只写入 `server/server.log`、`received/` 和 `alarms/`，不查询数据库、不生成 MES payload、不上传 MES。
