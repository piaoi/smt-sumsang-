# MES 字段映射说明

更新日期：2026-07-04

本文描述当前 `tcp_mes_server.py` 实际上传 MES 的字段映射。若代码继续调整，应同步更新本文。

## 1. 消息类型

| 设备消息类型 | 说明 | 是否上传 MES |
|---|---|---|
| `LSMTPD` | 贴片机生产数据 | 是 |
| `LSMTAL` | 贴片机报警数据 | 否，只保存日志并展示到 GUI 报警区域 |

## 2. LSMTPD 原始字段位置

设备报文使用 `/` 分隔字段，字段位置从 0 开始。程序会保留空字段，因为空字段有位置意义。

| 位置 | 示例/含义 | 当前用途 |
|---:|---|---|
| 0 | `LSMTPD` | 消息类型，只有该类型进入生产上传链路。 |
| 1 | `0` | 消息序号，当前只解析保存，不上传。 |
| 2 | `G3SD00090009` | 设备编码，映射为外层 `devCode`。非法时使用 `config.payload.devCode` 兜底。 |
| 3 | `SMT07` | 产线编码，作为 `:pl_code` 查询当前工单。 |
| 4 | 程序名/配方名 | 映射为 `body.recipeName`，前面增加 `IT自研-`。 |
| 5 | 设备原始时间 | 当前不上传。 |
| 6 | 大板条码 | 当前不上传。 |
| 7 | 设备累计产量 | 当前不作为 MES 累计产量。 |
| 8 | 累计开机时间 | 当前不上传，`oee.totalRunTime=0`。 |
| 9 | 累计贴装时间 | 当前不上传，`oee.otherTime=0`。 |
| 10 | 累计等待时间 | 当前不上传，`oee.totalWaitTime=0`。 |
| 11 | 累计运行时间 | 映射为 `body.oee.runTime`。 |
| 12 | 累计停止时间 | 当前不上传，`oee.totalStopTime=0`。 |
| 13 | 累计空闲时间 | 映射为 `body.oee.waitTime`。 |
| 14 | Head Count | 用于定位后续重复区，不上传。 |
| 15 | Nozzle Count | 用于定位后续重复区，不上传。 |
| 16 | Tape Feeder Count | 用于计算 Feeder 总数。 |
| 17 | Stick Feeder Count | 用于计算 Feeder 总数。 |
| 18 | Tray Feeder Count | 用于计算 Feeder 总数。 |

Feeder 总数：

```text
Tape Feeder Count + Stick Feeder Count + Tray Feeder Count
```

程序会先跳过 Head 重复区，再跳过 Nozzle 重复区，然后解析 Feeder 重复区。

## 3. Feeder 重复区映射

每条 Feeder 记录固定 11 个字段：

```text
FeederBase/Slot/Name/PartName/Pickup/Place/PickError/VisionError/DummyCount/0/0
```

| 原始字段 | MES 字段 | 当前规则 |
|---|---|---|
| `FeederBase` | `subId` | `1` 映射为 `F`，`2` 映射为 `R`，其他值原样保留。 |
| `Slot` | `posLoc` | `FeederBase=1` 时前缀 `F`，`FeederBase=2` 时前缀 `R`。例：`1/24` -> `F24`，`2/38` -> `R38`。 |
| `Name` | `serailNo` | 使用设备上报的 Feeder Name。 |
| `PartName` | `partNo` | 物料编码。 |
| `Pickup` | `totalMountQty` | 当前不使用设备值，固定上传 `0`。 |
| `Place` | `operateType` | 当前固定上传空字符串。 |
| `PickError` | `lossQty` / `totalLossQty` | 作为设备累计抛料数，程序计算差值和累计值后上传。 |
| `VisionError` | 无 | 当前不上传，相关 MES 字段固定 `0`。 |
| `DummyCount` | 无 | 当前不上传，相关 MES 字段固定 `0`。 |

Feeder 输出示例：

```json
{
  "subId": "F",
  "posLoc": "F24",
  "partNo": "0102-00000250",
  "serailNo": "01-24",
  "devSeq": "",
  "mountQty": 0,
  "lossQty": 0,
  "takeUpMissQty": 0,
  "chipRcgMissQty": 0,
  "otherLossQty": 0,
  "totalMountQty": 0,
  "totalLossQty": 0,
  "totalTakeUpMissQty": 0,
  "totalChipRcgMissQty": 0,
  "totalOtherLossQty": 0,
  "devTime": "<程序发送时间>",
  "operateType": ""
}
```

## 4. mountQty 物料用量映射

`mountQty` 不取设备报文，而是按当前工单查询 Oracle：

```sql
SELECT bm.MTRL_CODE, bmm.DOSAGE
FROM BS_MO_MTRLLOC bmm
LEFT JOIN BS_MTRL bm ON bm.MTRL_ID = bmm.MTRL_ID
WHERE bmm.MO_ID = :mo_id
```

规则：

- `:mo_id` 来自当前工单查询结果。
- 查询结果按 `MTRL_CODE -> DOSAGE` 缓存。
- Feeder 的 `partNo` 匹配 `MTRL_CODE` 时，`mountQty=DOSAGE`。
- 匹配不到时，`mountQty=0`，并写 warning 日志。
- 同一 `mo_id` 的物料用量只查询一次，程序重启后缓存清空。

## 5. 抛料字段映射

设备 `PickError` 是累计值。程序不会直接把它作为本次 `lossQty`。

计数 key：

```text
device_code + pl_code + mo_id + sub_id + slot + feeder_name + part_no
```

规则：

| MES 字段 | 当前规则 |
|---|---|
| `lossQty` | 当前设备累计 `PickError` - 上一次设备累计 `PickError`。 |
| `totalLossQty` | 程序把每次 `lossQty` 累加后的累计抛料。 |
| 第一条数据 | `lossQty=0`，`totalLossQty=0`，只记录当前设备累计值作为基准。 |
| 设备累计值变小 | 按设备计数清零处理，本次 `lossQty` 取当前设备累计值。 |

## 6. 尾部字段映射

Feeder 重复区之后的尾部字段：

| 字段 | 当前用途 |
|---|---|
| `WorkedArray` | 解析保存，但不作为 MES 当前累计产量。 |
| `SkippedArray` | 解析保存，不上传。 |
| `BadMarkArray` | 解析保存，不上传。 |
| `START_TIME` | 映射为外层 `time`。 |
| `END_TIME` | 映射为 `body.deviceTime`。 |
| `ARRAY_COUNT` | 用于计算 `pcbQty`。 |
| 拼板条码区 | 按 `ARRAY_COUNT` 跳过，不上传。 |
| `2Dmark` | 解析跳过，不上传。 |
| 最后 4 个空字段 | 校验固定结束结构。 |

时间格式统一为：

```text
yyyy-MM-dd HH:mm:ss
```

## 7. 产量字段映射

程序当前自行计数，不取设备累计产量。

计数 key：

```text
device_code + pl_code + mo_id
```

规则：

| MES 字段 | 当前规则 |
|---|---|
| `panelQty` | 每条生产消息固定 `1`。 |
| `pcbQty` | `ARRAY_COUNT > 0` 时取 `ARRAY_COUNT`，否则取 `1`。 |
| `firstTrackPanelQty` | 固定 `0`。 |
| `firstTrackPcbQty` | 固定 `0`。 |
| `secondTrackPanelQty` | 固定 `0`。 |
| `secondTrackPcbQty` | 固定 `0`。 |
| `totalPanelQty` | 程序按计数 key 累加 `panelQty`。 |
| `totalPcbQty` | 程序按计数 key 累加 `pcbQty`。 |
| `totalFirstTrackPanelQty` | 固定 `0`。 |
| `totalFirstTrackPcbQty` | 固定 `0`。 |
| `totalSecondTrackPanelQty` | 固定 `0`。 |
| `totalSecondTrackPcbQty` | 固定 `0`。 |
| `extendData` | 固定 `"信息技术部自研测试"`。 |

示例：`ARRAY_COUNT=8` 时：

| 第几条 | panelQty | pcbQty | totalPanelQty | totalPcbQty |
|---:|---:|---:|---:|---:|
| 1 | 1 | 8 | 1 | 8 |
| 2 | 1 | 8 | 2 | 16 |
| 3 | 1 | 8 | 3 | 24 |

## 8. OEE 字段映射

| MES 字段 | 当前值 |
|---|---|
| `runTime` | 原始字段 11。 |
| `stopTime` | 固定 `0`。 |
| `waitTime` | 原始字段 13。 |
| `otherTime` | 固定 `0`。 |
| `totalRunTime` | 固定 `0`。 |
| `totalStopTime` | 固定 `0`。 |
| `totalWaitTime` | 固定 `0`。 |
| `totalOtherTime` | 固定 `0`。 |

## 9. MES 外层字段映射

| JSON 路径 | 当前值/来源 |
|---|---|
| `_id` | `uuid.uuid4().hex`，每次生成 payload 随机生成。重试时刷新。 |
| `type` | `config.payload.type`，当前 `Content`。 |
| `partnerCode` | `config.payload.partnerCode`，当前 `PGPG`。 |
| `devCode` | 原始字段 2；非法时使用 `config.payload.devCode`，当前兜底 `TEST00000000`。 |
| `time` | 尾部 `START_TIME`。 |
| `body.subType` | `config.payload.subType`，当前 `std`。 |
| `body.moId` | Oracle 当前工单查询结果 `MO_ID`。 |
| `body.moCode` | Oracle 当前工单查询结果 `MO_CODE`。 |
| `body.recipeName` | `"IT自研-" + 原始字段 4`。 |
| `body.productId` | 固定空字符串。 |
| `body.trackId` | 固定 `"1"`。 |
| `body.stageId` | 固定 `"1"`。 |
| `body.deviceTime` | 尾部 `END_TIME`。 |
| `body.oee` | 按本文 OEE 映射。 |
| `body.prodQty` | 按本文产量字段映射。 |
| `body.feeders` | 按本文 Feeder 映射。 |
| `body.nozzles` | 固定空数组 `[]`。 |
| `body.events` | 固定 `[{"it自研": "测试"}]`。 |
| `atts` | 附件引用数组，包含附件名和随机附件 `_id`。 |
| `deviceType` | `config.payload.deviceType`，当前 `SMT`。 |

## 10. atts 与 MongoDB 映射

MES JSON 中：

```json
"atts": [
  {
    "name": "test.u01",
    "_id": "<随机uuid>"
  }
]
```

MongoDB 中：

| Mongo 字段 | 当前值 |
|---|---|
| `_id` | 与 MES JSON 中 `atts[0]._id` 一致。 |
| `time` | 当前写入时间，格式 `yyyy-MM-dd HH:mm:ss.SSS`。 |
| `data` | `attachment.content_text` 按 `attachment.encoding` 编码后的二进制内容。 |

注意：

- payload `_id` 和附件 `_id` 不是同一个 ID。
- 每次 MES 重试都会刷新 payload `_id` 和附件 `_id`。
- MongoDB 附件写入发生在每次 MES POST 之前。

## 11. 工单查询映射

工单查询 SQL：

```sql
SELECT bm.MO_ID, bm.MO_CODE
FROM BS_MO bm
LEFT JOIN BS_MO_PROG bmp ON bmp.mo_id = bm.mo_id
LEFT JOIN BS_PL bp ON bp.PL_ID = bmp.PL_ID
WHERE bp.PL_CODE = :pl_code
  AND bm.MO_STAT = 2
```

参数：

| 参数 | 来源 |
|---|---|
| `:pl_code` | 原始字段 3，例如 `SMT07`、`SMT08`。 |

结果：

| SQL 字段 | MES 字段 |
|---|---|
| `MO_ID` | `body.moId` |
| `MO_CODE` | `body.moCode` |

查不到工单时：

- 不上传 MES。
- 写入 `logs/yyyyMMdd/failed/`。

## 12. MES 上传接口

| 项目 | 当前配置 |
|---|---|
| URL | `http://192.168.88.26:6060/iot-web/FrontendControl/UploadMessageService` |
| Method | `POST` |
| Body | `multipart/form-data` |
| 文件字段名 | `4df5cb1b3cc14a44b7abf8d4af0be57c` |
| 上传文件名 | 当前配置 `1A00test-nofilenozzles.u01` |
| 超时时间 | 当前配置 `20` 秒 |
| 失败重试 | 当前配置失败后重试 `2` 次，总共最多 `3` 次 |

请求 Header：

| Header | 当前值 |
|---|---|
| `ClientType` | `P` |
| `User-Agent` | `IoT-Client/5.0.6.0` |
| `Accept` | `application/json` |
| `Accept-Encoding` | `gzip,deflate` |
| `Connection` | `Keep-Alive` |

成功判断：

```json
{
  "body": {
    "resultCode": "0000"
  }
}
```

非 `0000`、HTTP 异常、网络异常均视为失败。
