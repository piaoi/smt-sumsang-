# smt-sumsang- —— SMT 贴片机 MES 对接网关

> 通过 **Wireshark 抓包**还原 MES IoT 客户端的报文格式，**复刻一个客户端**，把韩华（三星）SMT 贴片机的生产数据解析并转换为现有 MES 系统可解析的格式，实时上传。

## 一、项目背景

- 现有 MES 系统已有一套 IoT 客户端【Java核心代码已上传】，通过 `multipart/form-data` + JSON + MongoDB 附件的方式接收设备数据。
- 本项目使用 **Wireshark 抓取 MES IoT 客户端的网络报文**，逆向还原其上传协议、字段映射和请求头。
- 在此基础上复刻一个兼容客户端：由 TCP 长连接接收贴片机实时报文，解析后组装成 MES 所需的 JSON，再上传到 MES 接口，从而实现对新贴片机的对接。

## 二、功能特性

- **TCP 长连接接收**：按 `STX(\x02)` / `ETX(\x03)` 拆包，支持半包、粘包和多条消息连续到达。
- **消息分流**：`LSMTPD` 生产数据进入上传链路；`LSMTAL` 报警数据仅归档并展示，不上传。
- **多编码兼容**：优先 `utf-8`，失败回退 `gb18030`，仍失败使用替换字符并记录 raw hex。
- **Oracle 工单 / 物料用量查询**：按产线编码查当前工单，按工单查物料用量，带缓存和单连接重连。
- **产量 / 抛料内存计数**：不依赖设备累计值，程序自行计算 `panelQty`、`pcbQty` 及累计值；抛料按设备累计值差值计算。
- **MES JSON 生成 + MongoDB 附件写入 + multipart/form-data 上传**，失败自动重试并落盘。
- **GUI（tkinter）与命令行 `--console` 两种运行模式**，日志按日期归档。
- **失败落盘**：解析失败、查不到工单、上传失败都会保存原始报文和错误信息，便于现场排查。

## 三、架构 / 数据流

```text
贴片机 TCP 长连接
   │  STX / ETX 拆包（半包、粘包处理）
   ▼
识别消息类型（LSMTPD / LSMTAL / 其他）
   │
   ├─ LSMTAL ──────────────► 仅归档 + GUI 报警展示（不上传）
   │
   ▼
原始消息落盘（received/）
   │
   ▼
LSMTPD 生产数据解析（/ 分隔字段、Head/Nozzle/Feeder 重复区、尾部产量与时间）
   │
   ├─ 查工单缓存 / Oracle（pl_code → MO_ID / MO_CODE）
   ├─ 查物料用量缓存 / Oracle（mo_id → MTRL_CODE → DOSAGE）
   │
   ▼
计算产量（panelQty / pcbQty / 累计）与抛料（PickError 差值）
   │
   ▼
生成 MES JSON（payload）
   │
   ├─ 写 MongoDB 附件（atts 引用）
   │
   ▼
multipart/form-data 上传 MES
   │
   ├─ 成功（resultCode == "0000"）→ 写日志
   └─ 失败 → 重试（最多 3 次）→ 仍失败写 failed/
```

## 四、目录结构

| 文件 / 目录 | 说明 |
|---|---|
| `tcp_mes_server.py` | 主程序：TCP 接收、报文解析、Oracle/MongoDB 交互、MES 上传，含 GUI 与 `--console` 模式 |
| `tcp_mes_server暂时最终版2.py` | 主程序的历史/临时版本 |
| `config.json` | 运行配置：监听地址、MES 接口、Oracle、MongoDB、payload 固定字段、路径 |
| `requirements.txt` | Python 依赖 |
| `FrontendController.java` | MES 侧上传接口参考实现（抓包还原对应的 Java 端） |
| `MongoStorageFact.java` | MES 侧 MongoDB 附件写入参考实现 |
| `NetAssist.exe` | 网络调试助手，用于模拟/测试贴片机 TCP 客户端 |
| `1aaatestnofilenozzles示例` | 生产报文示例 |
| `1aaatestnofile示例` | 生产报文示例 |
| `替代料工单程序.txt` / `测试工单程序.txt` | 工单测试脚本 |
| `2png_256x256.ico` | 打包用图标 |
| `设备数据解析逻辑说明.md` | 设备报文解析逻辑与源码对照 |
| `MES字段映射说明.md` | 上传 MES 的字段映射明细 |
| `程序逻辑说明.md` | 整体程序设计逻辑 |
| `CONFIG说明.md` | `config.json` 逐项配置说明 |
| `完整程序逻辑流程图.md` / `.mmd` | 程序逻辑流程图（Mermaid） |
| `打包命令.md` | PyInstaller 打包命令 |
| `AUDIT_NOTES.md` | 审计/排查记录 |
| `*.log` | 现场排查日志 |

## 五、环境依赖

- **Python 3.x**（主程序）
- **Oracle**（工单、物料用量查询）
- **MongoDB**（附件存储）
- **MES 系统**（接收上传的 JSON + 附件）

Python 依赖见 `requirements.txt`：

```text
oracledb
requests
pyinstaller
pymongo==4.10.1
```

安装：

```bash
pip install -r requirements.txt
```

## 六、快速开始

```bash
# 1. 克隆仓库
git clone https://github.com/piaoi/smt-sumsang-.git
cd smt-sumsang-

# 2. 安装依赖
pip install -r requirements.txt

# 3. 编辑 config.json（监听 IP/端口、MES 地址、Oracle/MongoDB 连接等）
#    详细说明见 CONFIG说明.md

# 4. 启动（GUI 模式，默认）
python tcp_mes_server.py

# 或命令行模式
python tcp_mes_server.py --console
```

启动后，把贴片机的 TCP 上报地址配置为程序监听的 IP 和端口（默认 `2222`），即可开始接收并上传数据。也可先用 `NetAssist.exe` 按协议格式模拟设备发送报文进行联调。

## 七、配置说明

`config.json` 主要分为以下部分，逐项说明见 [CONFIG说明.md](CONFIG说明.md)：

| 配置块 | 作用 |
|---|---|
| `server` | TCP 监听地址、端口、编码、线程池、待处理队列上限 |
| `mes` | MES 上传地址、multipart 文件字段名、超时、重试次数、请求头 |
| `database` | Oracle 连接、工单 SQL、物料用量 SQL、工单缓存时长 |
| `mongodb` | MongoDB 连接、附件集合 |
| `attachment` | 附件名称、内容与编码 |
| `payload` | MES JSON 固定字段（`type`/`partnerCode`/`devCode`/`deviceType`/`subType`） |
| `paths` | 日志目录、临时上传目录 |

## 八、协议与字段映射

- 设备报文以 `STX(\x02)` 开始、`ETX(\x03)` 结束，内部字段以 `/` 分隔（空字段有位置意义，不可删除）。
- 生产数据消息类型为 `LSMTPD`；报警消息类型为 `LSMTAL`（只归档，不上传）。
- `LSMTPD` 头部至少 19 个字段，随后依次是 Head / Nozzle / Feeder 重复区（每条固定 11 字段），最后是产量、时间、拼板条码、2Dmark 和固定尾部。

完整解析流程见 [设备数据解析逻辑说明.md](设备数据解析逻辑说明.md)，上传 MES 的字段映射见 [MES字段映射说明.md](MES字段映射说明.md)。

## 九、打包发布

使用 PyInstaller 打包为 exe，命令见 [打包命令.md](打包命令.md)，例如：

```powershell
python -m PyInstaller --clean --noconfirm --onedir --windowed --name TcpMesServer --add-data "config.json;." tcp_mes_server.py
```

现场修改 `exe` 同目录的 `config.json` 即可调整 IP、端口、数据库和 MES 地址。

## 十、运行边界与注意事项

- 当前设计适合 **1 秒 1 条左右** 的设备消息频率。
- Oracle 使用单连接串行查询；工单与物料用量均有缓存（工单缓存 180 秒），正常运行时不会每条消息都查库。
- 产量、抛料计数保存在内存中，**程序重启后重新计数**。
- 若产线数量明显增加，需重新评估 `worker_threads`、`max_pending_tasks`、MES 响应时间和 Oracle 排队情况。

## 十一、相关文档

- [程序逻辑说明.md](程序逻辑说明.md)
- [设备数据解析逻辑说明.md](设备数据解析逻辑说明.md)
- [MES字段映射说明.md](MES字段映射说明.md)
- [CONFIG说明.md](CONFIG说明.md)
- [完整程序逻辑流程图.md](完整程序逻辑流程图.md)
- [打包命令.md](打包命令.md)
- [AUDIT_NOTES.md](AUDIT_NOTES.md)
