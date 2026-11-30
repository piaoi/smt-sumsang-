"""
TCP MES 上传服务。

程序职责：
1. 作为 TCP Server 接收设备长连接数据。
2. 按 STX(\x02) / ETX(\x03) 从 TCP 字节流中拆出完整报文。
3. 按设备协议使用 "/" 分隔解析报文。
4. 根据报文中的产线编码查询 Oracle 当前工单 MO_ID / MO_CODE。
5. 生成 MES 要求的 JSON 文件，并以 multipart/form-data 上传到 MES API。
6. 将运行日志按天写入 logs，将最终失败消息落盘到 failed，便于追溯和补偿。

资源生命周期：
- 点击 GUI “启动”或命令行启动服务时创建 Oracle 连接池和 MES HTTP Session。
- 每条业务消息只从连接池借连接，查询结束自动归还，不频繁创建数据库连接。
- 点击 GUI “停止”或进程收到停止信号时关闭 TCP 服务、线程池、HTTP Session 和 Oracle 连接池。
"""

import argparse
import json
import logging
import os
import queue
import signal
import socket
import sys
import threading
import time
import uuid
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from datetime import datetime
from logging.handlers import TimedRotatingFileHandler
from pathlib import Path

import oracledb
import requests


STX = b"\x02"
ETX = b"\x03"


def ensure_tcl_tk_env():
    """为 Tkinter/PyInstaller 运行环境补充 Tcl/Tk 路径。

    某些 Windows Python 环境中 Tcl/Tk 文件存在，但环境变量没有设置。
    GUI 启动前调用本函数，可以降低打包后找不到 init.tcl 的风险。
    """
    python_root = Path(sys.executable).resolve().parent
    tcl_dir = python_root / "tcl" / "tcl8.6"
    tk_dir = python_root / "tcl" / "tk8.6"
    if tcl_dir.exists():
        os.environ.setdefault("TCL_LIBRARY", str(tcl_dir))
    if tk_dir.exists():
        os.environ.setdefault("TK_LIBRARY", str(tk_dir))


class MessageParseError(Exception):
    """设备报文格式错误、字段不足、产线未配置等解析类异常。"""
    pass


class MoNotFoundError(Exception):
    """根据产线 PL_ID 未查询到当前启用工单时抛出。"""
    pass


class MesUploadError(Exception):
    """MES HTTP 调用失败或 MES 返回非成功 resultCode 时抛出。"""
    def __init__(self, message, response_body=None, attempt_ids=None):
        super().__init__(message)
        self.response_body = response_body
        self.attempt_ids = attempt_ids or []


class SubmissionQueueFull(Exception):
    """业务处理队列达到上限时抛出，用于防止内存无限上涨。"""
    pass


class QueueLogHandler(logging.Handler):
    """把 logging 日志写入 GUI 队列。

    Tkinter 控件只能在主线程更新，因此后台线程不能直接写文本框。
    本 Handler 将日志放入 Queue，GUI 主线程定时取出并显示。
    """
    def __init__(self, log_queue, min_level=logging.INFO, first_line_only=False):
        super().__init__(min_level)
        self.log_queue = log_queue
        self.first_line_only = first_line_only

    def emit(self, record):
        try:
            message = self.format(record)
            if self.first_line_only:
                message = message.splitlines()[0]
            self.log_queue.put(message)
        except Exception:
            pass


def load_config(path):
    """读取配置并准备运行目录。

    配置文件使用 JSON，是为了方便现场维护和打包后直接修改。
    JSON 不支持真正的注释，因此 config.json 中的说明采用 `_comment`
    字段承载；业务代码只读取明确需要的键，会忽略这些说明字段。
    """
    with open(path, "r", encoding="utf-8") as f:
        config = json.load(f)

    base_dir = Path(path).resolve().parent
    for key in ("logs_dir", "failed_dir", "outbox_dir"):
        configured = Path(config["paths"][key])
        if not configured.is_absolute():
            configured = base_dir / configured
        config["paths"][key] = str(configured)
        configured.mkdir(parents=True, exist_ok=True)

    return config


def setup_logging(logs_dir, extra_handlers=None):
    """初始化日志系统。

    日志策略：
    - 文件日志写入 logs/server.log，并按自然日滚动。
    - 保留 30 天日志，避免长期运行后磁盘无限增长。
    - GUI 模式下额外增加 QueueLogHandler，把日志同步到界面。
    - 每次启动前关闭旧 handler，避免 GUI 多次启动/停止后文件句柄泄漏。
    """
    log_path = Path(logs_dir) / "server.log"
    logger = logging.getLogger()
    logger.setLevel(logging.INFO)

    for handler in logger.handlers[:]:
        logger.removeHandler(handler)
        handler.close()

    formatter = logging.Formatter(
        "%(asctime)s [%(levelname)s] [%(threadName)s] %(message)s"
    )

    file_handler = TimedRotatingFileHandler(
        log_path, when="midnight", interval=1, backupCount=30, encoding="utf-8"
    )
    file_handler.suffix = "%Y-%m-%d"
    file_handler.setFormatter(formatter)
    logger.addHandler(file_handler)

    console_handler = logging.StreamHandler(sys.stdout)
    console_handler.setFormatter(formatter)
    logger.addHandler(console_handler)

    for handler in extra_handlers or []:
        handler.setFormatter(formatter)
        logger.addHandler(handler)


def to_int(value, default=0):
    """将协议中的数字字段转为 int；空值或非法值按默认值处理。"""
    if value is None or value == "":
        return default
    try:
        return int(value)
    except ValueError:
        return default


def format_device_time(value):
    """将设备时间统一为 MES 使用的 yyyy-MM-dd HH:mm:ss 格式。"""
    if not value:
        return datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    for fmt in ("%Y%m%d%H%M%S", "%Y-%m-%d %H:%M:%S"):
        try:
            return datetime.strptime(value, fmt).strftime("%Y-%m-%d %H:%M:%S")
        except ValueError:
            pass
    return value


def seconds_between(start_value, end_value):
    """计算开始/结束时间差，作为当前运行时间的暂定值。"""
    try:
        start = datetime.strptime(format_device_time(start_value), "%Y-%m-%d %H:%M:%S")
        end = datetime.strptime(format_device_time(end_value), "%Y-%m-%d %H:%M:%S")
        return max(0, int((end - start).total_seconds()))
    except ValueError:
        return 0


def product_id_from_recipe(recipe_name):
    """从程序名中暂定提取 productId。

    目前规则：程序名 `2120-01722001-0210-...` 取前两段为
    `2120-01722001`。等完整字段映射确认后，此处可能需要调整。
    """
    parts = recipe_name.split("-")
    if len(parts) >= 2:
        return "-".join(parts[:2])
    return recipe_name


def require_fields(parts, count):
    """校验报文字段数量，避免后续按下标读取时产生隐蔽错误。"""
    if len(parts) < count:
        raise MessageParseError(f"字段数量不足，期望至少 {count} 个，实际 {len(parts)} 个")


def parse_block(parts, index, count, block_name):
    """解析 Head/Nozzle/Feeder 重复区。

    当前协议中三类重复区每条记录都是 11 个字段：
    位置字段、名称/料号字段、吸取/贴装/错误/抛料统计等。
    """
    rows = []
    for _ in range(count):
        if index + 11 > len(parts):
            raise MessageParseError(f"{block_name} 数据不完整")
        rows.append(parts[index : index + 11])
        index += 11
    return rows, index


def parse_raw_message(raw_text, config):
    """解析一条完整设备报文。

    输入必须是已经去掉 TCP 边界影响的一条业务消息，通常来自
    `extract_messages()` 对 STX/ETX 的拆包结果。

    当前字段约定来自样例 `对照.log`：
    - parts[0]：消息类型，当前只支持 LSMTPD
    - parts[2]：设备/轨道编码，暂写入 MES trackId
    - parts[3]：产线编码，暂写入 MES stageId，并用于查 PL_ID
    - parts[4]：程序名称，暂用于 recipeName/productId
    - parts[5]：设备发生时间
    - parts[6]：大板条码，暂用于 feeder.serailNo，空值用默认值

    注意：完整映射关系确认后，主要修改本函数和 build_payload()。
    """
    text = raw_text.strip("\x02\x03\r\n")
    parts = text.split("/")
    require_fields(parts, 19)

    if parts[0] != "LSMTPD":
        raise MessageParseError(f"不支持的消息类型：{parts[0]}")

    recipe_name = parts[4]
    device_time = format_device_time(parts[5])
    serial_no = parts[6] or config["payload"].get("default_serial_no", "")
    track_id = parts[2]
    stage_id = parts[3]

    head_count = to_int(parts[14])
    nozzle_count = to_int(parts[15])
    tape_feeder_count = to_int(parts[16])
    stick_feeder_count = to_int(parts[17])
    tray_feeder_count = to_int(parts[18])
    total_feeder_count = tape_feeder_count + stick_feeder_count + tray_feeder_count

    index = 19
    head_rows, index = parse_block(parts, index, head_count, "Head")
    nozzle_rows, index = parse_block(parts, index, nozzle_count, "Nozzle")
    feeder_rows, index = parse_block(parts, index, total_feeder_count, "Feeder")

    if index + 6 > len(parts):
        raise MessageParseError("尾部产量和时间数据不完整")

    worked_array = to_int(parts[index])
    skipped_array = to_int(parts[index + 1])
    bad_mark_array = to_int(parts[index + 2])
    raw_start_time = parts[index + 3]
    raw_end_time = parts[index + 4]
    start_time = format_device_time(raw_start_time)
    end_time = format_device_time(raw_end_time)
    array_count = to_int(parts[index + 5])
    index += 6
    if len(parts) < index + array_count + 5:
        raise MessageParseError("尾部拼板条码、2Dmark 或固定结束符数据不完整")

    array_codes = parts[index : index + array_count] if array_count > 0 else []
    index += array_count
    two_d_mark = parts[index]
    index += 1

    fixed_tail = parts[index : index + 4]
    if len(fixed_tail) < 4 or any(fixed_tail):
        raise MessageParseError("报文尾部固定 //// 结束符不完整")

    # 产线编码来自设备报文第 3 个业务字段；不同产线映射到不同 PL_ID，
    # 后续再用 PL_ID 查询当前启用工单，MES 地址保持同一个。
    line_key = stage_id
    pl_id = config.get("line_pl_map", {}).get(line_key)
    if not pl_id:
        raise MessageParseError(f"未配置线体 {line_key} 对应的 PL_ID")

    parsed = {
        "message_type": parts[0],
        "message_seq": parts[1],
        "track_id": track_id,
        "stage_id": stage_id,
        "pl_id": pl_id,
        "recipe_name": recipe_name,
        "product_id": product_id_from_recipe(recipe_name),
        "device_time": device_time,
        "serial_no": serial_no,
        "total_panel_qty": to_int(parts[7]),
        "oee": {
            "totalOtherTime": to_int(parts[13]),
            "totalRunTime": to_int(parts[11]),
            "totalStopTime": to_int(parts[12]),
            "totalWaitTime": to_int(parts[10]),
            "runTime": seconds_between(raw_start_time, raw_end_time),
            "stopTime": 0,
            "waitTime": 0,
            "otherTime": 0
        },
        "worked_array": worked_array,
        "skipped_array": skipped_array,
        "bad_mark_array": bad_mark_array,
        "start_time": start_time,
        "end_time": end_time,
        "array_count": array_count,
        "array_codes": array_codes,
        "two_d_mark": two_d_mark,
        "head_rows": head_rows,
        "nozzle_rows": nozzle_rows,
        "feeder_rows": feeder_rows
    }
    return parsed


def build_nozzles(parsed):
    """构造 MES body.nozzles。

    当前映射仍按样例结构暂定：
    - row[0] -> subId
    - row[1] -> posLoc
    - row[2] -> nozzleName
    - row[4:9] -> 吸取、贴装、错误、抛料等数量
    """
    nozzles = []
    for row in parsed["nozzle_rows"]:
        sub_id, nozzle_pos, nozzle_name = row[0], row[1], row[2]
        pickup, place, pick_error, vision_error, dummy = row[4:9]
        loss = to_int(pickup) - to_int(place)
        nozzles.append({
            "subId": sub_id,
            "posLoc": nozzle_pos,
            "nozzleName": nozzle_name,
            "mountQty": to_int(place),
            "lossQty": max(0, loss),
            "takeUpMissQty": to_int(pick_error),
            "chipRcgMissQty": to_int(vision_error),
            "otherLossQty": to_int(dummy),
            "totalMountQty": to_int(place),
            "totalLossQty": max(0, loss),
            "totalTakeUpMissQty": to_int(pick_error),
            "totalChipRcgMissQty": to_int(vision_error),
            "totalOtherLossQty": to_int(dummy),
            "devTime": parsed["device_time"]
        })
    return nozzles


def build_feeders(parsed):
    """构造 MES body.feeders。

    feeder 的 serailNo 当前使用大板条码；若设备未上传大板条码，
    使用 config.payload.default_serial_no，避免 MES 必填字段为空。
    """
    feeders = []
    for row in parsed["feeder_rows"]:
        sub_id, slot, name, part_no = row[0], row[1], row[2], row[3]
        pickup, place, pick_error, vision_error, dummy = row[4:9]
        loss = to_int(pickup) - to_int(place)
        feeders.append({
            "subId": sub_id,
            "posLoc": name or slot,
            "partNo": part_no,
            "serailNo": parsed["serial_no"],
            "devSeq": "",
            "mountQty": to_int(place),
            "lossQty": max(0, loss),
            "takeUpMissQty": to_int(pick_error),
            "chipRcgMissQty": to_int(vision_error),
            "otherLossQty": to_int(dummy),
            "totalMountQty": to_int(place),
            "totalLossQty": max(0, loss),
            "totalTakeUpMissQty": to_int(pick_error),
            "totalChipRcgMissQty": to_int(vision_error),
            "totalOtherLossQty": to_int(dummy),
            "devTime": parsed["device_time"],
            "operateType": ""
        })
    return feeders


def build_payload(parsed, mo_id, mo_code, config):
    """构造最终上传到 MES 的 JSON 内容。

    固定字段来自 config.payload：
    type / partnerCode / devCode / deviceType。

    动态字段来源：
    - moId/moCode 来自 Oracle 当前工单查询。
    - recipeName/productId/trackId/stageId/deviceTime 来自设备报文。
    - feeders/nozzles/prodQty/oee 来自设备统计数据。
    """
    payload_config = config["payload"]
    panel_qty = parsed["worked_array"]
    pcb_qty = panel_qty * max(1, parsed["array_count"])

    # 这里先保留当前确认过的暂定字段映射；你给完整映射后只需要收敛本函数和解析函数。
    return {
        "_id": uuid.uuid4().hex,
        "type": payload_config["type"],
        "partnerCode": payload_config["partnerCode"],
        "devCode": payload_config["devCode"],
        "time": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
        "body": {
            "subType": payload_config.get("subType", "std"),
            "moId": mo_id,
            "moCode": mo_code,
            "recipeName": parsed["recipe_name"],
            "productId": parsed["product_id"],
            "trackId": parsed["track_id"],
            "stageId": parsed["stage_id"],
            "deviceTime": parsed["device_time"],
            "oee": parsed["oee"],
            "prodQty": {
                "panelQty": panel_qty,
                "pcbQty": pcb_qty,
                "firstTrackPanelQty": panel_qty if parsed["track_id"] == "1" else 0,
                "firstTrackPcbQty": pcb_qty if parsed["track_id"] == "1" else 0,
                "secondTrackPanelQty": panel_qty if parsed["track_id"] == "2" else 0,
                "secondTrackPcbQty": pcb_qty if parsed["track_id"] == "2" else 0,
                "totalPanelQty": parsed["total_panel_qty"],
                "totalPcbQty": parsed["total_panel_qty"] * max(1, parsed["array_count"]),
                "totalFirstTrackPanelQty": parsed["total_panel_qty"] if parsed["track_id"] == "1" else 0,
                "totalFirstTrackPcbQty": parsed["total_panel_qty"] * max(1, parsed["array_count"]) if parsed["track_id"] == "1" else 0,
                "totalSecondTrackPanelQty": parsed["total_panel_qty"] if parsed["track_id"] == "2" else 0,
                "totalSecondTrackPcbQty": parsed["total_panel_qty"] * max(1, parsed["array_count"]) if parsed["track_id"] == "2" else 0,
                "extendData": ""
            },
            "feeders": build_feeders(parsed),
            "nozzles": build_nozzles(parsed),
            "events": []
        },
        "atts": [],
        "deviceType": payload_config["deviceType"]
    }


class MoRepository:
    """Oracle 工单查询仓储。

    设计目标：
    - 服务启动时创建连接池，而不是每条消息创建新连接。
    - 业务线程使用 `with self.pool.acquire()` 借连接，查询结束自动归还。
    - 服务停止时调用 close() 关闭连接池，释放数据库资源。

    这样既能支持多线程并发，又能避免频繁连接导致 Oracle 连接数耗尽。
    """
    def __init__(self, config):
        db = config["database"]
        dsn = oracledb.makedsn(
            db["host"], int(db["port"]), service_name=db["service_name"]
        )
        self.query_sql = db["query_mo_sql"]
        self.closed = False
        self.pool = oracledb.create_pool(
            user=db["user"],
            password=db["password"],
            dsn=dsn,
            min=int(db.get("pool_min", 1)),
            max=int(db.get("pool_max", 5)),
            increment=int(db.get("pool_increment", 1)),
            getmode=oracledb.POOL_GETMODE_TIMEDWAIT,
            timeout=int(db.get("pool_timeout_seconds", 300)),
            wait_timeout=int(db.get("pool_wait_timeout_seconds", 10)),
            max_lifetime_session=int(db.get("pool_max_lifetime_seconds", 3600)),
            ping_interval=int(db.get("pool_ping_interval_seconds", 60)),
            ping_timeout=int(db.get("pool_ping_timeout_seconds", 5)),
            tcp_connect_timeout=float(db.get("tcp_connect_timeout_seconds", 5)),
        )
        logging.info(
            "Oracle 连接池已创建：%s:%s/%s min=%s max=%s",
            db["host"],
            db["port"],
            db["service_name"],
            db.get("pool_min", 1),
            db.get("pool_max", 5),
        )

    def close(self):
        if self.closed:
            return
        try:
            self.pool.close(force=False)
            logging.info("Oracle 连接池已关闭")
        except Exception:
            logging.exception("Oracle 连接池正常关闭失败，尝试强制关闭")
            self.pool.close(force=True)
            logging.info("Oracle 连接池已强制关闭")
        finally:
            self.closed = True

    def get_active_mo(self, pl_id):
        if self.closed:
            raise RuntimeError("Oracle 连接池已关闭")
        # 连接池在启动时创建；业务线程这里只是借连接，用完由 with 自动归还。
        with self.pool.acquire() as conn:
            with conn.cursor() as cursor:
                cursor.execute(self.query_sql, {"pl_id": pl_id})
                row = cursor.fetchone()
                if not row:
                    raise MoNotFoundError(f"PL_ID={pl_id} 未查询到 MO_ID/MO_CODE")
                return str(row[0]), str(row[1])


class MesUploader:
    """MES 文件上传客户端。

    MES 接口要求 multipart/form-data 上传文件，因此程序先把 payload
    写为 JSON 文件，再以配置中的 file_field 作为表单字段名上传。

    使用 requests.Session 是为了复用 HTTP 连接，降低 1 秒 1 条甚至更高
    频率下的 TCP 建连开销。
    """
    def __init__(self, config):
        self.config = config["mes"]
        self.session = requests.Session()
        pool_size = int(self.config.get("http_pool_size", 10))
        adapter = requests.adapters.HTTPAdapter(
            pool_connections=pool_size,
            pool_maxsize=pool_size,
        )
        self.session.mount("http://", adapter)
        self.session.mount("https://", adapter)
        self.session.headers.update(dict(self.config["headers"]))

    def close(self):
        self.session.close()
        logging.info("MES HTTP 会话已关闭")

    def upload(self, payload, file_path, rewrite_upload_file=None):
        """上传单个 payload 文件。

        成功条件：HTTP 正常且响应 JSON 中 body.resultCode == "0000"。
        失败策略：按配置重试 retry_times 次；最终仍失败则抛出异常，
        由 MessageProcessor 统一记录日志和落盘。

        每次重试都会刷新 payload["_id"] 并重写上传文件，避免 MES 侧
        MongoDB 唯一索引认为同一个 _id 重复写入。
        """
        last_error = None
        attempts = int(self.config.get("retry_times", 2)) + 1
        attempt_ids = []

        for attempt in range(1, attempts + 1):
            try:
                if attempt > 1:
                    old_id = payload.get("_id")
                    payload["_id"] = uuid.uuid4().hex
                    if rewrite_upload_file:
                        rewrite_upload_file(payload, file_path)
                    logging.info(
                        "MES 重试前已刷新 payload_id，attempt=%s old_id=%s new_id=%s",
                        attempt,
                        old_id,
                        payload["_id"],
                    )
                attempt_ids.append(payload.get("_id", ""))

                with open(file_path, "rb") as f:
                    files = {
                        self.config["file_field"]: (
                            self.config["upload_filename"],
                            f,
                            "application/octet-stream",
                        )
                    }
                    response = self.session.post(
                        self.config["url"],
                        files=files,
                        timeout=int(self.config.get("timeout_seconds", 20)),
                    )
                response_text = response.text
                response.raise_for_status()
                data = response.json()
                result_code = data.get("body", {}).get("resultCode")
                if result_code == "0000":
                    logging.info("MES 上传成功，payload_id=%s response=%s", payload["_id"], response_text)
                    print("MES上传成功")
                    return data

                exception = data.get("body", {}).get("exception", "")
                last_error = MesUploadError(
                    exception or f"MES 返回失败 resultCode={result_code}",
                    data,
                    attempt_ids,
                )
                logging.warning(
                    "MES 上传失败，第 %s/%s 次，payload_id=%s response=%s",
                    attempt,
                    attempts,
                    payload["_id"],
                    response_text,
                )
                if exception:
                    print(exception)
            except Exception as exc:
                last_error = exc
                logging.exception(
                    "MES 上传异常，第 %s/%s 次，payload_id=%s",
                    attempt,
                    attempts,
                    payload.get("_id"),
                )
                print(str(exc))

            if attempt < attempts:
                time.sleep(float(self.config.get("retry_interval_seconds", 2)))

        if isinstance(last_error, MesUploadError):
            last_error.attempt_ids = attempt_ids
            raise last_error
        raise MesUploadError(str(last_error), attempt_ids=attempt_ids)


class MessageProcessor:
    """单条业务消息处理器。

    处理顺序固定为：
    1. 解析设备报文。
    2. 根据产线编码映射 PL_ID。
    3. 查询 Oracle 当前启用工单。
    4. 生成 MES JSON 文件。
    5. 调用 MES 接口上传。
    6. 失败时记录完整证据并落盘。

    这个类不直接管理线程；线程调度由 TcpMesServer 的线程池负责。
    """
    def __init__(self, config, mo_repo, uploader):
        self.config = config
        self.mo_repo = mo_repo
        self.uploader = uploader
        self.outbox_dir = Path(config["paths"]["outbox_dir"])
        self.failed_dir = Path(config["paths"]["failed_dir"])

    def process(self, raw_text, peer):
        """处理一条从 TCP 长连接中拆出的完整设备消息。"""
        payload = None
        file_path = None
        try:
            parsed = parse_raw_message(raw_text, self.config)
            mo_id, mo_code = self.mo_repo.get_active_mo(parsed["pl_id"])
            payload = build_payload(parsed, mo_id, mo_code, self.config)
            file_path = self.write_upload_file(payload)
            self.uploader.upload(payload, file_path, self.write_upload_file)
        except Exception as exc:
            # 生产现场不能静默丢数：解析失败、查不到工单、MES 最终失败都要落盘。
            logging.exception("消息处理失败，peer=%s", peer)
            self.save_failed(raw_text, payload, exc)
            if isinstance(exc, MesUploadError) and exc.response_body:
                exception = exc.response_body.get("body", {}).get("exception", str(exc))
                if exception:
                    print(exception)
            else:
                print(str(exc))
        finally:
            if file_path:
                try:
                    Path(file_path).unlink(missing_ok=True)
                except OSError:
                    logging.warning("删除临时上传文件失败：%s", file_path, exc_info=True)

    def write_upload_file(self, payload, file_path=None):
        """将 payload 写成 MES 要求上传的文件。

        文件名使用独立 UUID，避免多个线程同时上传时临时文件重名。
        payload["_id"] 在 MES 重试时可能刷新，文件路径保持不变、内容重写。
        multipart 中暴露给 MES 的文件名仍使用配置 upload_filename。
        """
        if file_path is None:
            file_path = self.outbox_dir / f"upload_{uuid.uuid4().hex}_{self.config['mes']['upload_filename']}"
        else:
            file_path = Path(file_path)
        with open(file_path, "w", encoding="utf-8") as f:
            json.dump(payload, f, ensure_ascii=False, indent=2)
        return str(file_path)

    def save_failed(self, raw_text, payload, exc):
        """保存最终失败消息。

        落盘内容包括：
        - 失败时间
        - 异常文本
        - MES 响应体，如果有
        - 原始设备报文
        - 已生成的 payload，如果已生成

        这样后续可以人工排查，也可以扩展成失败补传功能。
        """
        day_dir = self.failed_dir / datetime.now().strftime("%Y-%m-%d")
        day_dir.mkdir(parents=True, exist_ok=True)
        fail_path = day_dir / f"{datetime.now().strftime('%H%M%S')}_{uuid.uuid4().hex}.json"
        response_body = exc.response_body if isinstance(exc, MesUploadError) else None
        attempt_ids = exc.attempt_ids if isinstance(exc, MesUploadError) else []
        record = {
            "time": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
            "error": str(exc),
            "response": response_body,
            "upload_attempt_ids": attempt_ids,
            "raw_message": raw_text,
            "payload": payload,
        }
        with open(fail_path, "w", encoding="utf-8") as f:
            json.dump(record, f, ensure_ascii=False, indent=2)
        logging.info("失败消息已落盘：%s", fail_path)


class TcpMesServer:
    """TCP Server 和并发调度器。

    每个 TCP 客户端连接使用一个轻量线程读取字节流。
    真正的业务处理提交到 ThreadPoolExecutor，避免某条消息上传慢时
    阻塞同一长连接上的后续数据接收。

    pending_semaphore 用于限制待处理任务数量，防止 MES/数据库异常变慢
    时内存持续上涨。
    """
    def __init__(self, config, processor):
        self.config = config
        self.processor = processor
        self.stop_event = threading.Event()
        self.server_socket = None
        worker_threads = int(config["server"].get("worker_threads", 8))
        max_pending = int(config["server"].get("max_pending_tasks", worker_threads * 100))
        self.executor = ThreadPoolExecutor(
            max_workers=worker_threads,
            thread_name_prefix="msg-worker",
        )
        # 防止数据库或 MES 变慢时，TCP 接收线程无限提交任务导致内存上涨。
        self.pending_semaphore = threading.BoundedSemaphore(max_pending)

    def serve_forever(self):
        """启动 TCP 监听循环，直到 stop_event 被设置。"""
        server_config = self.config["server"]
        host = server_config.get("host", "0.0.0.0")
        port = int(server_config.get("port", 2222))
        backlog = int(server_config.get("backlog", 20))

        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
            self.server_socket = sock
            sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
            sock.bind((host, port))
            sock.listen(backlog)
            sock.settimeout(1)
            logging.info("TCP MES Server 已启动，监听 %s:%s", host, port)
            print(f"TCP MES Server 已启动，监听 {host}:{port}")

            while not self.stop_event.is_set():
                try:
                    client, peer = sock.accept()
                except socket.timeout:
                    continue
                except OSError:
                    if self.stop_event.is_set():
                        break
                    raise
                thread = threading.Thread(
                    target=self.handle_client,
                    args=(client, peer),
                    daemon=True,
                    name=f"client-{peer[0]}:{peer[1]}",
                )
                thread.start()
            self.executor.shutdown(wait=True, cancel_futures=False)

    def stop(self):
        """通知服务停止。

        关闭 server_socket 可以打断 accept() 等待；客户端连接线程会因为
        stop_event 和 socket timeout 在短时间内退出。
        """
        self.stop_event.set()
        if self.server_socket:
            self.server_socket.close()

    def handle_client(self, client, peer):
        """读取单个 TCP 客户端长连接。

        TCP 没有消息边界，因此这里只负责累积字节并交给 extract_messages()
        按 STX/ETX 拆成完整业务报文。
        """
        logging.info("客户端已连接：%s", peer)
        encoding = self.config["server"].get("encoding", "utf-8")
        recv_size = int(self.config["server"].get("recv_buffer_size", 4096))
        buffer = b""

        with client:
            client.settimeout(1)
            while not self.stop_event.is_set():
                try:
                    chunk = client.recv(recv_size)
                except socket.timeout:
                    continue
                except ConnectionError:
                    break
                if not chunk:
                    break
                buffer += chunk
                messages, buffer = extract_messages(buffer)
                for msg_bytes in messages:
                    try:
                        raw_text = msg_bytes.decode(encoding)
                    except UnicodeDecodeError:
                        raw_text = msg_bytes.decode(encoding, errors="replace")
                    self.submit_message(raw_text, peer)

        logging.info("客户端已断开：%s", peer)

    def submit_message(self, raw_text, peer):
        """将完整业务报文提交到线程池处理，并执行队列上限保护。"""
        if not self.pending_semaphore.acquire(blocking=False):
            exc = SubmissionQueueFull("待处理消息队列已满，当前消息未上传")
            logging.error("%s，peer=%s", exc, peer)
            self.processor.save_failed(raw_text, None, exc)
            return

        def run_and_release():
            try:
                self.processor.process(raw_text, peer)
            finally:
                self.pending_semaphore.release()

        try:
            self.executor.submit(run_and_release)
        except RuntimeError as exc:
            self.pending_semaphore.release()
            logging.warning("服务正在停止，消息未提交处理：%s", exc)


def extract_messages(buffer):
    """从 TCP 缓冲区提取 STX/ETX 包围的完整消息。

    返回值：
    - messages：本次已经完整接收的消息列表，不含 STX/ETX
    - buffer：剩余未完整接收的数据，供下一次 recv 继续拼接
    """
    messages = []
    while True:
        # TCP 是字节流，不能假设一次 recv 就是一条完整报文；必须按 STX/ETX 重组。
        start = buffer.find(STX)
        if start < 0:
            return messages, b""
        end = buffer.find(ETX, start + 1)
        if end < 0:
            return messages, buffer[start:]
        messages.append(buffer[start + 1 : end])
        buffer = buffer[end + 1 :]


@contextmanager
def build_runtime(config_path, extra_log_handlers=None, config_overrides=None):
    """构建并托管服务运行时资源。

    这里是资源生命周期的统一入口：
    - 加载配置
    - 初始化日志
    - 创建 Oracle 连接池
    - 创建 MES HTTP Session
    - 创建消息处理器

    finally 中按相反顺序关闭外部资源，确保启动失败或运行异常时也能释放。
    """
    config = load_config(config_path)
    if config_overrides:
        for section, values in config_overrides.items():
            if isinstance(values, dict):
                config.setdefault(section, {}).update(values)
    setup_logging(config["paths"]["logs_dir"], extra_log_handlers)
    mo_repo = MoRepository(config)
    uploader = MesUploader(config)
    processor = MessageProcessor(config, mo_repo, uploader)
    try:
        yield config, mo_repo, processor
    finally:
        uploader.close()
        mo_repo.close()


def run_server(config_path):
    """命令行服务模式入口。"""
    with build_runtime(config_path) as (config, _mo_repo, processor):
        server = TcpMesServer(config, processor)

        def shutdown(_signum, _frame):
            logging.info("收到停止信号，准备退出")
            server.stop()

        signal.signal(signal.SIGINT, shutdown)
        signal.signal(signal.SIGTERM, shutdown)
        server.serve_forever()


class GuiServerController:
    """GUI 与后台 TCP 服务之间的控制器。

    Tkinter 主线程负责界面交互；后台服务运行在独立线程中。
    用户点击“启动”时创建后台线程，点击“停止”时通知 TcpMesServer 停止。
    """
    def __init__(self):
        self.server = None
        self.thread = None
        self.lock = threading.Lock()

    def is_running(self):
        """判断后台服务线程是否仍在运行。"""
        return self.thread is not None and self.thread.is_alive()

    def start(self, config_path, host, port, log_queue, error_queue):
        """从 GUI 启动后台服务。

        host/port 来自界面输入框，会覆盖 config.json 中的默认监听地址。
        日志通过 QueueLogHandler 写回 GUI。
        """
        with self.lock:
            if self.is_running():
                return False

            log_handler = QueueLogHandler(log_queue, logging.INFO)
            error_handler = QueueLogHandler(error_queue, logging.WARNING, first_line_only=True)
            overrides = {"server": {"host": host, "port": int(port)}}

            self.thread = threading.Thread(
                target=self._run,
                args=(config_path, overrides, [log_handler, error_handler], log_queue, error_queue),
                daemon=True,
                name="gui-server",
            )
            self.thread.start()
            return True

    def _run(self, config_path, overrides, handlers, log_queue, error_queue):
        """后台线程实际执行函数。"""
        try:
            with build_runtime(
                config_path,
                extra_log_handlers=handlers,
                config_overrides=overrides,
            ) as (config, _mo_repo, processor):
                self.server = TcpMesServer(config, processor)
                self.server.serve_forever()
        except Exception as exc:
            message = f"{datetime.now():%Y-%m-%d %H:%M:%S} [ERROR] 服务启动或运行失败：{exc}"
            log_queue.put(message)
            error_queue.put(message)
            logging.exception("GUI 服务线程异常")
        finally:
            self.server = None
            log_queue.put(f"{datetime.now():%Y-%m-%d %H:%M:%S} [INFO] 服务已停止")

    def stop(self):
        """响应 GUI 停止按钮。"""
        with self.lock:
            if self.server:
                self.server.stop()


def run_gui(config_path):
    """GUI 模式入口。

    默认运行方式会进入此函数，便于最终用户直接双击 exe 使用。
    """
    ensure_tcl_tk_env()
    import tkinter as tk
    from tkinter import messagebox
    from tkinter import scrolledtext
    from tkinter import ttk

    config = load_config(config_path)
    controller = GuiServerController()
    log_queue = queue.Queue()
    error_queue = queue.Queue()

    root = tk.Tk()
    root.title("TCP MES 上传服务")
    root.geometry("980x720")
    root.minsize(820, 560)

    root.columnconfigure(0, weight=1)
    root.rowconfigure(1, weight=1)
    root.rowconfigure(2, weight=1)

    top_frame = ttk.Frame(root, padding=10)
    top_frame.grid(row=0, column=0, sticky="ew")
    top_frame.columnconfigure(5, weight=1)

    ttk.Label(top_frame, text="监听IP").grid(row=0, column=0, padx=(0, 6), sticky="w")
    host_var = tk.StringVar(value=config["server"].get("host", "0.0.0.0"))
    host_entry = ttk.Entry(top_frame, textvariable=host_var, width=18)
    host_entry.grid(row=0, column=1, padx=(0, 16), sticky="w")

    ttk.Label(top_frame, text="端口").grid(row=0, column=2, padx=(0, 6), sticky="w")
    port_var = tk.StringVar(value=str(config["server"].get("port", 2222)))
    port_entry = ttk.Entry(top_frame, textvariable=port_var, width=10)
    port_entry.grid(row=0, column=3, padx=(0, 16), sticky="w")

    status_var = tk.StringVar(value="未启动")
    ttk.Label(top_frame, textvariable=status_var).grid(row=0, column=5, sticky="e")

    button_frame = ttk.Frame(top_frame)
    button_frame.grid(row=0, column=4, padx=(0, 16), sticky="w")
    start_button = ttk.Button(button_frame, text="启动")
    stop_button = ttk.Button(button_frame, text="停止", state="disabled")
    start_button.grid(row=0, column=0, padx=(0, 8))
    stop_button.grid(row=0, column=1)

    log_frame = ttk.LabelFrame(root, text="日志区域", padding=8)
    log_frame.grid(row=1, column=0, padx=10, pady=(0, 8), sticky="nsew")
    log_frame.rowconfigure(0, weight=1)
    log_frame.columnconfigure(0, weight=1)
    log_text = scrolledtext.ScrolledText(log_frame, wrap="word", height=18, state="disabled")
    log_text.grid(row=0, column=0, sticky="nsew")

    error_frame = ttk.LabelFrame(root, text="报错区域", padding=8)
    error_frame.grid(row=2, column=0, padx=10, pady=(0, 10), sticky="nsew")
    error_frame.rowconfigure(0, weight=1)
    error_frame.columnconfigure(0, weight=1)
    error_text = scrolledtext.ScrolledText(
        error_frame,
        wrap="word",
        height=8,
        state="disabled",
        foreground="#a40000",
    )
    error_text.grid(row=0, column=0, sticky="nsew")

    def append_text(widget, message):
        """向只读文本框追加一行内容。"""
        widget.configure(state="normal")
        widget.insert("end", message + "\n")
        widget.see("end")
        widget.configure(state="disabled")

    def validate_port(value):
        """校验监听端口输入。"""
        try:
            port = int(value)
        except ValueError:
            return None
        if 1 <= port <= 65535:
            return port
        return None

    def on_start():
        """启动按钮事件。"""
        host = host_var.get().strip() or "0.0.0.0"
        port = validate_port(port_var.get().strip())
        if port is None:
            messagebox.showerror("端口错误", "端口必须是 1 到 65535 的整数")
            return
        started = controller.start(config_path, host, port, log_queue, error_queue)
        if not started:
            return
        start_button.configure(state="disabled")
        stop_button.configure(state="normal")
        host_entry.configure(state="disabled")
        port_entry.configure(state="disabled")
        status_var.set(f"运行中：{host}:{port}")
        append_text(log_text, f"{datetime.now():%Y-%m-%d %H:%M:%S} [INFO] 正在启动服务")

    def on_stop():
        """停止按钮事件。"""
        controller.stop()
        stop_button.configure(state="disabled")
        status_var.set("正在停止")
        append_text(log_text, f"{datetime.now():%Y-%m-%d %H:%M:%S} [INFO] 正在停止服务")

    def poll_queues():
        """定时从后台日志队列取消息并刷新界面。"""
        while True:
            try:
                append_text(log_text, log_queue.get_nowait())
            except queue.Empty:
                break
        while True:
            try:
                append_text(error_text, error_queue.get_nowait())
            except queue.Empty:
                break

        if not controller.is_running() and str(start_button["state"]) == "disabled":
            start_button.configure(state="normal")
            stop_button.configure(state="disabled")
            host_entry.configure(state="normal")
            port_entry.configure(state="normal")
            if status_var.get() != "未启动":
                status_var.set("已停止")
        root.after(200, poll_queues)

    def on_close():
        """窗口关闭事件：先通知后台服务停止，再销毁窗口。"""
        controller.stop()
        root.after(300, root.destroy)

    start_button.configure(command=on_start)
    stop_button.configure(command=on_stop)
    root.protocol("WM_DELETE_WINDOW", on_close)
    poll_queues()
    root.mainloop()


def extract_first_sample_message(sample_log_path):
    """从对照日志中提取第一条 STX/ETX 包围的样例报文。"""
    with open(sample_log_path, "r", encoding="utf-8") as f:
        text = f.read()
    start = text.find("\x02")
    end = text.find("\x03", start + 1)
    if start < 0 or end < 0:
        raise MessageParseError("样例日志中未找到 STX/ETX 包围的报文")
    return text[start + 1 : end]


def parse_sample(config_path, sample_log_path, output_path):
    """本地样例解析入口，不连接数据库、不调用 MES。"""
    config = load_config(config_path)
    raw_text = extract_first_sample_message(sample_log_path)
    parsed = parse_raw_message(raw_text, config)
    payload = build_payload(parsed, "SAMPLE_MO_ID", "SAMPLE_MO_CODE", config)
    with open(output_path, "w", encoding="utf-8") as f:
        json.dump(payload, f, ensure_ascii=False, indent=2)
    print(f"样例解析完成：{output_path}")


def main():
    """程序主入口。

    默认打开 GUI；如需命令行服务模式，使用 --console。
    """
    parser = argparse.ArgumentParser(description="TCP Server 接收 SMT 数据并上传 MES")
    parser.add_argument("--config", default="config.json", help="配置文件路径")
    parser.add_argument("--console", action="store_true", help="以命令行服务模式运行")
    parser.add_argument(
        "--parse-sample",
        metavar="LOG_PATH",
        help="只解析样例日志，不启动 TCP 服务",
    )
    parser.add_argument(
        "--sample-output",
        default="sample_payload.json",
        help="样例解析输出 JSON 路径",
    )
    args = parser.parse_args()

    config_path = str(Path(args.config).resolve())
    if args.parse_sample:
        parse_sample(config_path, args.parse_sample, args.sample_output)
    elif args.console:
        run_server(config_path)
    else:
        run_gui(config_path)


if __name__ == "__main__":
    main()
