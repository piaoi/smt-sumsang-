"""
TCP MES 上传服务。

程序职责：
1. 作为 TCP Server 接收设备长连接数据。
2. 按 STX(\x02) / ETX(\x03) 从 TCP 字节流中拆出完整报文。
3. 按设备协议使用 "/" 分隔解析报文。
4. 仅对 LSMTPD 生产数据报文执行业务上传；LSMTAL 报警报文只展示和归档。
5. 根据报文中的设备编码 + 产线编码查询 Oracle 当前工单 MO_ID / MO_CODE。
6. 生成 MES 要求的 JSON 文件，并以 multipart/form-data 上传到 MES API。
7. 将运行日志、原始报文、上传 JSON、报警和失败消息按天写入 logs/yyyyMMdd/，便于追溯和补偿。

资源生命周期：
- 点击 GUI “启动”或命令行启动服务时创建一个 Oracle 单连接和 MES HTTP Session。
- 每条业务消息进入 Oracle 查询前先拿全局锁，同一时间只允许一个 SQL 访问 Oracle。
- 点击 GUI “停止”或进程收到停止信号时关闭 TCP 服务、线程池、HTTP Session 和 Oracle 单连接。
"""

import argparse
import json
import logging
import os
import queue
import re
import signal
import socket
import sys
import threading
import time
import uuid
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from datetime import datetime
from pathlib import Path

import oracledb
import requests

try:
    from bson.binary import Binary
    from pymongo import MongoClient
except ImportError:
    Binary = None
    MongoClient = None


STX = b"\x02"
ETX = b"\x03"
CODE_PATTERN = re.compile(r"^[A-Za-z0-9_-]+$")
LOG_CATEGORIES = ("server", "received", "alarms", "payloads", "failed")
ATTACHMENT_NAME = "baiguansgen.txt"
ATTACHMENT_TEST_TEXT = "gospower-bgs"
# Oracle 只允许单连接复用；一次查询最多尝试 3 次，仍失败则交给消息失败落盘逻辑处理。
ORACLE_RECONNECT_ATTEMPTS = 3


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
    """根据产线 PL_CODE 未查询到当前启用工单时抛出。"""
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
    def __init__(
        self,
        log_queue,
        min_level=logging.INFO,
        first_line_only=False,
        exclude_patterns=None,
        pretty=False,
        include_traceback=False,
    ):
        super().__init__(min_level)
        self.log_queue = log_queue
        self.first_line_only = first_line_only
        self.exclude_patterns = tuple(exclude_patterns or ())
        self.pretty = pretty
        self.include_traceback = include_traceback

    def emit(self, record):
        try:
            formatted = self.format(record)
            if any(pattern in formatted for pattern in self.exclude_patterns):
                return
            message = (
                format_gui_log_record(record, self.include_traceback)
                if self.pretty
                else formatted
            )
            if self.first_line_only:
                message = message.splitlines()[0]
            self.log_queue.put(message)
        except Exception:
            pass


def split_log_key_values(message):
    """把 `event key=value key=value` 日志拆成事件名和字段列表，便于 GUI 分行展示。"""
    matches = list(re.finditer(r"([A-Za-z_][A-Za-z0-9_]*)=", message))
    if not matches:
        return message.strip(), []

    event = message[:matches[0].start()].strip(" ：:")
    fields = []
    for index, match in enumerate(matches):
        start = match.end()
        end = matches[index + 1].start() if index + 1 < len(matches) else len(message)
        fields.append((match.group(1), message[start:end].strip()))
    return event or "log", fields


def format_gui_log_record(record, include_traceback=False):
    """把日志记录格式化为适合 GUI 阅读的多行块。

    文件日志仍使用原始 formatter；该函数只影响 GUI 展示。
    """
    event, fields = split_log_key_values(record.getMessage())
    created = datetime.fromtimestamp(record.created).strftime("%Y-%m-%d %H:%M:%S")
    lines = [
        f"{created} | {record.levelname:<7} | {record.threadName}",
        f"  event: {event}",
    ]
    for key, value in fields:
        lines.append(f"  {key}: {value}")
    if include_traceback and record.exc_info:
        traceback_text = logging.Formatter().formatException(record.exc_info)
        lines.append("  traceback:")
        lines.extend(f"    {line}" for line in traceback_text.splitlines())
    return "\n".join(lines)


class DailyFolderFileHandler(logging.Handler):
    """Write server logs into logs/YYYYMMDD/server/server.log.
    """
    def __init__(self, logs_root, encoding="utf-8"):
        super().__init__(logging.INFO)
        self.logs_root = Path(logs_root)
        self.encoding = encoding
        self.current_day = None
        self.stream = None

    def emit(self, record):
        try:
            self.ensure_stream()
            self.stream.write(self.format(record) + "\n")
            self.stream.flush()
        except Exception:
            self.handleError(record)

    def ensure_stream(self):
        day = datetime.now().strftime("%Y%m%d")
        if self.stream and self.current_day == day:
            return
        self.close_stream()
        log_dir = self.logs_root / day / "server"
        log_dir.mkdir(parents=True, exist_ok=True)
        self.stream = open(log_dir / "server.log", "a", encoding=self.encoding)
        self.current_day = day

    def close_stream(self):
        if self.stream:
            self.stream.close()
            self.stream = None

    def close(self):
        self.close_stream()
        super().close()


def load_config(path):
    """读取配置并准备运行目录。

    配置文件使用 JSON，是为了方便现场维护和打包后直接修改。
    config.json 只保留程序实际读取的配置项；配置说明单独维护在
    CONFIG说明.md，避免配置文件可读性下降。
    """
    with open(path, "r", encoding="utf-8") as f:
        config = json.load(f)

    normalize_runtime_paths(config, Path(path).resolve().parent)
    ensure_runtime_directories(config)

    return config


def normalize_runtime_paths(config, base_dir):
    """把配置中的运行路径统一转换为绝对路径，避免后台线程工作目录变化导致落盘位置漂移。"""
    for key in ("logs_dir", "outbox_dir"):
        configured = Path(config["paths"][key])
        if not configured.is_absolute():
            configured = base_dir / configured
        config["paths"][key] = str(configured)


def ensure_runtime_directories(config):
    """Create all runtime directories needed by the current process day."""
    logs_root = Path(config["paths"]["logs_dir"])
    outbox_dir = Path(config["paths"]["outbox_dir"])
    logs_root.mkdir(parents=True, exist_ok=True)
    outbox_dir.mkdir(parents=True, exist_ok=True)

    # 启动时预创建当天所有归档目录，避免第一条业务消息到达时才发现目录缺失。
    # 跨天运行时，DailyFolderFileHandler 和 MessageProcessor.day_dir() 还会按当天日期再次兜底创建。
    day_root = logs_root / datetime.now().strftime("%Y%m%d")
    for category in LOG_CATEGORIES:
        (day_root / category).mkdir(parents=True, exist_ok=True)


def setup_logging(logs_dir, extra_handlers=None):
    """初始化日志系统。

    日志策略：
    - 文件日志写入 logs/server.log，并按自然日滚动。
    - 保留 30 天日志，避免长期运行后磁盘无限增长。
    - GUI 模式下额外增加 QueueLogHandler，把日志同步到界面。
    - 每次启动前关闭旧 handler，避免 GUI 多次启动/停止后文件句柄泄漏。
    """
    logger = logging.getLogger()
    logger.setLevel(logging.INFO)

    for handler in logger.handlers[:]:
        logger.removeHandler(handler)
        handler.close()

    formatter = logging.Formatter(
        "%(asctime)s [%(levelname)s] [%(threadName)s] %(message)s"
    )

    file_handler = DailyFolderFileHandler(logs_dir, encoding="utf-8")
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


def is_valid_code(value):
    return bool(value) and "\ufffd" not in value and bool(CODE_PATTERN.fullmatch(value))


def compact_sql(sql):
    return " ".join(str(sql).split())


def safe_filename_part(value, default="upload.json"):
    """Return a string that is safe to use as one Windows filename segment."""
    cleaned = re.sub(r'[<>:"/\\|?*\x00-\x1f]', "_", str(value or "").strip())
    cleaned = cleaned.strip(" .")
    return cleaned or default


def require_fields(parts, count):
    """校验报文字段数量，避免后续按下标读取时产生隐蔽错误。"""
    if len(parts) < count:
        raise MessageParseError(f"字段数量不足，期望至少 {count} 个，实际 {len(parts)} 个")


def to_number(value, default=0):
    if value is None or value == "":
        return default
    try:
        number = float(value)
    except (TypeError, ValueError):
        return default
    if number.is_integer():
        return int(number)
    return number


def get_message_type(raw_text):
    """Return the device message type without doing full business parsing."""
    text = raw_text.strip("\x02\x03\r\n")
    if not text:
        return ""
    return text.split("/", 1)[0].strip()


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
    - parts[3]：产线编码，用作查询工单 SQL 的 PL_CODE 参数
    - parts[4]：程序名称，暂用于 recipeName/productId
    - parts[5]：设备发生时间
    - parts[6]：大板条码，当前不映射，仅保留字段位置

    注意：完整映射关系确认后，主要修改本函数和 build_payload()。
    """
    text = raw_text.strip("\x02\x03\r\n")
    # 抓包日志可能在每个 "/" 后追加换行；strip 单个字段可去除这些噪声。
    # 这里不能过滤空字符串，因为协议中的空字段本身有位置含义。
    parts = [part.strip() for part in text.split("/")]
    require_fields(parts, 19)

    if parts[0] != "LSMTPD":
        raise MessageParseError(f"不支持的消息类型：{parts[0]}")

    device_code = parts[2]
    line_code = parts[3]
    if not is_valid_code(device_code):
        fallback_dev_code = config["payload"].get("devCode", "TEST00000000")
        logging.warning(
            "设备编码字段异常，使用配置兜底 devCode：raw=%r fallback=%s",
            device_code,
            fallback_dev_code,
        )
        device_code = fallback_dev_code
    if not is_valid_code(line_code):
        raise MessageParseError(f"产线编码字段异常：{line_code!r}")

    recipe_name = parts[4]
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

    parsed = {
        "message_type": parts[0],
        "message_seq": parts[1],
        "device_code": device_code,
        "line_code": line_code,
        "track_id": device_code,
        "stage_id": line_code,
        "pl_code": line_code,
        "recipe_name": recipe_name,
        "product_id": str(worked_array),
        "device_time": end_time,
        "total_panel_qty": to_int(parts[7]),
        "oee": {
            "runTime": to_int(parts[11]),
            "stopTime": 0,
            "waitTime": to_int(parts[13]),
            # "otherTime": to_int(parts[9]),
            "otherTime": 0,
            # "totalRunTime": to_int(parts[8]),
            # "totalStopTime": to_int(parts[12]),
            # "totalWaitTime": to_int(parts[10]),
            "totalRunTime": 0,
            "totalStopTime": 0,
            "totalWaitTime": 0,
            "totalOtherTime": 0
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


def format_pos_loc(sub_id, slot):
    prefix_map = {"1": "F", "2": "R"}
    return f"{prefix_map.get(sub_id, '')}{slot}"


def format_sub_id(sub_id):
    """Map equipment feeder side code to MES subId."""
    sub_id_map = {"1": "F", "2": "R"}
    return sub_id_map.get(sub_id, sub_id)


class FeederLossCounter:
    """线程安全的飞达抛料计数器。

    设备报文里的 PickError 是设备侧累计抛料数，不适合直接作为本次 lossQty。
    程序按“设备 + 产线 + 工单 + 飞达位置 + 物料 + Feeder名称”分别记录上一条设备累计值：
    - lossQty = 当前设备累计抛料数 - 上一次设备累计抛料数
    - totalLossQty = 程序把每次 lossQty 累加后的上传累计抛料数

    第一条没有上一条可对比，lossQty 按 0 处理，只记录设备当前累计值作为基准。
    如果设备累计值变小，说明设备计数可能清零或回绕，本次差值按当前设备累计值处理。
    """

    def __init__(self):
        self.lock = threading.Lock()
        self.counters = {}

    def next_loss(self, parsed, mo_id, sub_id, slot, feeder_name, part_no, device_total_loss_qty):
        counter_key = (
            parsed.get("device_code", ""),
            parsed.get("pl_code", ""),
            mo_id,
            sub_id,
            slot,
            feeder_name,
            part_no,
        )
        with self.lock:
            current = self.counters.setdefault(
                counter_key,
                {
                    "previous_device_total_loss_qty": None,
                    "uploaded_total_loss_qty": 0,
                },
            )
            previous = current["previous_device_total_loss_qty"]
            if previous is None:
                loss_qty = 0
            elif device_total_loss_qty >= previous:
                loss_qty = device_total_loss_qty - previous
            else:
                loss_qty = device_total_loss_qty
                logging.warning(
                    "设备抛料累计值变小，按设备计数清零处理：device=%s pl_code=%s mo_id=%s sub_id=%s slot=%s partNo=%s previous=%s current=%s lossQty=%s",
                    parsed.get("device_code", ""),
                    parsed.get("pl_code", ""),
                    mo_id,
                    sub_id,
                    slot,
                    part_no,
                    previous,
                    device_total_loss_qty,
                    loss_qty,
                )

            current["previous_device_total_loss_qty"] = device_total_loss_qty
            current["uploaded_total_loss_qty"] += loss_qty
            return loss_qty, current["uploaded_total_loss_qty"]


def build_feeders(parsed, material_usage, dev_time="", feeder_loss_counter=None, mo_id=""):
    """构造 MES body.feeders。

    Feeder 数据按设备重复区解析，serailNo 使用设备上传的 Feeder Name。
    mountQty 不从设备报文直接取，而是按 partNo 匹配 Oracle 工单物料用量 DOSAGE。
    """
    feeders = []
    for row in parsed["feeder_rows"]:
        sub_id, slot, name, part_no = row[0], row[1], row[2], row[3]
        pickup, place, pick_error = row[4], row[5], row[6]
        device_total_loss_qty = to_int(pick_error)
        if feeder_loss_counter is None:
            loss_qty = 0
            upload_total_loss_qty = 0
        else:
            loss_qty, upload_total_loss_qty = feeder_loss_counter.next_loss(
                parsed,
                mo_id,
                sub_id,
                slot,
                name,
                part_no,
                device_total_loss_qty,
            )
        mount_qty = material_usage.get(part_no, 0)
        if part_no and part_no not in material_usage:
            logging.warning("物料用量未查询到，partNo=%s mountQty=0", part_no)
        feeders.append({
            "subId": format_sub_id(sub_id),
            "posLoc": format_pos_loc(sub_id, slot),
            "partNo": part_no,
            "serailNo": name,
            "devSeq": "",
            "mountQty": mount_qty,
            "lossQty": loss_qty,
            "takeUpMissQty": 0,
            "chipRcgMissQty": 0,
            "otherLossQty": 0,
            # "totalMountQty": to_int(pickup),
            "totalMountQty": 0,
            # 设备侧 PickError 是累计值；上传 MES 使用程序根据差值重新累计后的 totalLossQty。
            "totalLossQty": upload_total_loss_qty,
            "totalTakeUpMissQty": 0,
            "totalChipRcgMissQty": 0,
            "totalOtherLossQty": 0,
            "devTime": dev_time,
            # "operateType": place
            "operateType": ""
        })
    return feeders


class ProductionCounter:
    """线程安全的生产计数器。

    不再使用设备上报的 WorkedArray 作为 MES 的 totalPanelQty / totalPcbQty。
    程序按“设备编码 + 产线编码 + 工单 MO”分别计数，避免多设备、多产线之间串数。
    计数保存在内存中，程序重启后会重新开始计数。
    """

    def __init__(self):
        self.lock = threading.Lock()
        self.counters = {}

    def next_quantities(self, parsed, mo_id, normal_panel_qty, normal_pcb_qty):
        counter_key = (
            parsed.get("device_code", ""),
            parsed.get("pl_code", ""),
            mo_id,
        )
        with self.lock:
            current = self.counters.setdefault(
                counter_key,
                {"message_count": 0, "total_panel_qty": 0, "total_pcb_qty": 0},
            )
            # 从0开始计数
            # if current["message_count"] == 0:
            #     panel_qty = 0
            #     pcb_qty = 0
            # else:
            #     panel_qty = normal_panel_qty
            #     pcb_qty = normal_pcb_qty
            panel_qty = normal_panel_qty
            pcb_qty = normal_pcb_qty
            current["message_count"] += 1
            current["total_panel_qty"] += normal_panel_qty
            current["total_pcb_qty"] += normal_pcb_qty
            return (
                panel_qty,
                pcb_qty,
                current["total_panel_qty"],
                current["total_pcb_qty"],
            )


def build_payload(
    parsed,
    mo_id,
    mo_code,
    config,
    material_usage=None,
    production_quantities=None,
    feeder_loss_counter=None,
):
    """构造 MES 上传 JSON。"""
    payload_config = config["payload"]
    attachment_config = config.get("attachment", {})
    material_usage = material_usage or {}
    send_time = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    if production_quantities is None:
        panel_qty = 1
        pcb_qty = parsed["array_count"] if parsed["array_count"] > 0 else 1
        total_panel_qty = panel_qty
        total_pcb_qty = pcb_qty
    else:
        panel_qty, pcb_qty, total_panel_qty, total_pcb_qty = production_quantities

    return {
        "_id": uuid.uuid4().hex,
        "type": payload_config["type"],
        "partnerCode": payload_config["partnerCode"],
        "devCode": parsed["device_code"],
        "time": parsed["start_time"],
        "body": {
            "subType": payload_config.get("subType", "std"),
            "moId": mo_id,
            "moCode": mo_code,
            # "recipeName":  parsed["recipe_name"],
            "recipeName": "IT自研标识-" + str(parsed.get("recipe_name", "")),  # 增加标识
            # "productId": parsed["product_id"],
            "productId": "",
            "trackId": "1",
            "stageId": "1",
            "deviceTime": parsed["device_time"],
            "oee": parsed["oee"],
            "prodQty": {
                "panelQty": panel_qty,
                "pcbQty": pcb_qty,
                # "firstTrackPanelQty": panel_qty,
                "firstTrackPanelQty": 0,
                # "firstTrackPcbQty": pcb_qty,
                "firstTrackPcbQty": 0,
                "secondTrackPanelQty": 0,
                "secondTrackPcbQty": 0,
                "totalPanelQty": total_panel_qty,
                "totalPcbQty": total_pcb_qty,
                # "totalFirstTrackPanelQty": total_panel_qty,
                "totalFirstTrackPanelQty": 0,
                # "totalFirstTrackPcbQty": total_pcb_qty,
                "totalFirstTrackPcbQty": 0,
                "totalSecondTrackPanelQty": 0,
                "totalSecondTrackPcbQty": 0
                ,"extendData": "信息技术部自研测试标识"
            },
            "feeders": build_feeders(
                parsed,
                material_usage,
                send_time,
                feeder_loss_counter=feeder_loss_counter,
                mo_id=mo_id,
            ),
            "nozzles": [],
            "events": [{"it自研": "测试标识"}]
            # "events": []
        },
        "atts": [
            {
                "name": attachment_config.get("name", ATTACHMENT_NAME),
                "_id": uuid.uuid4().hex
            }
        ],
        "deviceType": payload_config["deviceType"]
    }


def build_attachment_bytes(config):
    """Build the binary attachment content that must be stored in MongoDB."""
    attachment_config = config.get("attachment", {})
    content_text = attachment_config.get("content_text", ATTACHMENT_TEST_TEXT)
    encoding = attachment_config.get("encoding", "utf-8")
    return str(content_text).encode(encoding)


class MoRepository:
    """Oracle 工单和物料用量查询仓储。

    设计目标：
    - 服务启动时只创建一个 Oracle 连接，不使用连接池。
    - 所有 Oracle SQL 都必须先获得 oracle_query_lock，保证同一时间只有一个线程访问 Oracle。
    - 工单信息和物料用量仍然使用内存缓存，缓存命中时不访问 Oracle。
    - 服务停止时关闭这个唯一的 Oracle 连接，释放数据库资源。
    """
    def __init__(self, config):
        db = config["database"]
        dsn = oracledb.makedsn(
            db["host"], int(db["port"]), service_name=db["service_name"]
        )
        self.query_sql = db["query_mo_sql"]
        self.query_material_usage_sql = db["query_material_usage_sql"]
        self.mo_cache_ttl = int(db.get("mo_cache_ttl_seconds", 60))
        self.mo_cache = {}
        self.material_usage_cache = {}
        self.mo_cache_lock = threading.Lock()
        self.material_usage_lock = threading.Lock()
        # Oracle 只允许一个连接、一次一个 SQL。
        # 业务线程可以并发处理消息，但进入 Oracle 查询前必须先拿到这把锁，
        # 避免多个线程同时占用数据库连接，现场只保留一个 Oracle 会话。
        self.oracle_query_lock = threading.Lock()
        self.mo_key_locks = {}
        self.material_key_locks = {}
        self.closed = False
        self.oracle_connect_kwargs = {
            "user": db["user"],
            "password": db["password"],
            "dsn": dsn,
            "tcp_connect_timeout": float(db.get("tcp_connect_timeout_seconds", 5)),
        }
        self.oracle_conn = self.create_oracle_connection()
        logging.info(
            "Oracle 单连接已创建：%s:%s/%s",
            db["host"],
            db["port"],
            db["service_name"],
        )

    def close(self):
        if self.closed:
            return
        try:
            self.closed = True
            with self.oracle_query_lock:
                self.close_oracle_connection_safely()
            logging.info("Oracle 单连接已关闭")
        except Exception:
            logging.exception("Oracle 单连接关闭失败")
        finally:
            with self.mo_cache_lock:
                self.mo_cache.clear()
                self.mo_key_locks.clear()
            with self.material_usage_lock:
                self.material_usage_cache.clear()
                self.material_key_locks.clear()

    def create_oracle_connection(self):
        # 统一从这里创建 Oracle 连接，保证程序运行期只维护 self.oracle_conn 这一条连接引用。
        return oracledb.connect(**self.oracle_connect_kwargs)

    def close_oracle_connection_safely(self):
        # 关闭旧连接时只记录异常，不再二次创建连接；避免关闭阶段引入新的数据库会话。
        if self.oracle_conn is None:
            return
        try:
            self.oracle_conn.close()
        except Exception:
            logging.warning("Oracle 单连接关闭时出现异常，已忽略并继续释放本地引用", exc_info=True)
        finally:
            self.oracle_conn = None

    def run_oracle_query(self, operation_name, action):
        # 所有 Oracle SQL 必须通过本方法执行：
        # 1. 全局串行化，确保同一时间只有一个线程使用单连接。
        # 2. 查询前先 ping，发现断线后最多重连 3 次。
        # 3. 3 次仍失败则抛出异常，由上层消息处理逻辑写入 failed 目录。
        last_error = None
        with self.oracle_query_lock:
            for attempt in range(1, ORACLE_RECONNECT_ATTEMPTS + 1):
                try:
                    logging.info(
                        "Oracle 查询准备：operation=%s attempt=%s/%s",
                        operation_name,
                        attempt,
                        ORACLE_RECONNECT_ATTEMPTS,
                    )
                    if self.oracle_conn is None:
                        logging.warning("Oracle 单连接为空，准备重新创建：operation=%s", operation_name)
                        self.oracle_conn = self.create_oracle_connection()
                    self.oracle_conn.ping()
                    return action(self.oracle_conn)
                except MoNotFoundError:
                    # 未查询到工单属于业务失败，不是连接异常，不能重连浪费数据库资源。
                    raise
                except Exception as exc:
                    last_error = exc
                    logging.exception(
                        "Oracle 查询或连接异常：operation=%s attempt=%s/%s error=%s",
                        operation_name,
                        attempt,
                        ORACLE_RECONNECT_ATTEMPTS,
                        exc,
                    )
                    self.close_oracle_connection_safely()
                    if attempt >= ORACLE_RECONNECT_ATTEMPTS:
                        break
                    time.sleep(0.5)
                    try:
                        self.oracle_conn = self.create_oracle_connection()
                        logging.info(
                            "Oracle 单连接重连成功：operation=%s next_attempt=%s/%s",
                            operation_name,
                            attempt + 1,
                            ORACLE_RECONNECT_ATTEMPTS,
                        )
                    except Exception as reconnect_exc:
                        last_error = reconnect_exc
                        logging.exception(
                            "Oracle 单连接重连失败：operation=%s next_attempt=%s/%s error=%s",
                            operation_name,
                            attempt + 1,
                            ORACLE_RECONNECT_ATTEMPTS,
                            reconnect_exc,
                        )
                        self.close_oracle_connection_safely()
                        time.sleep(0.5)
            raise last_error

    def get_active_mo(self, pl_code, device_code=""):
        if self.closed:
            raise RuntimeError("Oracle single connection is closed")
        # 工单缓存必须同时包含设备编码和产线编码，避免两台设备同属一条产线时误用彼此工单。
        cache_key = (device_code or "", pl_code or "")
        if self.mo_cache_ttl <= 0:
            logging.info(
                "MO cache disabled, query Oracle directly: device=%s pl_code=%s",
                cache_key[0],
                cache_key[1],
            )
            return self.query_active_mo(pl_code)

        now = time.time()
        cached = self.get_cached_mo(cache_key, now)
        if cached:
            logging.info(
                "MO cache hit: device=%s pl_code=%s mo_id=%s mo_code=%s",
                cache_key[0],
                cache_key[1],
                cached[0],
                cached[1],
            )
            return cached

        key_lock = self.get_cache_key_lock(cache_key)
        with key_lock:
            now = time.time()
            cached = self.get_cached_mo(cache_key, now)
            if cached:
                logging.info(
                    "MO cache hit after lock: device=%s pl_code=%s mo_id=%s mo_code=%s",
                    cache_key[0],
                    cache_key[1],
                    cached[0],
                    cached[1],
                )
                return cached

            logging.info(
                "MO cache miss, query Oracle: device=%s pl_code=%s",
                cache_key[0],
                cache_key[1],
            )
            mo_id, mo_code = self.query_active_mo(pl_code)
            expires_at = now + self.mo_cache_ttl
            with self.mo_cache_lock:
                self.mo_cache[cache_key] = {
                    "mo_id": mo_id,
                    "mo_code": mo_code,
                    "expires_at": expires_at,
                }
            logging.info(
                "MO cache refreshed: device=%s pl_code=%s mo_id=%s mo_code=%s ttl=%ss",
                cache_key[0],
                cache_key[1],
                mo_id,
                mo_code,
                self.mo_cache_ttl,
            )
            return mo_id, mo_code

    def get_cached_mo(self, cache_key, now):
        with self.mo_cache_lock:
            cached = self.mo_cache.get(cache_key)
            if not cached or cached["expires_at"] <= now:
                return None
            return cached["mo_id"], cached["mo_code"]

    def get_mo_cache_snapshot(self):
        now = time.time()
        rows = []
        with self.mo_cache_lock:
            for (device_code, pl_code), cached in self.mo_cache.items():
                expires_in = max(0, int(cached["expires_at"] - now))
                rows.append({
                    "device_code": device_code,
                    "pl_code": pl_code,
                    "mo_id": cached["mo_id"],
                    "mo_code": cached["mo_code"],
                    "expires_in": expires_in,
                })
        rows.sort(key=lambda row: (row["device_code"], row["pl_code"]))
        return rows

    def get_cache_key_lock(self, cache_key):
        with self.mo_cache_lock:
            lock = self.mo_key_locks.get(cache_key)
            if lock is None:
                lock = threading.Lock()
                self.mo_key_locks[cache_key] = lock
            return lock

    def query_active_mo(self, pl_code):
        # 使用启动时创建的 Oracle 单连接；所有查询都通过 oracle_query_lock 串行执行。
        logging.info(
            "Execute MO SQL: sql=\"%s\" params=%s",
            compact_sql(self.query_sql),
            {"pl_code": pl_code},
        )
        def do_query(conn):
            logging.info("Oracle 串行查询开始：active_mo pl_code=%s", pl_code)
            with conn.cursor() as cursor:
                cursor.execute(self.query_sql, {"pl_code": pl_code})
                row = cursor.fetchone()
            if not row:
                logging.warning(
                    "MO SQL returned no rows: pl_code=%s sql=\"%s\"",
                    pl_code,
                    compact_sql(self.query_sql),
                )
                raise MoNotFoundError(f"PL_CODE={pl_code} 未查询到 MO_ID/MO_CODE")
            logging.info(
                "MO SQL success: pl_code=%s mo_id=%s mo_code=%s",
                pl_code,
                row[0],
                row[1],
            )
            return str(row[0]), str(row[1])

        return self.run_oracle_query("active_mo", do_query)

    def get_material_usage(self, mo_id):
        if self.closed:
            raise RuntimeError("Oracle single connection is closed")
        with self.material_usage_lock:
            cached = self.material_usage_cache.get(mo_id)
            if cached is not None:
                logging.info("Material usage cache hit: mo_id=%s material_count=%s", mo_id, len(cached))
                return cached
            # 物料用量以 mo_id 为唯一缓存键；同一工单物料用量不随设备报文变化，直到工单切换才重新查询。
            lock = self.material_key_locks.get(mo_id)
            if lock is None:
                lock = threading.Lock()
                self.material_key_locks[mo_id] = lock

        with lock:
            with self.material_usage_lock:
                cached = self.material_usage_cache.get(mo_id)
                if cached is not None:
                    return cached

            usage = self.query_material_usage(mo_id)
            with self.material_usage_lock:
                self.material_usage_cache[mo_id] = usage
            logging.info("Material usage cache refreshed: mo_id=%s material_count=%s", mo_id, len(usage))
            return usage

    def query_material_usage(self, mo_id):
        logging.info(
            "执行物料用量查询 SQL：sql=\"%s\" params=%s",
            compact_sql(self.query_material_usage_sql),
            {"mo_id": mo_id},
        )
        def do_query(conn):
            usage = {}
            logging.info("Oracle 串行查询开始：material_usage mo_id=%s", mo_id)
            with conn.cursor() as cursor:
                cursor.execute(self.query_material_usage_sql, {"mo_id": mo_id})
                for mtrl_code, dosage in cursor:
                    if mtrl_code:
                        usage[str(mtrl_code)] = to_number(dosage)
            return usage

        usage = self.run_oracle_query("material_usage", do_query)
        if usage:
            sample_items = list(usage.items())[:10]
            logging.info(
                "物料用量查询成功：mo_id=%s material_count=%s sample=%s",
                mo_id,
                len(usage),
                sample_items,
            )
        else:
            logging.warning(
                "物料用量查询无结果：mo_id=%s sql=\"%s\"",
                mo_id,
                compact_sql(self.query_material_usage_sql),
            )
        return usage


class MongoAttachmentRepository:
    """Write MES attachment BLOBs to MongoDB.

    MES payload only carries attachment references in `atts`:
    `{"_id": "...", "name": "..."}`. The actual binary content is stored in
    MongoDB collection `iot.PGPG.atts` with fields `_id`, `time`, and `data`.
    """

    def __init__(self, config):
        mongo_config = config.get("mongodb", {})
        self.enabled = bool(mongo_config.get("enabled", True))
        self.closed = False
        self.client = None
        self.collection = None
        if not self.enabled:
            logging.warning("MongoDB attachment upload is disabled by config.")
            return
        if MongoClient is None or Binary is None:
            raise RuntimeError(
                "MongoDB attachment upload requires pymongo. Install with: python -m pip install pymongo"
            )

        host = mongo_config.get("host", "192.168.88.22")
        port = int(mongo_config.get("port", 27027))
        database = mongo_config.get("database", "iot")
        auth_database = mongo_config.get("auth_database", database)
        collection = mongo_config.get("collection", "PGPG.atts")
        self.collection_name = f"{database}.{collection}"
        self.client = MongoClient(
            host=host,
            port=port,
            username=mongo_config.get("user", "iot"),
            password=mongo_config.get("password", ""),
            authSource=auth_database,
            minPoolSize=int(mongo_config.get("min_pool_size", 1)),
            maxPoolSize=int(mongo_config.get("max_pool_size", 5)),
            serverSelectionTimeoutMS=int(mongo_config.get("server_selection_timeout_ms", 5000)),
            connectTimeoutMS=int(mongo_config.get("connect_timeout_ms", 5000)),
            socketTimeoutMS=int(mongo_config.get("socket_timeout_ms", 15000)),
        )
        self.client.admin.command("ping")
        self.collection = self.client[database][collection]
        logging.info(
            "MongoDB attachment client ready: host=%s port=%s auth_db=%s collection=%s",
            host,
            port,
            auth_database,
            self.collection_name,
        )

    def insert_payload_attachments(self, payload, attachment_bytes, message_id=None, attempt=None):
        """Insert all attachment blobs referenced by the current payload."""
        if not self.enabled:
            return
        if self.closed:
            raise RuntimeError("MongoDB attachment client is closed")
        for att in payload.get("atts", []):
            att_id = att.get("_id")
            if not att_id:
                raise ValueError("payload atts item is missing _id")
            document = {
                "_id": att_id,
                "time": datetime.now().strftime("%Y-%m-%d %H:%M:%S.%f")[:-3],
                "data": Binary(attachment_bytes),
            }
            self.collection.insert_one(document)
            logging.info(
                "MongoDB attachment inserted: message_id=%s attempt=%s payload_id=%s att_id=%s att_name=%s collection=%s bytes=%s",
                message_id,
                attempt,
                payload.get("_id"),
                att_id,
                att.get("name", ""),
                self.collection_name,
                len(attachment_bytes),
            )

    def close(self):
        if self.closed:
            return
        if self.client is not None:
            self.client.close()
            logging.info("MongoDB attachment client closed.")
        self.closed = True


class MesUploader:
    """MES 文件上传客户端。

    MES 接口要求 multipart/form-data 上传文件，因此程序先把 payload
    写为 JSON 文件，再以配置中的 file_field 作为表单字段名上传。

    使用 requests.Session 是为了复用 HTTP 连接，降低 1 秒 1 条甚至更高
    频率下的 TCP 建连开销。
    """
    def __init__(self, config, attachment_repo=None):
        self.config = config["mes"]
        self.attachment_bytes = build_attachment_bytes(config)
        self.attachment_repo = attachment_repo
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

    def upload(
        self,
        payload,
        file_path,
        rewrite_upload_file=None,
        message_id=None,
        on_payload_rewrite=None,
    ):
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
                    old_att_ids = [att.get("_id", "") for att in payload.get("atts", [])]
                    # MES 后端以 _id 做唯一键；重试复用旧 _id 可能触发 Mongo duplicate key。
                    # 因此每次重试都刷新 payload _id 和附件 _id，并重写临时上传文件和审计 payload 文件。
                    payload["_id"] = uuid.uuid4().hex
                    for att in payload.get("atts", []):
                        att["_id"] = uuid.uuid4().hex
                    if rewrite_upload_file:
                        rewrite_upload_file(payload, file_path)
                    if on_payload_rewrite:
                        on_payload_rewrite(payload, attempt)
                    logging.info(
                        "MES 重试前已刷新 payload_id/att_ids，attempt=%s old_id=%s new_id=%s old_att_ids=%s new_att_ids=%s",
                        attempt,
                        old_id,
                        payload["_id"],
                        old_att_ids,
                        [att.get("_id", "") for att in payload.get("atts", [])],
                    )
                attempt_ids.append(payload.get("_id", ""))

                logging.info(
                    "MES upload attempt start: message_id=%s attempt=%s/%s payload_id=%s url=%s file_field=%s upload_filename=%s upload_file=%s",
                    message_id,
                    attempt,
                    attempts,
                    payload.get("_id"),
                    self.config["url"],
                    self.config["file_field"],
                    self.config["upload_filename"],
                    file_path,
                )
                if self.attachment_repo is not None:
                    self.attachment_repo.insert_payload_attachments(
                        payload,
                        self.attachment_bytes,
                        message_id=message_id,
                        attempt=attempt,
                    )
                with open(file_path, "rb") as f:
                    files = [
                        (
                            self.config["file_field"],
                            (
                                self.config["upload_filename"],
                                f,
                                "application/octet-stream",
                            ),
                        )
                    ]
                    logging.info(
                        "MES multipart prepared: message_id=%s payload_id=%s main_file=%s attachment_refs_only=%s",
                        message_id,
                        payload.get("_id"),
                        self.config["upload_filename"],
                        payload.get("atts", []),
                    )
                    response = self.session.post(
                        self.config["url"],
                        files=files,
                        timeout=int(self.config.get("timeout_seconds", 20)),
                    )
                response_text = response.text
                logging.info(
                    "MES HTTP response received: message_id=%s attempt=%s/%s payload_id=%s http_status=%s response_text=%s",
                    message_id,
                    attempt,
                    attempts,
                    payload.get("_id"),
                    response.status_code,
                    response_text,
                )
                response.raise_for_status()
                data = response.json()
                result_code = data.get("body", {}).get("resultCode")
                if result_code == "0000":
                    logging.info(
                        "MES upload success: message_id=%s attempt=%s/%s payload_id=%s resultCode=%s",
                        message_id,
                        attempt,
                        attempts,
                        payload["_id"],
                        result_code,
                    )
                    logging.info("MES 上传成功，payload_id=%s response=%s", payload["_id"], response_text)
                    print("MES上传成功")
                    return data

                exception = data.get("body", {}).get("exception", "")
                logging.warning(
                    "MES upload failed by resultCode: message_id=%s attempt=%s/%s payload_id=%s resultCode=%s exception=%s",
                    message_id,
                    attempt,
                    attempts,
                    payload.get("_id"),
                    result_code,
                    exception,
                )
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
                logging.error(
                    "MES upload exception summary: message_id=%s attempt=%s/%s payload_id=%s error=%s",
                    message_id,
                    attempt,
                    attempts,
                    payload.get("_id"),
                    exc,
                )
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
    2. 根据产线编码作为 PL_CODE 查询工单。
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
        self.logs_root = Path(config["paths"]["logs_dir"])
        self.outbox_dir = Path(config["paths"]["outbox_dir"])
        self.production_counter = ProductionCounter()
        self.feeder_loss_counter = FeederLossCounter()

    def process(self, raw_text, peer):
        """处理一条从 TCP 长连接中拆出的完整设备消息。"""
        message_id = uuid.uuid4().hex
        payload = None
        file_path = None
        raw_path = None
        payload_audit_path = None
        payload_audit_paths = []
        try:
            logging.info("消息开始处理：message_id=%s peer=%s raw_length=%s", message_id, peer, len(raw_text))
            raw_path = self.save_received_message(message_id, raw_text, peer)
            logging.info("原始消息已保存：message_id=%s raw_path=%s", message_id, raw_path)

            message_type = get_message_type(raw_text)
            if message_type == "LSMTAL":
                # LSMTAL 是设备报警消息。当前阶段只归档和展示，不进入工单查询/MES 上传链路。
                alarm_path = self.save_alarm_message(message_id, raw_text, peer, raw_path)
                logging.warning(
                    "Device alarm message received, MES upload skipped: message_id=%s peer=%s raw_path=%s alarm_path=%s raw_preview=%r",
                    message_id,
                    peer,
                    raw_path,
                    alarm_path,
                    raw_text[:300],
                )
                return

            if message_type and message_type != "LSMTPD":
                logging.warning(
                    "Unsupported device message type: message_id=%s peer=%s message_type=%s raw_path=%s",
                    message_id,
                    peer,
                    message_type,
                    raw_path,
                )

            parsed = parse_raw_message(raw_text, self.config)
            logging.info(
                "设备消息解析完成：message_id=%s peer=%s device=%s line=%s pl_code=%s recipe=%s head_count=%s nozzle_count=%s feeder_count=%s array_count=%s worked_array=%s start_time=%s end_time=%s",
                message_id,
                peer,
                parsed["device_code"],
                parsed["line_code"],
                parsed["pl_code"],
                parsed["recipe_name"],
                len(parsed["head_rows"]),
                len(parsed["nozzle_rows"]),
                len(parsed["feeder_rows"]),
                parsed["array_count"],
                parsed["worked_array"],
                parsed["start_time"],
                parsed["end_time"],
            )
            logging.info(
                "Query active MO begin: message_id=%s device=%s pl_code=%s",
                message_id,
                parsed["device_code"],
                parsed["pl_code"],
            )
            mo_id, mo_code = self.mo_repo.get_active_mo(
                parsed["pl_code"],
                parsed["device_code"],
            )
            logging.info("工单信息已确定：message_id=%s mo_id=%s mo_code=%s", message_id, mo_id, mo_code)
            logging.info(
                "Query material usage begin: message_id=%s mo_id=%s",
                message_id,
                mo_id,
            )
            material_usage = self.mo_repo.get_material_usage(mo_id)
            logging.info("物料用量已确定：message_id=%s mo_id=%s material_count=%s", message_id, mo_id, len(material_usage))
            normal_panel_qty = 1
            normal_pcb_qty = parsed["array_count"] if parsed["array_count"] > 0 else 1
            production_quantities = self.production_counter.next_quantities(
                parsed,
                mo_id,
                normal_panel_qty,
                normal_pcb_qty,
            )
            logging.info(
                "Production totals counted by program: message_id=%s device=%s pl_code=%s mo_id=%s panelQty=%s pcbQty=%s totalPanelQty=%s totalPcbQty=%s device_worked_array=%s",
                message_id,
                parsed["device_code"],
                parsed["pl_code"],
                mo_id,
                production_quantities[0],
                production_quantities[1],
                production_quantities[2],
                production_quantities[3],
                parsed["worked_array"],
            )
            payload = build_payload(
                parsed,
                mo_id,
                mo_code,
                self.config,
                material_usage,
                production_quantities=production_quantities,
                feeder_loss_counter=self.feeder_loss_counter,
            )
            payload_audit_path = self.save_payload_message(message_id, payload)
            payload_audit_paths.append(payload_audit_path)
            logging.info(
                "上传JSON已保存：message_id=%s payload_id=%s payload_path=%s",
                message_id,
                payload["_id"],
                payload_audit_path,
            )
            file_path = self.write_upload_file(payload)
            logging.info(
                "准备上传MES：message_id=%s payload_id=%s upload_file=%s mes_url=%s",
                message_id,
                payload["_id"],
                file_path,
                self.config["mes"]["url"],
            )
            def record_retry_payload(rewritten_payload, attempt):
                retry_path = self.save_payload_message(
                    message_id,
                    rewritten_payload,
                    suffix=f"retry_{attempt}",
                )
                payload_audit_paths.append(retry_path)
                logging.info(
                    "Retry upload JSON saved: message_id=%s attempt=%s payload_id=%s payload_path=%s",
                    message_id,
                    attempt,
                    rewritten_payload.get("_id"),
                    retry_path,
                )
                return retry_path

            self.uploader.upload(
                payload,
                file_path,
                self.write_upload_file,
                message_id=message_id,
                on_payload_rewrite=record_retry_payload,
            )
            logging.info("消息处理完成：message_id=%s payload_id=%s", message_id, payload["_id"])
        except Exception as exc:
            logging.exception(
                "Message processing failed: message_id=%s peer=%s raw_path=%s payload_path=%s",
                message_id,
                peer,
                raw_path,
                payload_audit_path,
            )
            # 生产现场不能静默丢数：解析失败、查不到工单、MES 最终失败都要落盘。
            self.save_failed(raw_text, payload, exc, message_id=message_id, raw_path=raw_path, payload_path=payload_audit_paths)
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

    def day_dir(self, category):
        if category not in LOG_CATEGORIES:
            logging.warning("Unknown log category requested: %s", category)
        path = self.logs_root / datetime.now().strftime("%Y%m%d") / category
        path.mkdir(parents=True, exist_ok=True)
        return path

    def save_received_message(self, message_id, raw_text, peer):
        file_path = self.day_dir("received") / f"{message_id}_raw.json"
        content = {
            "message_id": message_id,
            "time": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
            "peer": repr(peer),
            "raw_length": len(raw_text),
            "raw_message": raw_text,
        }
        with open(file_path, "w", encoding="utf-8") as f:
            json.dump(content, f, ensure_ascii=False, indent=2)
        return str(file_path)

    def save_alarm_message(self, message_id, raw_text, peer, raw_path):
        file_path = self.day_dir("alarms") / f"{message_id}_alarm.json"
        content = {
            "message_id": message_id,
            "time": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
            "peer": repr(peer),
            "message_type": get_message_type(raw_text),
            "raw_path": str(raw_path) if raw_path else "",
            "raw_length": len(raw_text),
            "raw_message": raw_text,
            "status": "logged_only",
            "note": "LSMTAL alarm message is currently logged only; no MES upload is performed.",
        }
        with open(file_path, "w", encoding="utf-8") as f:
            json.dump(content, f, ensure_ascii=False, indent=2)
        return str(file_path)

    def save_payload_message(self, message_id, payload, suffix=None):
        payload_id = payload.get("_id", "no_payload_id")
        suffix_part = f"_{suffix}" if suffix else ""
        file_path = self.day_dir("payloads") / f"{message_id}_{payload_id}{suffix_part}.json"
        with open(file_path, "w", encoding="utf-8") as f:
            json.dump(payload, f, ensure_ascii=False, indent=2)
        return str(file_path)

    def write_upload_file(self, payload, file_path=None):
        """将 payload 写成 MES 要求上传的文件。

        文件名使用独立 UUID，避免多个线程同时上传时临时文件重名。
        payload["_id"] 在 MES 重试时可能刷新，文件路径保持不变、内容重写。
        multipart 中暴露给 MES 的文件名仍使用配置 upload_filename。
        """
        if file_path is None:
            # upload_filename 会原样传给 MES；本地临时文件名单独做安全化，避免配置误填路径分隔符。
            safe_upload_name = safe_filename_part(self.config["mes"]["upload_filename"])
            file_path = self.outbox_dir / f"upload_{uuid.uuid4().hex}_{safe_upload_name}"
        else:
            file_path = Path(file_path)
        file_path.parent.mkdir(parents=True, exist_ok=True)
        with open(file_path, "w", encoding="utf-8") as f:
            json.dump(payload, f, ensure_ascii=False, indent=2)
        return str(file_path)

    def save_failed(self, raw_text, payload, exc, message_id=None, raw_path=None, payload_path=None):
        """保存最终失败消息。

        落盘内容包括：
        - 失败时间
        - 异常文本
        - MES 响应体，如果有
        - 原始设备报文
        - 已生成的 payload，如果已生成

        这样后续可以人工排查，也可以扩展成失败补传功能。
        """
        fail_path = self.day_dir("failed") / f"{datetime.now().strftime('%H%M%S')}_{uuid.uuid4().hex}.json"
        response_body = exc.response_body if isinstance(exc, MesUploadError) else None
        attempt_ids = exc.attempt_ids if isinstance(exc, MesUploadError) else []
        if isinstance(payload_path, list):
            payload_paths = [str(path) for path in payload_path]
            first_payload_path = payload_paths[0] if payload_paths else ""
        else:
            payload_paths = [str(payload_path)] if payload_path else []
            first_payload_path = str(payload_path) if payload_path else ""
        record = {
            "message_id": message_id,
            "time": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
            "error": str(exc),
            "response": response_body,
            "upload_attempt_ids": attempt_ids,
            "raw_path": str(raw_path) if raw_path else "",
            "payload_path": first_payload_path,
            "payload_paths": payload_paths,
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
            try:
                sock.bind((host, port))
            except OSError as exc:
                raise OSError(
                    f"TCP监听失败：无法绑定 {host}:{port}。监听IP必须是本机网卡IP；"
                    f"跨电脑部署建议填写 0.0.0.0。原始错误：{exc}"
                ) from exc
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
                    raw_text, used_encoding, had_decode_error = decode_message_bytes(msg_bytes, encoding)
                    if had_decode_error:
                        logging.warning(
                            "设备报文解码失败，已使用替换字符：peer=%s encoding=%s raw_hex_prefix=%s",
                            peer,
                            used_encoding,
                            msg_bytes[:160].hex(" "),
                        )
                    elif used_encoding.lower() != encoding.lower():
                        logging.warning(
                            "设备报文使用备用编码解码：peer=%s encoding=%s raw_hex_prefix=%s",
                            peer,
                            used_encoding,
                            msg_bytes[:160].hex(" "),
                        )
                    self.submit_message(raw_text, peer)

        logging.info("客户端已断开：%s", peer)

    def submit_message(self, raw_text, peer):
        """将完整业务报文提交到线程池处理，并执行队列上限保护。"""
        if not self.pending_semaphore.acquire(blocking=False):
            exc = SubmissionQueueFull("待处理消息队列已满，当前消息未上传")
            logging.error("%s，peer=%s", exc, peer)
            message_id = uuid.uuid4().hex
            raw_path = self.processor.save_received_message(message_id, raw_text, peer)
            self.processor.save_failed(raw_text, None, exc, message_id=message_id, raw_path=raw_path)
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


def decode_message_bytes(msg_bytes, preferred_encoding):
    encodings = []
    for encoding in (preferred_encoding, "gb18030"):
        if encoding and encoding.lower() not in [item.lower() for item in encodings]:
            encodings.append(encoding)

    for encoding in encodings:
        try:
            return msg_bytes.decode(encoding), encoding, False
        except UnicodeDecodeError:
            continue

    text = msg_bytes.decode(preferred_encoding, errors="replace")
    return text, f"{preferred_encoding}(replace)", True


@contextmanager
def build_runtime(config_path, extra_log_handlers=None, config_overrides=None):
    """构建并托管服务运行时资源。

    这里是资源生命周期的统一入口：
    - 加载配置
    - 初始化日志
    - 创建 Oracle 单连接
    - 创建 MES HTTP Session
    - 创建消息处理器

    finally 中按相反顺序关闭外部资源，确保启动失败或运行异常时也能释放。
    """
    config = load_config(config_path)
    if config_overrides:
        for section, values in config_overrides.items():
            if isinstance(values, dict):
                config.setdefault(section, {}).update(values)
        normalize_runtime_paths(config, Path(config_path).resolve().parent)
        ensure_runtime_directories(config)
    setup_logging(config["paths"]["logs_dir"], extra_log_handlers)
    mo_repo = None
    attachment_repo = None
    uploader = None
    try:
        mo_repo = MoRepository(config)
        attachment_repo = MongoAttachmentRepository(config)
        uploader = MesUploader(config, attachment_repo)
        processor = MessageProcessor(config, mo_repo, uploader)
        yield config, mo_repo, processor
    finally:
        if uploader is not None:
            uploader.close()
        if attachment_repo is not None:
            attachment_repo.close()
        if mo_repo is not None:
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
        self.mo_repo = None
        self.thread = None
        self.lock = threading.Lock()

    def is_running(self):
        """判断后台服务线程是否仍在运行。"""
        return self.thread is not None and self.thread.is_alive()

    def start(self, config_path, host, port, logs_dir, log_queue, error_queue):
        """从 GUI 启动后台服务。

        host/port 来自界面输入框，会覆盖 config.json 中的默认监听地址。
        日志通过 QueueLogHandler 写回 GUI。
        """
        with self.lock:
            if self.is_running():
                return False

            log_handler = QueueLogHandler(
                log_queue,
                logging.INFO,
                pretty=True,
                include_traceback=True,
            )
            error_handler = QueueLogHandler(
                error_queue,
                logging.WARNING,
                pretty=True,
                exclude_patterns=("Device alarm message received",),
            )
            overrides = {
                "server": {"host": host, "port": int(port)},
                "paths": {"logs_dir": logs_dir},
            }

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
                with self.lock:
                    self.mo_repo = _mo_repo
                self.server = TcpMesServer(config, processor)
                self.server.serve_forever()
        except Exception as exc:
            message = f"{datetime.now():%Y-%m-%d %H:%M:%S} [ERROR] 服务启动或运行失败：{exc}"
            log_queue.put(message)
            error_queue.put(message)
            logging.exception("GUI 服务线程异常")
        finally:
            self.server = None
            with self.lock:
                self.mo_repo = None
            log_queue.put(f"{datetime.now():%Y-%m-%d %H:%M:%S} [INFO] 服务已停止")

    def stop(self):
        """响应 GUI 停止按钮。"""
        with self.lock:
            if self.server:
                self.server.stop()


    def get_mo_cache_snapshot(self):
        with self.lock:
            mo_repo = self.mo_repo
        if not mo_repo:
            return []
        return mo_repo.get_mo_cache_snapshot()


def run_gui(config_path):
    """GUI 模式入口。

    默认运行方式会进入此函数，便于最终用户直接双击 exe 使用。
    """
    ensure_tcl_tk_env()
    import tkinter as tk
    from tkinter import filedialog
    from tkinter import messagebox
    from tkinter import scrolledtext
    from tkinter import ttk

    config = load_config(config_path)
    controller = GuiServerController()
    log_queue = queue.Queue()
    error_queue = queue.Queue()

    root = tk.Tk()
    root.title("贴片机中转MES服务 V_0.1")
    root.geometry("1180x820")
    root.minsize(980, 680)

    root.columnconfigure(0, weight=1)
    root.rowconfigure(1, weight=0)
    root.rowconfigure(2, weight=1)
    root.rowconfigure(3, weight=1)

    top_frame = ttk.Frame(root, padding=10)
    top_frame.grid(row=0, column=0, sticky="ew")
    top_frame.columnconfigure(3, weight=1)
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

    ttk.Label(top_frame, text="日志路径").grid(row=1, column=0, padx=(0, 6), pady=(8, 0), sticky="w")
    logs_dir_var = tk.StringVar(value=config["paths"].get("logs_dir", "logs"))
    logs_dir_entry = ttk.Entry(top_frame, textvariable=logs_dir_var)
    logs_dir_entry.grid(row=1, column=1, columnspan=3, padx=(0, 8), pady=(8, 0), sticky="ew")
    browse_logs_button = ttk.Button(top_frame, text="选择")
    browse_logs_button.grid(row=1, column=4, padx=(0, 16), pady=(8, 0), sticky="w")

    cache_frame = ttk.LabelFrame(root, text="当前工单缓存", padding=8)
    cache_frame.grid(row=1, column=0, padx=10, pady=(0, 8), sticky="ew")
    cache_frame.columnconfigure(0, weight=1)
    cache_columns = ("device_code", "pl_code", "mo_id", "mo_code", "expires_in")
    cache_tree = ttk.Treeview(cache_frame, columns=cache_columns, show="headings", height=5)
    cache_tree.heading("device_code", text="设备编码")
    cache_tree.heading("pl_code", text="产线编码")
    cache_tree.heading("mo_id", text="MO_ID")
    cache_tree.heading("mo_code", text="工单编码")
    cache_tree.heading("expires_in", text="剩余缓存秒")
    cache_tree.column("device_code", width=150, anchor="w")
    cache_tree.column("pl_code", width=100, anchor="w")
    cache_tree.column("mo_id", width=220, anchor="w")
    cache_tree.column("mo_code", width=260, anchor="w")
    cache_tree.column("expires_in", width=100, anchor="center")
    cache_tree.grid(row=0, column=0, sticky="ew")

    log_frame = ttk.LabelFrame(root, text="日志区域", padding=8)
    log_frame.grid(row=2, column=0, padx=10, pady=(0, 8), sticky="nsew")
    log_frame.rowconfigure(1, weight=1)
    log_frame.columnconfigure(0, weight=1)
    log_toolbar = ttk.Frame(log_frame)
    log_toolbar.grid(row=0, column=0, sticky="ew", pady=(0, 4))
    log_toolbar.columnconfigure(1, weight=1)
    ttk.Label(log_toolbar, text="搜索").grid(row=0, column=0, padx=(0, 6), sticky="w")
    search_var = tk.StringVar()
    search_entry = ttk.Entry(log_toolbar, textvariable=search_var, width=34)
    search_entry.grid(row=0, column=1, padx=(0, 6), sticky="ew")
    search_button = ttk.Button(log_toolbar, text="搜索")
    search_button.grid(row=0, column=2, padx=(0, 4))
    prev_search_button = ttk.Button(log_toolbar, text="上一个")
    prev_search_button.grid(row=0, column=3, padx=(0, 4))
    next_search_button = ttk.Button(log_toolbar, text="下一个")
    next_search_button.grid(row=0, column=4, padx=(0, 4))
    clear_search_button = ttk.Button(log_toolbar, text="清除")
    clear_search_button.grid(row=0, column=5, padx=(0, 8))
    search_status_var = tk.StringVar(value="0/0")
    ttk.Label(log_toolbar, textvariable=search_status_var, width=8).grid(row=0, column=6, padx=(0, 8))
    clear_log_button = ttk.Button(log_toolbar, text="清空日志")
    clear_log_button.grid(row=0, column=7, sticky="e")
    log_text = scrolledtext.ScrolledText(
        log_frame,
        wrap="word",
        height=14,
        state="disabled",
        font=("Consolas", 9),
        foreground="#1f2937",
        background="#ffffff",
        insertbackground="#1f2937",
        selectbackground="#111827",
        selectforeground="#ffffff",
        inactiveselectbackground="#374151",
    )
    log_text.grid(row=1, column=0, sticky="nsew")

    bottom_frame = ttk.Frame(root)
    bottom_frame.grid(row=3, column=0, padx=10, pady=(0, 10), sticky="nsew")
    bottom_frame.columnconfigure(0, weight=1)
    bottom_frame.columnconfigure(1, weight=1)
    bottom_frame.rowconfigure(0, weight=1)

    error_frame = ttk.LabelFrame(bottom_frame, text="报错区域", padding=8)
    error_frame.grid(row=0, column=0, padx=(0, 5), sticky="nsew")
    error_frame.rowconfigure(1, weight=1)
    error_frame.columnconfigure(0, weight=1)
    error_toolbar = ttk.Frame(error_frame)
    error_toolbar.grid(row=0, column=0, sticky="ew", pady=(0, 4))
    error_toolbar.columnconfigure(0, weight=1)
    clear_error_button = ttk.Button(error_toolbar, text="清空报错")
    clear_error_button.grid(row=0, column=1, sticky="e")
    error_text = scrolledtext.ScrolledText(
        error_frame,
        wrap="word",
        height=8,
        state="disabled",
        font=("Consolas", 9),
        foreground="#991b1b",
        background="#fff7ed",
        insertbackground="#991b1b",
        selectbackground="#111827",
        selectforeground="#ffffff",
        inactiveselectbackground="#374151",
    )
    error_text.grid(row=1, column=0, sticky="nsew")

    alarm_frame = ttk.LabelFrame(bottom_frame, text="设备报警信息区域", padding=8)
    alarm_frame.grid(row=0, column=1, padx=(5, 0), sticky="nsew")
    alarm_frame.rowconfigure(1, weight=1)
    alarm_frame.columnconfigure(0, weight=1)
    alarm_toolbar = ttk.Frame(alarm_frame)
    alarm_toolbar.grid(row=0, column=0, sticky="ew", pady=(0, 4))
    alarm_toolbar.columnconfigure(0, weight=1)
    clear_alarm_button = ttk.Button(alarm_toolbar, text="清空报警")
    clear_alarm_button.grid(row=0, column=1, sticky="e")
    alarm_text = scrolledtext.ScrolledText(
        alarm_frame,
        wrap="word",
        height=8,
        state="disabled",
        font=("Consolas", 9),
        foreground="#92400e",
        background="#fffbeb",
        insertbackground="#92400e",
        selectbackground="#111827",
        selectforeground="#ffffff",
        inactiveselectbackground="#374151",
    )
    alarm_text.grid(row=1, column=0, sticky="nsew")

    def configure_text_tags(widget):
        """配置日志文本标签，让不同级别的日志在 GUI 中更容易扫读。"""
        widget.tag_configure("INFO", foreground="#2563eb")
        widget.tag_configure("SUCCESS", foreground="#15803d")
        widget.tag_configure("WARNING", foreground="#b45309")
        widget.tag_configure("ERROR", foreground="#dc2626")
        widget.tag_configure("ALARM", foreground="#92400e")
        widget.tag_configure("SQL", foreground="#7c3aed")
        widget.tag_configure("PATH", foreground="#0369a1")
        widget.tag_configure("DEFAULT", foreground="#1f2937")
        widget.tag_configure("SEARCH", background="#fde68a", foreground="#111827")
        widget.tag_configure("SEARCH_CURRENT", background="#f97316", foreground="#ffffff")
        # 选中文本使用 Text 内置的 sel 标签；放在最后并提高优先级，避免被 INFO/ERROR 等日志颜色覆盖。
        widget.tag_configure("sel", background="#111827", foreground="#ffffff")
        widget.tag_raise("sel")

    def classify_message(message):
        """根据日志内容返回 GUI 文本颜色标签；不改变写入文件的原始日志。"""
        if "Device alarm message received" in message or "LSMTAL" in message:
            return "ALARM"
        if "[ERROR]" in message or "| ERROR" in message or "Traceback" in message or "traceback:" in message or "Exception" in message:
            return "ERROR"
        if "[WARNING]" in message or "| WARNING" in message or "failed" in message.lower() or "失败" in message:
            return "WARNING"
        if "上传成功" in message or "upload success" in message:
            return "SUCCESS"
        if "SQL" in message or "Oracle" in message or "cache" in message:
            return "SQL"
        if "raw_path=" in message or "payload_path=" in message or "logs\\" in message:
            return "PATH"
        if "[INFO]" in message or "| INFO" in message:
            return "INFO"
        return "DEFAULT"

    def append_text(widget, message, tag=None):
        """向只读文本框追加一行内容，并按日志级别着色。"""
        widget.configure(state="normal")
        separator = "\n\n" if "\n" in message else "\n"
        widget.insert("end", message + separator, tag or classify_message(message))
        widget.see("end")
        widget.configure(state="disabled")
        if widget is log_text and search_var.get().strip():
            apply_log_search(select_last=True)

    search_state = {"matches": [], "current": -1, "keyword": ""}

    def clear_log_search():
        """清除日志区域搜索高亮。"""
        log_text.configure(state="normal")
        log_text.tag_remove("SEARCH", "1.0", "end")
        log_text.tag_remove("SEARCH_CURRENT", "1.0", "end")
        log_text.configure(state="disabled")
        search_state["matches"] = []
        search_state["current"] = -1
        search_state["keyword"] = ""
        search_status_var.set("0/0")

    def apply_log_search(select_last=False):
        """搜索当前 GUI 日志内容并高亮所有命中。"""
        keyword = search_var.get()
        clear_log_search()
        if not keyword:
            return

        log_text.configure(state="normal")
        start = "1.0"
        matches = []
        while True:
            index = log_text.search(keyword, start, stopindex="end", nocase=True)
            if not index:
                break
            end = f"{index}+{len(keyword)}c"
            matches.append((index, end))
            log_text.tag_add("SEARCH", index, end)
            start = end

        search_state["matches"] = matches
        search_state["keyword"] = keyword
        if matches:
            search_state["current"] = len(matches) - 1 if select_last else 0
            mark_current_search()
        else:
            search_status_var.set("0/0")
        log_text.configure(state="disabled")

    def mark_current_search():
        """把当前搜索命中标成更醒目的颜色，并滚动到可见位置。"""
        matches = search_state["matches"]
        current = search_state["current"]
        log_text.tag_remove("SEARCH_CURRENT", "1.0", "end")
        if not matches or current < 0:
            search_status_var.set("0/0")
            return
        start, end = matches[current]
        log_text.tag_add("SEARCH_CURRENT", start, end)
        log_text.see(start)
        search_status_var.set(f"{current + 1}/{len(matches)}")

    def move_log_search(step):
        """跳转到上一个或下一个搜索命中。"""
        if search_state["keyword"] != search_var.get():
            apply_log_search()
            return
        matches = search_state["matches"]
        if not matches:
            apply_log_search()
            return
        search_state["current"] = (search_state["current"] + step) % len(matches)
        log_text.configure(state="normal")
        mark_current_search()
        log_text.configure(state="disabled")

    def clear_text(widget):
        """清空指定日志区域。"""
        widget.configure(state="normal")
        widget.delete("1.0", "end")
        widget.configure(state="disabled")

    for text_widget in (log_text, error_text, alarm_text):
        configure_text_tags(text_widget)

    search_button.configure(command=lambda: apply_log_search())
    prev_search_button.configure(command=lambda: move_log_search(-1))
    next_search_button.configure(command=lambda: move_log_search(1))
    clear_search_button.configure(command=lambda: (search_var.set(""), clear_log_search()))
    search_entry.bind("<Return>", lambda _event: apply_log_search())
    search_entry.bind("<Escape>", lambda _event: (search_var.set(""), clear_log_search()))
    clear_log_button.configure(command=lambda: (clear_text(log_text), search_var.set(""), clear_log_search()))
    clear_error_button.configure(command=lambda: clear_text(error_text))
    clear_alarm_button.configure(command=lambda: clear_text(alarm_text))

    def validate_port(value):
        """校验监听端口输入。"""
        try:
            port = int(value)
        except ValueError:
            return None
        if 1 <= port <= 65535:
            return port
        return None

    def on_browse_logs_dir():
        """选择日志根目录；服务启动后会在此目录下创建 yyyyMMdd 分类文件夹。"""
        current = logs_dir_var.get().strip()
        initial_dir = current if current and Path(current).exists() else str(Path(config_path).resolve().parent)
        selected = filedialog.askdirectory(
            title="选择日志保存路径",
            initialdir=initial_dir,
            mustexist=False,
        )
        if selected:
            logs_dir_var.set(selected)

    def refresh_mo_cache_view():
        """刷新 GUI 中的当前工单缓存表。"""
        rows = controller.get_mo_cache_snapshot()
        cache_tree.delete(*cache_tree.get_children())
        for row in rows:
            cache_tree.insert(
                "",
                "end",
                values=(
                    row["device_code"],
                    row["pl_code"],
                    row["mo_id"],
                    row["mo_code"],
                    row["expires_in"],
                ),
            )

    def on_start():
        """启动按钮事件。"""
        host = host_var.get().strip() or "0.0.0.0"
        port = validate_port(port_var.get().strip())
        if port is None:
            messagebox.showerror("端口错误", "端口必须是 1 到 65535 的整数")
            return
        logs_dir = logs_dir_var.get().strip()
        if not logs_dir:
            messagebox.showerror("日志路径错误", "日志路径不能为空")
            return
        started = controller.start(config_path, host, port, logs_dir, log_queue, error_queue)
        if not started:
            return
        start_button.configure(state="disabled")
        stop_button.configure(state="normal")
        host_entry.configure(state="disabled")
        port_entry.configure(state="disabled")
        logs_dir_entry.configure(state="disabled")
        browse_logs_button.configure(state="disabled")
        status_var.set(f"运行中：{host}:{port}")
        append_text(log_text, f"{datetime.now():%Y-%m-%d %H:%M:%S} [INFO] 正在启动服务，日志路径：{logs_dir}")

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
                message = log_queue.get_nowait()
                append_text(log_text, message)
                if "Device alarm message received" in message or "LSMTAL" in message:
                    append_text(alarm_text, message)
            except queue.Empty:
                break
        while True:
            try:
                append_text(error_text, error_queue.get_nowait())
            except queue.Empty:
                break

        refresh_mo_cache_view()

        if not controller.is_running() and str(start_button["state"]) == "disabled":
            start_button.configure(state="normal")
            stop_button.configure(state="disabled")
            host_entry.configure(state="normal")
            port_entry.configure(state="normal")
            logs_dir_entry.configure(state="normal")
            browse_logs_button.configure(state="normal")
            if status_var.get() != "未启动":
                status_var.set("已停止")
        root.after(200, poll_queues)

    def on_close():
        """窗口关闭事件：先通知后台服务停止，再销毁窗口。"""
        controller.stop()
        root.after(300, root.destroy)

    start_button.configure(command=on_start)
    stop_button.configure(command=on_stop)
    browse_logs_button.configure(command=on_browse_logs_dir)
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
