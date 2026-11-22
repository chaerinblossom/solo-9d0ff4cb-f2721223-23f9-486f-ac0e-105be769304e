"""园区电视组播换台代理 (FastAPI).

机顶盒 (STB) API:
  POST /stbs/{sid}/select       按频道号选台 (202: 等待首包; 200: 已在收看)
  POST /stbs/{sid}/unsubscribe  退订
  GET  /stbs/{sid}/packets      读取代理转发的节目包 (读取即清空)
  GET  /stbs/{sid}/status       当前频道 / 等待中的频道 / 最近错误
  GET  /stbs                    列出全部机顶盒
  GET  /state                   代理内部状态 (调试用)

卡顿诊断 API (值班员使用, 同一时刻只允许一次):
  POST /stbs/{sid}/diagnostics/packet-trace
      复用该机顶盒当前频道的上游订阅, 追踪节目源接下来实际发出的 8 个 UDP 包;
      源端确认 8 个包全部发出后再等 1 秒, 返回每个包在代理侧的去向:
        not_arrived 到截止时仍未到代理
        evicted     已被机顶盒队列挤掉
        read        已由读包接口取走
        in_queue    仍在队列
  GET  /diagnostics/recent      最近的诊断报告
  GET  /diagnostics/{diag_id}   按 id 取单份报告

核心规则:
  - 同一频道只向上游订阅一路 (收看者与等待首包者共享)
  - 无人收看且无人等候首包时退订上游
  - 收到新频道首包才切换; 加入失败就继续收旧台
  - 等待首包时仍可改选或退订; 已取消的选台请求不因迟到的首包生效
    (每次选台/退订递增机顶盒代次 generation, 首包到达时校验)
  - 诊断只统计本次取样的包 (按源端 trace_id 匹配); 源端复位后同序号也不混算
  - 诊断期间转发与读包照常; 机顶盒换台/退订或 10 秒内未获源端确认 -> 未完成
"""

from __future__ import annotations

import asyncio
import json
import os
import time
import uuid
from contextlib import asynccontextmanager

import httpx
from fastapi import FastAPI, HTTPException
from fastapi.responses import RedirectResponse
from pydantic import BaseModel

SOURCE_URL = os.getenv("SOURCE_URL", "http://127.0.0.1:9000").rstrip("/")
UDP_LISTEN_PORT = int(os.getenv("UDP_LISTEN_PORT", "5000"))
CHANNEL_MIN = int(os.getenv("CHANNEL_MIN", "1"))
CHANNEL_MAX = int(os.getenv("CHANNEL_MAX", "10"))
MAX_QUEUE = int(os.getenv("MAX_QUEUE", "200"))
UPSTREAM_TIMEOUT = float(os.getenv("UPSTREAM_TIMEOUT", "5.0"))
DIAG_CONFIRM_TIMEOUT = float(os.getenv("DIAG_CONFIRM_TIMEOUT", "10.0"))  # 等源端确认的最长秒数
DIAG_GRACE = float(os.getenv("DIAG_GRACE", "1.0"))  # 源确认后再等的迟到窗口(秒)
DIAG_POLL_INTERVAL = float(os.getenv("DIAG_POLL_INTERVAL", "0.2"))
DIAG_HISTORY = int(os.getenv("DIAG_HISTORY", "20"))

# 诊断报告中每个包的状态
ST_NOT_ARRIVED = "not_arrived"  # 到截止时仍未到代理
ST_EVICTED = "evicted"          # 已被队列挤掉
ST_READ = "read"                # 已由读包接口取走
ST_IN_QUEUE = "in_queue"        # 仍在队列


class ChannelState:
    """一个频道的代理侧状态."""

    def __init__(self, number: int):
        self.number = number
        self.subscribed = False  # 上游订阅已建立
        self.join_task: asyncio.Task | None = None  # 进行中的上游加入任务
        self.watchers: set[str] = set()  # 正在收看的机顶盒
        self.pending: dict[str, int] = {}  # 等待首包的机顶盒 -> 选台代次


class StbState:
    """一台机顶盒的状态."""

    def __init__(self, sid: str):
        self.sid = sid
        self.current: int | None = None  # 当前收看频道
        self.pending_channel: int | None = None  # 等待首包的目标频道
        self.generation = 0  # 每次选台/退订 +1, 使已取消的请求失效
        self.last_error: str | None = None
        self.queue: list[dict] = []  # 待读取的节目包


class DiagSession:
    """一次卡顿诊断的运行态 (仅事件循环线程访问)."""

    def __init__(self, sid: str, channel: int, trace_id: str):
        self.diag_id = uuid.uuid4().hex
        self.sid = sid
        self.channel = channel
        self.trace_id = trace_id
        self.started_at = round(time.time(), 3)
        self.cancelled = False  # /reset 等使会话作废
        # 源端登记的样本序号 -> 跟踪项; 源确认前可能先收到部分包
        self.items: dict[int, dict] = {}

    def track(self, seq: int) -> dict:
        item = self.items.get(seq)
        if item is None:
            item = self.items[seq] = {
                "seq": seq,
                "status": ST_NOT_ARRIVED,
                "proxy_received_at": None,
                "source_sent_at": None,
            }
        return item

    def snapshot(self, completed: bool, reason: str | None, source: dict | None) -> dict:
        packets = []
        counts = {ST_NOT_ARRIVED: 0, ST_EVICTED: 0, ST_READ: 0, ST_IN_QUEUE: 0}
        # 以源端登记的样本序号为准输出; 防御性兜底: 若源信息缺失则用已见到的序号
        ordered = sorted(self.items)
        for seq in ordered:
            it = self.items[seq]
            counts[it["status"]] += 1
            packets.append(
                {
                    "seq": it["seq"],
                    "status": it["status"],
                    "proxy_received_at": it["proxy_received_at"],
                    "source_sent_at": it["source_sent_at"],
                }
            )
        return {
            "diag_id": self.diag_id,
            "stb": self.sid,
            "channel": self.channel,
            "trace_id": self.trace_id,
            "completed": completed,
            "reason": reason,
            "started_at": self.started_at,
            "finished_at": round(time.time(), 3),
            "sample_size": (source or {}).get("sample_size"),
            "source_confirmed": (source or {}).get("confirmed", False),
            "counts": counts,
            "packets": packets,
        }


channels: dict[int, ChannelState] = {}
stbs: dict[str, StbState] = {}
http: httpx.AsyncClient | None = None

# 诊断运行态: 同一时刻代理只跑一次诊断
diag_lock = asyncio.Lock()
active_diag: DiagSession | None = None
diag_history: list[dict] = []


# ---------------------------------------------------------------- 上游交互


async def _leave_upstream(number: int) -> None:
    try:
        assert http is not None
        await http.post(f"{SOURCE_URL}/leave/{number}")
    except httpx.HTTPError:
        pass  # 上游暂时不可达; 模拟源侧包会自行发完即被忽略


def _maybe_leave(cs: ChannelState) -> None:
    """无人收看且无人等候首包时退订上游."""
    if cs.watchers or cs.pending:
        return
    if cs.join_task is not None:
        return  # 加入请求在途: 由 _join_upstream 完成后兜底退订, 避免 join/leave 乱序
    if cs.subscribed:
        cs.subscribed = False
        asyncio.get_running_loop().create_task(_leave_upstream(cs.number))


def _ensure_join(cs: ChannelState) -> None:
    """同一频道只向上游订阅一路."""
    if cs.subscribed or cs.join_task is not None:
        return
    cs.join_task = asyncio.get_running_loop().create_task(_join_upstream(cs))


async def _join_upstream(cs: ChannelState) -> None:
    try:
        assert http is not None
        resp = await http.post(f"{SOURCE_URL}/join/{cs.number}")
        resp.raise_for_status()
    except Exception as exc:  # 加入被拒绝或上游不可达
        cs.join_task = None
        if isinstance(exc, httpx.HTTPStatusError):
            reason = f"upstream rejected join with {exc.response.status_code}"
        else:
            reason = f"upstream join error: {type(exc).__name__}"
        # 等待中的机顶盒选台失败, 继续收旧台
        for sid, gen in list(cs.pending.items()):
            stb = stbs.get(sid)
            if stb is not None and stb.generation == gen and stb.pending_channel == cs.number:
                stb.pending_channel = None
                stb.last_error = f"join channel {cs.number} failed: {reason}"
                cs.pending.pop(sid, None)
        return
    cs.subscribed = True
    cs.join_task = None
    _maybe_leave(cs)  # 加入完成前所有人都取消了 -> 立即退订


# ---------------------------------------------------------------- 机顶盒操作


def _get_stb(sid: str) -> StbState:
    stb = stbs.get(sid)
    if stb is None:
        stb = stbs[sid] = StbState(sid)
    return stb


def _get_channel(number: int) -> ChannelState:
    cs = channels.get(number)
    if cs is None:
        cs = channels[number] = ChannelState(number)
    return cs


def _cancel_pending(stb: StbState) -> None:
    """取消等待中的选台; 之后迟到的首包对该请求不再生效."""
    if stb.pending_channel is not None:
        cs = channels.get(stb.pending_channel)
        if cs is not None:
            cs.pending.pop(stb.sid, None)
            _maybe_leave(cs)
        stb.pending_channel = None


# ---------------------------------------------------------------- 数据面


def _enqueue_for_watcher(stb: StbState, pkt: dict) -> None:
    """向一个收看者的有界队列追加包, 并维护诊断跟踪项的状态."""
    stb.queue.append(pkt)
    if len(stb.queue) > MAX_QUEUE:
        overflow = len(stb.queue) - MAX_QUEUE
        for old in stb.queue[:overflow]:
            diag = active_diag
            if diag is not None and old.get("trace_id") == diag.trace_id:
                diag.track(int(old["seq"]))["status"] = ST_EVICTED
        del stb.queue[:overflow]


def handle_packet(pkt: dict) -> None:
    """收到节目源转发来的一个节目包 (在事件循环内调用)."""
    try:
        number = int(pkt.get("channel"))
    except (TypeError, ValueError):
        return
    cs = channels.get(number)
    if cs is None:
        return  # 未订阅的频道: 忽略

    # 诊断记账: 只认本次取样 trace_id 的包; 源复位后同序号但无/旧 trace_id 不会混入
    diag = active_diag
    if diag is not None and not diag.cancelled and pkt.get("trace_id") == diag.trace_id:
        try:
            item = diag.track(int(pkt["seq"]))
            if item["status"] == ST_NOT_ARRIVED:
                item["status"] = ST_IN_QUEUE
                item["proxy_received_at"] = round(time.time(), 3)
                item["source_sent_at"] = pkt.get("ts")
        except (KeyError, TypeError, ValueError):
            pass

    # 首包到达: 把仍在等待该频道的机顶盒切换过来
    for sid, gen in list(cs.pending.items()):
        stb = stbs.get(sid)
        if stb is None or stb.generation != gen or stb.pending_channel != number:
            # 已改选/退订的请求不因迟到的首包生效
            cs.pending.pop(sid, None)
            continue
        old = stb.current
        if old is not None and old != number:
            old_cs = channels.get(old)
            if old_cs is not None:
                old_cs.watchers.discard(sid)
                _maybe_leave(old_cs)
        stb.current = number
        stb.pending_channel = None
        cs.pending.pop(sid, None)
        cs.watchers.add(sid)

    # 分发给所有收看者 (含刚切换过来的); 诊断期间转发照常
    for sid in cs.watchers:
        stb = stbs.get(sid)
        if stb is None:
            continue
        _enqueue_for_watcher(stb, dict(pkt) | {"received_at": round(time.time(), 3)})


class _UdpProtocol(asyncio.DatagramProtocol):
    def datagram_received(self, data: bytes, addr) -> None:  # noqa: ANN001
        try:
            pkt = json.loads(data.decode())
        except (ValueError, UnicodeDecodeError):
            return
        if isinstance(pkt, dict):
            handle_packet(pkt)


@asynccontextmanager
async def lifespan(app: FastAPI):
    global http
    http = httpx.AsyncClient(timeout=UPSTREAM_TIMEOUT)
    loop = asyncio.get_running_loop()
    transport, _ = await loop.create_datagram_endpoint(
        _UdpProtocol, local_addr=("0.0.0.0", UDP_LISTEN_PORT)
    )
    yield
    transport.close()
    await http.aclose()


app = FastAPI(
    title="Campus TV Multicast Switching Proxy",
    description="园区电视组播换台代理: 机顶盒选台/退订/读包, 上游每频道一路订阅; 支持卡顿节目包追踪诊断.",
    lifespan=lifespan,
)


@app.get("/", include_in_schema=False)
async def index() -> RedirectResponse:
    return RedirectResponse("/docs")


# ---------------------------------------------------------------- REST API


class SelectRequest(BaseModel):
    channel: int


@app.post("/stbs/{sid}/select", status_code=202)
async def select(sid: str, body: SelectRequest) -> dict:
    """按频道号选台. 收到新频道首包后才真正切换."""
    number = body.channel
    if not (CHANNEL_MIN <= number <= CHANNEL_MAX):
        raise HTTPException(404, f"unknown channel {number} (valid {CHANNEL_MIN}..{CHANNEL_MAX})")
    stb = _get_stb(sid)
    stb.generation += 1  # 使此前未完成的选台请求失效
    stb.last_error = None
    _cancel_pending(stb)
    if stb.current == number:
        return {"stb": sid, "status": "watching", "channel": number, "generation": stb.generation}
    cs = _get_channel(number)
    cs.pending[sid] = stb.generation
    stb.pending_channel = number
    _ensure_join(cs)
    return {
        "stb": sid,
        "status": "pending_first_packet",
        "channel": number,
        "generation": stb.generation,
    }


@app.post("/stbs/{sid}/unsubscribe")
async def unsubscribe(sid: str) -> dict:
    """退订: 停止收看并取消等待中的选台."""
    stb = _get_stb(sid)
    stb.generation += 1
    _cancel_pending(stb)
    if stb.current is not None:
        cs = channels.get(stb.current)
        if cs is not None:
            cs.watchers.discard(sid)
            _maybe_leave(cs)
        stb.current = None
    return {"stb": sid, "status": "unsubscribed"}


@app.get("/stbs/{sid}/packets")
async def packets(sid: str, limit: int = 100) -> dict:
    """读取代理转发给该机顶盒的节目包 (读取即清空); 诊断期间照常读包."""
    stb = _get_stb(sid)
    limit = max(1, min(limit, 500))
    diag = active_diag
    if diag is not None and not diag.cancelled and diag.sid == sid:
        for pkt in stb.queue[:limit]:
            if pkt.get("trace_id") == diag.trace_id:
                diag.track(int(pkt["seq"]))["status"] = ST_READ
    out = stb.queue[:limit]
    del stb.queue[:limit]
    return {
        "stb": sid,
        "current_channel": stb.current,
        "returned": len(out),
        "packets": out,
    }


@app.get("/stbs/{sid}/status")
async def status(sid: str) -> dict:
    stb = _get_stb(sid)
    return {
        "stb": sid,
        "current_channel": stb.current,
        "pending_channel": stb.pending_channel,
        "generation": stb.generation,
        "last_error": stb.last_error,
        "queued_packets": len(stb.queue),
    }


@app.get("/stbs")
async def list_stbs() -> dict:
    return {sid: {"current": s.current, "pending": s.pending_channel} for sid, s in stbs.items()}


@app.get("/state")
async def debug_state() -> dict:
    return {
        "channels": {
            str(n): {
                "upstream_subscribed": cs.subscribed,
                "join_in_progress": cs.join_task is not None,
                "watchers": sorted(cs.watchers),
                "pending": sorted(cs.pending),
            }
            for n, cs in sorted(channels.items())
        },
        "stbs": {
            sid: {
                "current_channel": s.current,
                "pending_channel": s.pending_channel,
                "generation": s.generation,
                "last_error": s.last_error,
                "queued_packets": len(s.queue),
            }
            for sid, s in sorted(stbs.items())
        },
        "active_diagnostic": None
        if active_diag is None
        else {
            "diag_id": active_diag.diag_id,
            "stb": active_diag.sid,
            "channel": active_diag.channel,
            "trace_id": active_diag.trace_id,
            "tracked_seqs": sorted(active_diag.items),
        },
    }


# ---------------------------------------------------------------- 卡顿诊断


def _stb_left_channel(diag: DiagSession) -> bool:
    """机顶盒是否已实际换台或退订 (离开诊断启动时的频道)."""
    stb = stbs.get(diag.sid)
    return stb is None or stb.current != diag.channel


async def _fetch_trace(trace_id: str) -> dict | None:
    assert http is not None
    try:
        resp = await http.get(f"{SOURCE_URL}/diagnostics/traces/{trace_id}")
        if resp.status_code == 404:
            return None  # 源端复位等导致追踪记录消失
        resp.raise_for_status()
        return resp.json()
    except httpx.HTTPError:
        return None  # 源暂时不可达: 下轮轮询重试, 总时长受 10 秒截止约束


async def _cancel_source_trace(trace_id: str) -> None:
    """代理中止诊断时释放源端追踪槽位 (失败不影响收尾, 源 reset 也会兜底清理)."""
    assert http is not None
    try:
        await http.request("DELETE", f"{SOURCE_URL}/diagnostics/traces/{trace_id}")
    except httpx.HTTPError:
        pass


@app.post("/stbs/{sid}/diagnostics/packet-trace", status_code=200)
async def start_packet_trace(sid: str) -> dict:
    """卡顿诊断: 追踪当前频道节目源接下来实际发出的 8 个 UDP 包在代理侧的去向.

    - 复用当前频道的上游订阅, 不发起新的 join/leave;
    - 诊断期间转发与读包照常;
    - 机顶盒实际换台/退订, 或启动后 10 秒内未收到源端确认, 返回 completed=false;
    - 代理同一时刻只允许一次诊断 (409).
    """
    global active_diag
    stb = _get_stb(sid)
    if stb.current is None:
        raise HTTPException(409, f"stb {sid} is not watching any channel (pending={stb.pending_channel})")
    if diag_lock.locked():
        raise HTTPException(409, "another packet-trace diagnostic is already running")
    async with diag_lock:
        channel = stb.current  # 诊断锁定的频道: 之后换台/退订即中止
        # 1) 在源端登记取样 (复用既有订阅)
        try:
            assert http is not None
            resp = await http.post(f"{SOURCE_URL}/diagnostics/channels/{channel}/traces")
            resp.raise_for_status()
            started = resp.json()
        except httpx.HTTPStatusError as exc:
            raise HTTPException(502, f"source refused trace: {exc.response.status_code} {exc.response.text}")
        except httpx.HTTPError as exc:
            raise HTTPException(502, f"source unreachable for trace: {type(exc).__name__}")
        trace_id = started["trace_id"]
        diag = active_diag = DiagSession(sid, channel, trace_id)
        # 预登记样本序号, 保证未到代理的包也会出现在报告里
        for seq in range(started["first_expected_seq"],
                         started["first_expected_seq"] + started["sample_size"]):
            diag.track(seq)

        # 2) 轮询等待源端确认 (8 个包实际发齐), 同时监测换台/退订与 10 秒截止
        deadline = time.time() + DIAG_CONFIRM_TIMEOUT
        reason: str | None = None
        source_info: dict | None = None
        while time.time() < deadline:
            if diag.cancelled:
                reason = "diagnostic cancelled by proxy reset"
                break
            if _stb_left_channel(diag):
                reason = f"stb {sid} switched channel or unsubscribed during diagnostic"
                break
            source_info = await _fetch_trace(trace_id)
            if source_info is None:
                reason = "source trace lost (source reset?) before confirmation"
                break
            if source_info.get("confirmed"):
                break
            await asyncio.sleep(DIAG_POLL_INTERVAL)
        else:
            source_info = await _fetch_trace(trace_id)
            reason = f"source did not confirm {started['sample_size']} sent packets within " \
                     f"{DIAG_CONFIRM_TIMEOUT:.0f}s"

        # 3) 已确认则再等 1 秒迟到窗口; 未确认直接按未完成收尾
        if reason is None:
            grace_deadline = time.time() + DIAG_GRACE
            while time.time() < grace_deadline:
                if diag.cancelled:
                    reason = "diagnostic cancelled by proxy reset"
                    break
                if _stb_left_channel(diag):
                    reason = f"stb {sid} switched channel or unsubscribed during diagnostic"
                    break
                await asyncio.sleep(DIAG_POLL_INTERVAL)
            if source_info is not None:
                source_info = await _fetch_trace(trace_id) or source_info

        # 4) 用源端登记的实际样本序号校正跟踪项 (丢包不占样本, 序号可能不连续)
        if source_info is not None:
            actual_seqs = [p["seq"] for p in source_info.get("packets", [])]
            if actual_seqs:
                for seq in actual_seqs:
                    it = diag.track(seq)
                    sp = next((p for p in source_info["packets"] if p["seq"] == seq), None)
                    if sp is not None:
                        it["source_sent_at"] = sp.get("sent_at")
                # 预登记但源端未实际发出的序号从报告移除 (它们不是本次样本)
                for seq in [s for s in diag.items if s not in set(actual_seqs)]:
                    diag.items.pop(seq, None)

        completed = reason is None
        if not completed:
            # 中止/超时: 主动释放源端追踪槽位, 避免同频道后续诊断被 409 卡住
            await _cancel_source_trace(trace_id)
        report = diag.snapshot(completed, reason, source_info)
        diag_history.append(report)
        if len(diag_history) > DIAG_HISTORY:
            del diag_history[:-DIAG_HISTORY]
        active_diag = None
        return report


@app.get("/diagnostics/recent")
async def diagnostics_recent() -> dict:
    """最近的诊断报告 (新的在前)."""
    return {"running": active_diag is not None, "reports": list(reversed(diag_history))}


@app.get("/diagnostics/{diag_id}")
async def diagnostic_by_id(diag_id: str) -> dict:
    for report in diag_history:
        if report["diag_id"] == diag_id:
            return report
    raise HTTPException(404, f"diagnostic {diag_id} not found")


@app.post("/reset")
async def reset() -> dict:
    """清空全部机顶盒并退订所有上游频道 (演示/自测用); 进行中的诊断标记作废."""
    global active_diag
    if active_diag is not None:
        active_diag.cancelled = True
        active_diag = None
    diag_history.clear()
    for cs in channels.values():
        if cs.join_task is not None:
            cs.join_task.cancel()
            cs.join_task = None
        if cs.subscribed:
            cs.subscribed = False
            await _leave_upstream(cs.number)
    channels.clear()
    stbs.clear()
    return {"reset": True}
