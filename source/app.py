"""模拟园区电视节目源.

控制面 (HTTP/FastAPI):
  POST /join/{channel}    代理请求加入频道; 按频道配置可延迟首包或拒绝加入
  POST /leave/{channel}   代理请求退订频道 (幂等)
  GET  /state             查看各频道订阅状态与统计
  POST /config/{channel}  动态配置频道行为 (首包延迟 delay / 拒绝加入 refuse /
                          发包间隔 interval / 丢包 drop / 单包延迟 latency)
  POST /reset             全部复位

诊断面 (代理的"节目包追踪"使用):
  POST /diagnostics/channels/{channel}/traces  对当前订阅的接下来 8 个包取样
  GET  /diagnostics/traces/{trace_id}          查询取样状态与每个包的实际发出情况
  POST /diagnostics/reset                      清理全部追踪记录
  (源端复位 /reset 会使追踪记录失效: 同序号的包也不会与旧追踪混算)

数据面: 订阅建立后, 按 interval 周期向代理的 UDP 端口发送节目包 (模拟组播转发).
被追踪的 8 个包在 UDP 报文中带 trace_id, 代理据此只统计本次取样的包.
"""

from __future__ import annotations

import asyncio
import json
import os
import socket
import time
import uuid

from fastapi import FastAPI, HTTPException
from pydantic import BaseModel

PROXY_HOST = os.getenv("PROXY_HOST", "127.0.0.1")
PROXY_UDP_PORT = int(os.getenv("PROXY_UDP_PORT", "5000"))
PACKET_INTERVAL = float(os.getenv("PACKET_INTERVAL", "0.5"))
CHANNEL_MIN = int(os.getenv("CHANNEL_MIN", "1"))
CHANNEL_MAX = int(os.getenv("CHANNEL_MAX", "10"))
TRACE_SAMPLE_SIZE = int(os.getenv("TRACE_SAMPLE_SIZE", "8"))

app = FastAPI(
    title="Simulated TV Program Source",
    description="本地模拟节目源: 支持延迟首包/拒绝加入/丢包/单包延迟, 并提供节目包追踪诊断接口.",
)

_udp = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)


class Trace:
    """一次节目包取样追踪: 取样对象是该频道接下来实际发出的 sample_size 个 UDP 包.

    被丢弃的包从未发出, 不计入样本; 源端复位后 trace 记录清空,
    即使新流出现相同序号也不会与旧追踪混算 (报文中另带 trace_id 双重隔离).
    """

    def __init__(self, channel: int, first_expected_seq: int, sample_size: int):
        self.trace_id = uuid.uuid4().hex
        self.channel = channel
        self.first_expected_seq = first_expected_seq  # 创建时的下一个序号 (展示用)
        self.sample_size = sample_size
        self.created_at = round(time.time(), 3)
        self.confirmed = False  # 8 个包都已实际发出
        self.confirmed_at: float | None = None
        # 按实际发出顺序记录的样本包; 丢包不在其中
        self.packets: list[dict] = []

    @property
    def seq_numbers(self) -> list[int]:
        return [p["seq"] for p in self.packets]

    def info(self) -> dict:
        return {
            "trace_id": self.trace_id,
            "channel": self.channel,
            "first_expected_seq": self.first_expected_seq,
            "sample_size": self.sample_size,
            "created_at": self.created_at,
            "confirmed": self.confirmed,
            "confirmed_at": self.confirmed_at,
            "remaining": self.sample_size - len(self.packets),
            "seq_numbers": self.seq_numbers,
            "packets": list(self.packets),
        }


class Channel:
    """一个频道的节目源状态."""

    def __init__(self, number: int):
        self.number = number
        self.group = f"239.0.0.{number}"      # 模拟组播组
        self.port = 5000 + number             # 模拟组播端口
        self.delay = 0.0                      # 首包延迟(秒)
        self.refuse = False                   # 是否拒绝加入
        self.interval = PACKET_INTERVAL       # 发包间隔(秒)
        self.drop = 0.0                       # 每个包的丢弃概率 (0..1, 诊断演练用)
        self.latency = 0.0                    # 每个包发出前的额外延迟(秒, 诊断演练用)
        # 指定序号的包"发出记账后延迟投递"(秒): 源端照常确认, 仅 UDP 实际到代理变晚 (演练迟到包)
        self.latency_seqs: dict[int, float] = {}
        self.subscribed = False
        self.seq = 0
        self.joins = 0
        self.leaves = 0
        self.task: asyncio.Task | None = None
        self.trace: Trace | None = None       # 同时只允许一个活跃追踪

    def info(self) -> dict:
        return {
            "channel": self.number,
            "group": self.group,
            "port": self.port,
            "subscribed": self.subscribed,
            "seq": self.seq,
            "joins": self.joins,
            "leaves": self.leaves,
            "delay": self.delay,
            "refuse": self.refuse,
            "interval": self.interval,
            "drop": self.drop,
            "latency": self.latency,
            "latency_seqs": dict(self.latency_seqs),
            "active_trace": self.trace.trace_id if self.trace is not None else None,
        }


channels: dict[int, Channel] = {n: Channel(n) for n in range(CHANNEL_MIN, CHANNEL_MAX + 1)}
traces: dict[str, Trace] = {}  # trace_id -> Trace (含已确认的历史记录, reset 清空)


async def _stream(ch: Channel) -> None:
    """订阅期间周期性向代理发送节目包; 首包可延迟, 单包可延迟/丢弃."""
    try:
        if ch.delay > 0:
            await asyncio.sleep(ch.delay)  # 延迟发出首包
        while ch.subscribed:
            ch.seq += 1
            seq = ch.seq
            # 取样窗口 = 接下来实际发出的 8 个包; 被丢弃的包从未发出, 不占样本
            trace = ch.trace
            traced = trace is not None and len(trace.packets) < trace.sample_size
            dropped = ch.drop > 0 and (seq * 2654435761 % 1000) / 1000.0 < ch.drop
            if not dropped:
                if ch.latency > 0:
                    await asyncio.sleep(ch.latency)  # 模拟网络/源侧迟到
                if not ch.subscribed:
                    break
                pkt = {
                    "channel": ch.number,
                    "group": ch.group,
                    "port": ch.port,
                    "seq": seq,
                    "ts": round(time.time(), 3),
                    "payload": f"program-{ch.number}-segment-{seq}",
                }
                if traced:
                    pkt["trace_id"] = trace.trace_id
                    trace.packets.append(
                        {"seq": seq, "sent_at": pkt["ts"], "latency": ch.latency}
                    )
                    if len(trace.packets) >= trace.sample_size:
                        trace.confirmed = True
                        trace.confirmed_at = pkt["ts"]
                        if ch.trace is trace:
                            ch.trace = None  # 8 个样本已发齐, 释放频道上的追踪槽位
                delivery_delay = ch.latency_seqs.get(seq, 0.0)
                if delivery_delay > 0:
                    # 记账与确认照常, 仅把该包的实际 UDP 投递推迟 (模拟网络迟到)
                    asyncio.get_running_loop().call_later(
                        delivery_delay, _udp.sendto,
                        json.dumps(pkt).encode(), (PROXY_HOST, PROXY_UDP_PORT),
                    )
                else:
                    _udp.sendto(json.dumps(pkt).encode(), (PROXY_HOST, PROXY_UDP_PORT))
            await asyncio.sleep(ch.interval)
    except asyncio.CancelledError:
        pass


def _get(number: int) -> Channel:
    ch = channels.get(number)
    if ch is None:
        raise HTTPException(404, f"unknown channel {number} (valid {CHANNEL_MIN}..{CHANNEL_MAX})")
    return ch


@app.post("/join/{number}")
async def join(number: int) -> dict:
    ch = _get(number)
    if ch.refuse:
        raise HTTPException(403, f"join refused for channel {number}")
    if not ch.subscribed:
        ch.subscribed = True
        ch.joins += 1
        ch.task = asyncio.create_task(_stream(ch))
    return {"channel": number, "group": ch.group, "subscribed": True, "first_packet_delay": ch.delay}


@app.post("/leave/{number}")
async def leave(number: int) -> dict:
    ch = _get(number)
    if ch.subscribed:
        ch.subscribed = False
        ch.leaves += 1
        if ch.task is not None:
            ch.task.cancel()
            ch.task = None
    return {"channel": number, "subscribed": False}


class Behavior(BaseModel):
    delay: float | None = None
    refuse: bool | None = None
    interval: float | None = None
    drop: float | None = None
    latency: float | None = None
    latency_seqs: dict[int, float] | None = None  # 指定序号 -> 投递延迟(秒)


@app.post("/config/{number}")
async def config(number: int, body: Behavior) -> dict:
    ch = _get(number)
    if body.delay is not None:
        ch.delay = max(0.0, body.delay)
    if body.refuse is not None:
        ch.refuse = body.refuse
    if body.interval is not None:
        ch.interval = max(0.05, body.interval)
    if body.drop is not None:
        ch.drop = min(1.0, max(0.0, body.drop))
    if body.latency is not None:
        ch.latency = max(0.0, body.latency)
    if body.latency_seqs is not None:
        ch.latency_seqs = {int(k): max(0.0, float(v)) for k, v in body.latency_seqs.items()}
    return ch.info()


@app.get("/state")
async def state() -> dict:
    return {str(n): ch.info() for n, ch in sorted(channels.items())}


# ---------------------------------------------------------------- 诊断面


class TraceStartResponse(BaseModel):
    trace_id: str
    channel: int
    first_expected_seq: int
    sample_size: int
    created_at: float


@app.post("/diagnostics/channels/{number}/traces", response_model=TraceStartResponse)
async def start_trace(number: int) -> TraceStartResponse:
    """对频道当前订阅流接下来实际发出的 sample_size 个 UDP 包开始取样.

    复用代理已有的上游订阅, 不改变 join/leave; 频道未在播 (无订阅) 时拒绝.
    """
    ch = _get(number)
    if not ch.subscribed:
        raise HTTPException(409, f"channel {number} has no active subscription; nothing to trace")
    if ch.trace is not None:
        raise HTTPException(409, f"trace {ch.trace.trace_id} already active on channel {number}")
    trace = Trace(number, first_expected_seq=ch.seq + 1, sample_size=TRACE_SAMPLE_SIZE)
    ch.trace = trace
    traces[trace.trace_id] = trace
    return TraceStartResponse(
        trace_id=trace.trace_id,
        channel=number,
        first_expected_seq=trace.first_expected_seq,
        sample_size=trace.sample_size,
        created_at=trace.created_at,
    )


@app.get("/diagnostics/traces/{trace_id}")
async def get_trace(trace_id: str) -> dict:
    """查询追踪状态. /reset 后旧 trace_id 一律 404, 防止与复位后的同序号包混算."""
    trace = traces.get(trace_id)
    if trace is None:
        raise HTTPException(404, f"trace {trace_id} not found (source reset clears traces)")
    return trace.info()


@app.delete("/diagnostics/traces/{trace_id}")
async def cancel_trace(trace_id: str) -> dict:
    """取消尚未发齐的追踪并释放频道槽位 (代理中止诊断时调用; 幂等)."""
    trace = traces.pop(trace_id, None)
    if trace is None:
        return {"trace_id": trace_id, "cancelled": False}
    for ch in channels.values():
        if ch.trace is trace:
            ch.trace = None
    return {"trace_id": trace_id, "cancelled": True, "channel": trace.channel}


@app.post("/diagnostics/reset")
async def diagnostics_reset() -> dict:
    for ch in channels.values():
        ch.trace = None
    traces.clear()
    return {"reset": True}


@app.post("/reset")
async def reset() -> dict:
    for ch in channels.values():
        if ch.task is not None:
            ch.task.cancel()
            ch.task = None
        ch.subscribed = False
        ch.seq = 0
        ch.joins = 0
        ch.leaves = 0
        ch.delay = 0.0
        ch.refuse = False
        ch.interval = PACKET_INTERVAL
        ch.drop = 0.0
        ch.latency = 0.0
        ch.latency_seqs = {}
        ch.trace = None
    traces.clear()  # 复位后旧追踪全部失效: 同序号包也不允许混算
    return {"reset": True}
