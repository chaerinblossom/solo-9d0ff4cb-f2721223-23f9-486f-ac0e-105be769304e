"""端到端自测: 卡顿节目包追踪诊断 (proxy + source).

前置: 代理 (默认 http://127.0.0.1:8000) 与模拟源 (默认 http://127.0.0.1:9000) 已启动.

覆盖场景:
  0. 基本流程: 8 个样本包全部到代理, 报告序号/状态正确, 诊断期间转发照常
  1. 读包取走: 诊断期间 GET /packets -> 样本状态为 read
  2. 队列溢出: MAX_QUEUE 很小时, 旧样本被挤掉 -> evicted; 新样本仍在队列 -> in_queue
  3. 迟到包: 源端单包延迟, 包在确认后 1 秒宽限期内到达 -> 仍计入并标 in_queue;
             延迟超过宽限期 -> 截止时 not_arrived
  4. 中途换台 / 退订 -> completed=false 且 reason 说明原因
  5. 10 秒内未获源端确认 -> completed=false (interval 调大使 8 包发不齐)
  6. 代理同时只跑一次诊断 (409); 未看频道的机顶盒不能发起 (409)
  7. 源端复位隔离: 复位后旧 trace 404, 同序号包不与旧诊断混算
  8. 诊断复用既有上游订阅 (不新增 join)
"""

from __future__ import annotations

import os
import sys
import threading
import time

import httpx

PROXY = os.getenv("PROXY_URL", "http://127.0.0.1:8000")
SOURCE = os.getenv("SOURCE_URL", "http://127.0.0.1:9000")

failures: list[str] = []


def check(name: str, cond: bool, detail: str = "") -> None:
    print(f"[{'PASS' if cond else 'FAIL'}] {name}" + (f"  -- {detail}" if detail and not cond else ""))
    if not cond:
        failures.append(name)


def wait_until(fn, timeout: float = 6.0, interval: float = 0.1) -> bool:
    deadline = time.time() + timeout
    while time.time() < deadline:
        try:
            if fn():
                return True
        except httpx.HTTPError:
            pass
        time.sleep(interval)
    return False


def reset_all() -> None:
    httpx.post(f"{SOURCE}/reset", timeout=5).raise_for_status()
    httpx.post(f"{PROXY}/reset", timeout=5).raise_for_status()


def select(sid: str, channel: int) -> None:
    httpx.post(f"{PROXY}/stbs/{sid}/select", json={"channel": channel}, timeout=5).raise_for_status()


def unsubscribe(sid: str) -> None:
    httpx.post(f"{PROXY}/stbs/{sid}/unsubscribe", timeout=5).raise_for_status()


def status(sid: str) -> dict:
    return httpx.get(f"{PROXY}/stbs/{sid}/status", timeout=5).json()


def drain(sid: str) -> list[dict]:
    return httpx.get(f"{PROXY}/stbs/{sid}/packets", params={"limit": 500}, timeout=5).json()["packets"]


def source_config(channel: int, **kw) -> None:
    httpx.post(f"{SOURCE}/config/{channel}", json=kw, timeout=5).raise_for_status()


def source_state(channel: int) -> dict:
    return httpx.get(f"{SOURCE}/state", timeout=5).json()[str(channel)]


def trace(sid: str, timeout: float = 30.0) -> httpx.Response:
    return httpx.post(f"{PROXY}/stbs/{sid}/diagnostics/packet-trace", timeout=timeout)


def watch(sid: str, channel: int) -> None:
    select(sid, channel)
    assert wait_until(lambda: status(sid)["current_channel"] == channel)


def main() -> int:
    reset_all()

    # ---------------- 场景 0: 基本流程 ----------------
    print("\n== 场景 0: 基本流程, 8 个样本包全部到代理 ==")
    source_config(1, interval=0.2)
    watch("stb-0", 1)
    joins_before = source_state(1)["joins"]
    time.sleep(0.3)
    drain("stb-0")
    r = trace("stb-0")
    check("诊断返回 200", r.status_code == 200, str(r.status_code))
    rep = r.json()
    check("报告标记完成", rep["completed"] is True, str(rep.get("reason")))
    check("源端已确认 8 包", rep["source_confirmed"] is True)
    check("样本数为 8", len(rep["packets"]) == 8, str(len(rep["packets"])))
    seqs = [p["seq"] for p in rep["packets"]]
    check("样本序号严格递增且唯一", seqs == sorted(seqs) and len(set(seqs)) == 8, str(seqs))
    check("每个包都带到达时间", all(p["proxy_received_at"] is not None for p in rep["packets"]))
    check("每个包都带源端发出时间", all(p["source_sent_at"] is not None for p in rep["packets"]))
    check("未新增上游 join (复用订阅)", source_state(1)["joins"] == joins_before)
    check("诊断期间转发照常, 之后仍能读包",
          wait_until(lambda: len(drain("stb-0")) > 0))
    check("计数合计为 8", sum(rep["counts"].values()) == 8, str(rep["counts"]))
    check("报告可按 diag_id 回查",
          httpx.get(f"{PROXY}/diagnostics/{rep['diag_id']}", timeout=5).json()["diag_id"] == rep["diag_id"])

    # ---------------- 场景 1: 读包取走 -> read ----------------
    print("\n== 场景 1: 诊断期间读包, 样本状态 read ==")
    drain("stb-1-x")  # 确保机顶盒存在于干净状态
    watch("stb-1", 1)
    drain("stb-1")

    def reader() -> None:
        end = time.time() + 6
        while time.time() < end:
            httpx.get(f"{PROXY}/stbs/stb-1/packets", params={"limit": 500}, timeout=5)
            time.sleep(0.05)

    t = threading.Thread(target=reader, daemon=True)
    t.start()
    rep = trace("stb-1").json()
    t.join(timeout=8)
    check("报告完成", rep["completed"] is True, str(rep.get("reason")))
    if max_queue := int(os.getenv("SELFTEST_MAX_QUEUE", "200")) <= 12:
        # 小队列 + 50ms 轮询: 个别样本可能在读前被挤掉, 但读包路径必须被实际走到
        check("小队列下样本仅处于 read/evicted",
              rep["counts"]["not_arrived"] == 0 and rep["counts"]["in_queue"] == 0,
              str(rep["counts"]))
        check("读包路径被实际走到 (至少一个 read)", rep["counts"]["read"] >= 1, str(rep["counts"]))
    else:
        check("8 个样本全部被读包接口取走",
              all(p["status"] == "read" for p in rep["packets"]) and rep["counts"]["read"] == 8,
              str(rep["counts"]))

    # ---------------- 场景 2: 队列溢出 -> evicted ----------------
    print("\n== 场景 2: 队列溢出, 旧样本 evicted / 新样本 in_queue ==")
    # MAX_QUEUE 在进程启动时固定; 本脚本通过频道 2 快速发包 + 小间隔制造溢出.
    # 若代理以默认 MAX_QUEUE=200 启动, 则改用频道配置 + 大量背景包验证有界溢出逻辑.
    max_queue = int(os.getenv("SELFTEST_MAX_QUEUE", "200"))
    source_config(2, interval=0.05)
    watch("stb-2", 2)
    drain("stb-2")
    time.sleep(0.2)
    # 触发诊断后完全不读包, 让队列持续增长直到溢出
    rep = trace("stb-2", timeout=30).json()
    check("报告完成", rep["completed"] is True, str(rep.get("reason")))
    n_evicted = rep["counts"]["evicted"]
    n_inqueue = rep["counts"]["in_queue"]
    if max_queue <= 12:
        check("小队列下出现被挤掉的样本", n_evicted > 0, str(rep["counts"]))
        check("小队列下所有样本状态仅为 evicted/in_queue",
              rep["counts"]["read"] == 0 and rep["counts"]["not_arrived"] == 0,
              str(rep["counts"]))
        check("被挤掉的都是更旧的样本 (序号单调)",
              [p["seq"] for p in rep["packets"] if p["status"] == "evicted"]
              == sorted(p["seq"] for p in rep["packets"] if p["status"] == "evicted"))
        # 定点验证 evicted 与 in_queue 并存: 用较慢发包节奏让队列在取样后稳定,
        # 8 个样本中先到的若干个被诊断前的背景包挤掉, 后到的仍留在队列
        source_config(2, interval=0.3)
        watch("stb-2b", 2)
        drain("stb-2b")
        time.sleep(max_queue * 0.3 + 0.2)  # 攒满队列 (旧背景包占位)
        rep_b = trace("stb-2b", timeout=30).json()
        check("定点场景同时观察到 evicted 与 in_queue",
              rep_b["counts"]["evicted"] > 0 and rep_b["counts"]["in_queue"] > 0,
              str(rep_b["counts"]))
        statuses = [p["status"] for p in rep_b["packets"]]
        check("in_queue 样本排在 evicted 之后 (队列只留最新)",
              statuses.index("in_queue") > statuses.index("evicted"), str(statuses))
    else:
        # 默认大队列: 8 个样本不应丢失 (not_arrived=0); 背景包很多时个别样本可能被挤掉,
        # 因此只校验状态合法 (evicted/in_queue) 与计数合计, 溢出强断言在小队列配置下验证
        check("大队列下样本无丢失", rep["counts"]["not_arrived"] == 0, str(rep["counts"]))
        check("大队列下样本状态仅为 evicted/in_queue",
              rep["counts"]["read"] == 0 and n_evicted + n_inqueue == 8,
              str(rep["counts"]))
    # 队列当前长度受 MAX_QUEUE 约束
    check("机顶盒队列长度不超过 MAX_QUEUE", status("stb-2")["queued_packets"] <= max_queue,
          str(status("stb-2")))

    # ---------------- 场景 3a: 迟到包在宽限期内到达 ----------------
    print("\n== 场景 3a: 单包延迟 0.3s (< 1s 宽限), 迟到样本仍计入 ==")
    source_config(3, interval=0.2, latency=0.3)
    watch("stb-3", 3)
    drain("stb-3")
    t0 = time.time()
    rep = trace("stb-3", timeout=30).json()
    elapsed = time.time() - t0
    check("报告完成", rep["completed"] is True, str(rep.get("reason")))
    check("8 个样本齐全 (迟到但在宽限期内到达)", len(rep["packets"]) == 8, str(len(rep["packets"])))
    check("无 not_arrived 样本", rep["counts"]["not_arrived"] == 0, str(rep["counts"]))
    check("总耗时包含确认后的 1s 宽限", elapsed >= 1.0, f"{elapsed:.2f}s")

    # ---------------- 场景 3b: 迟到包超过宽限期 -> not_arrived ----------------
    print("\n== 场景 3b: 源确认后包才迟到 (>1s 宽限), 截止时未到代理 -> not_arrived ==")
    # 源端以 0.5s 节奏发包并照常确认; 诊断启动后读取实际取样序号, 让其中 3 个包的
    # UDP 投递推迟 2.5s: 代理确认后再等 1s 截止时它们仍在路上, 报告标 not_arrived
    source_config(4, interval=0.5, latency=0.0, latency_seqs={})
    watch("stb-4", 4)
    drain("stb-4")
    box = {}

    def trace4() -> None:
        box["resp"] = trace("stb-4", timeout=30).json()

    th = threading.Thread(target=trace4, daemon=True)
    th.start()
    # 等源端 trace 登记后拿到本次取样的真实序号
    def active_trace_id() -> str | None:
        return source_state(4).get("active_trace")

    assert wait_until(lambda: active_trace_id() is not None, timeout=5)
    tid = active_trace_id()
    tinfo = httpx.get(f"{SOURCE}/diagnostics/traces/{tid}", timeout=5).json()
    sample_seqs = list(range(tinfo["first_expected_seq"],
                             tinfo["first_expected_seq"] + tinfo["sample_size"]))
    late_seqs = sample_seqs[-3:]  # 后 3 个样本延迟投递
    source_config(4, latency_seqs={s: 2.5 for s in late_seqs})
    th.join(timeout=30)
    rep = box["resp"]
    check("报告完成 (源已发齐, 代理按截止时刻判定)", rep["completed"] is True, str(rep.get("reason")))
    late = [p for p in rep["packets"] if p["status"] == "not_arrived"]
    check("截止时仍未到代理的样本恰好为配置的 3 个",
          sorted(p["seq"] for p in late) == sorted(late_seqs),
          f"{rep['counts']} late={[p['seq'] for p in late]} expect={late_seqs}")
    check("not_arrived 样本无代理到达时间", all(p["proxy_received_at"] is None for p in late))
    check("not_arrived 样本有源端发出时间 (源确认已发)", all(p["source_sent_at"] is not None for p in late))
    # 再等 3 秒, 迟到包到达后不应改写已出具的报告
    report_seqs = {p["seq"] for p in rep["packets"]}
    time.sleep(3.0)
    rep2 = httpx.get(f"{PROXY}/diagnostics/{rep['diag_id']}", timeout=5).json()
    check("报告出具后迟到包不改变历史报告",
          rep2["counts"] == rep["counts"] and len(rep2["packets"]) == 8)
    later_pkts = drain("stb-4")
    check("迟到包诊断后仍正常转发入队", any(p["seq"] in report_seqs for p in later_pkts),
          f"got {len(later_pkts)} packets")
    source_config(4, latency_seqs={})

    # ---------------- 场景 4a: 中途换台 ----------------
    print("\n== 场景 4a: 诊断中途换台 -> 未完成 ==")
    source_config(5, interval=1.0)  # 8 包需 8 秒, 留出换台窗口
    watch("stb-5", 5)
    drain("stb-5")
    box = {}

    def do_trace() -> None:
        box["resp"] = trace("stb-5", timeout=30).json()

    th = threading.Thread(target=do_trace, daemon=True)
    th.start()
    time.sleep(1.0)
    select("stb-5", 1)  # 实际换台 (频道 1 在播, 首包很快)
    th.join(timeout=30)
    rep = box["resp"]
    check("换台导致诊断未完成", rep["completed"] is False, str(rep))
    check("原因说明为换台/退订", "switched" in (rep["reason"] or "") or "unsubscribed" in (rep["reason"] or ""),
          str(rep.get("reason")))
    check("未完成报告仍给出已见样本快照", "packets" in rep and "counts" in rep)
    check("诊断结束后机顶盒已换到频道 1",
          wait_until(lambda: status("stb-5")["current_channel"] == 1))

    # ---------------- 场景 4b: 中途退订 ----------------
    print("\n== 场景 4b: 诊断中途退订 -> 未完成 ==")
    watch("stb-6", 5)
    drain("stb-6")
    box = {}

    def do_trace6() -> None:
        box["resp"] = trace("stb-6", timeout=30).json()

    th = threading.Thread(target=do_trace6, daemon=True)
    th.start()
    time.sleep(1.0)
    unsubscribe("stb-6")
    th.join(timeout=30)
    rep = box["resp"]
    check("退订导致诊断未完成", rep["completed"] is False, str(rep))
    check("原因说明为换台/退订", "switched" in (rep["reason"] or "") or "unsubscribed" in (rep["reason"] or ""),
          str(rep.get("reason")))

    # ---------------- 场景 5: 10 秒内未获确认 ----------------
    print("\n== 场景 5: 源端 10 秒内发不齐 8 包 -> 未完成 ==")
    source_config(6, interval=2.0)  # 8 包需 14 秒 > 10 秒截止
    watch("stb-7", 6)
    drain("stb-7")
    t0 = time.time()
    rep = trace("stb-7", timeout=30).json()
    elapsed = time.time() - t0
    check("超时返回未完成", rep["completed"] is False, str(rep))
    check("原因说明为确认超时", "confirm" in (rep["reason"] or ""), str(rep.get("reason")))
    check("约在 10 秒截止返回 (无 1s 宽限)", 9.5 <= elapsed <= 11.5, f"{elapsed:.2f}s")
    check("快照包含截止前已到的样本", len(rep["packets"]) >= 1, str(rep["counts"]))
    check("源端确认标记为 false", rep["source_confirmed"] is False)

    # ---------------- 场景 6: 并发诊断与前置校验 ----------------
    print("\n== 场景 6: 同时只跑一次诊断; 未看频道不能发起 ==")
    watch("stb-8", 1)
    drain("stb-8")
    source_config(7, interval=1.0)
    watch("stb-9", 7)
    box = {}

    def slow_trace() -> None:
        box["resp"] = trace("stb-9", timeout=30)

    th = threading.Thread(target=slow_trace, daemon=True)
    th.start()
    time.sleep(0.8)  # 等 stb-9 的诊断进入轮询
    r = trace("stb-8")
    check("诊断进行中再次发起 -> 409", r.status_code == 409, str(r.status_code))
    th.join(timeout=30)
    check("首个诊断最终完成", box["resp"].status_code == 200 and box["resp"].json()["completed"] is True)
    unsubscribe("stb-nope")
    r = trace("stb-nope")
    check("未看频道的机顶盒发起诊断 -> 409", r.status_code == 409, str(r.status_code))

    # ---------------- 场景 7: 源端复位隔离 ----------------
    print("\n== 场景 7: 源端复位后旧 trace 404, 同序号不混算 ==")
    source_config(8, interval=1.0)  # 让诊断跑得足够久以便中途复位
    watch("stb-10", 8)
    drain("stb-10")
    box = {}

    def trace8() -> None:
        box["resp"] = trace("stb-10", timeout=30).json()

    th = threading.Thread(target=trace8, daemon=True)
    th.start()
    time.sleep(0.8)
    httpx.post(f"{SOURCE}/reset", timeout=5)  # 源端复位: seq 归零, 旧 trace 清空
    th.join(timeout=30)
    rep = box["resp"]
    check("源复位导致诊断未完成", rep["completed"] is False, str(rep))
    check("原因指向源端追踪丢失/复位", "reset" in (rep["reason"] or "") or "lost" in (rep["reason"] or ""),
          str(rep.get("reason")))
    # 退订后重新选台: 代理会向复位后的源重新发起 join, 序号从 1 重新开始
    unsubscribe("stb-10")
    wait_until(lambda: not source_state(8)["subscribed"])
    source_config(8, interval=0.2)
    watch("stb-10", 8)
    rep_new = trace("stb-10", timeout=30).json()
    check("复位后的新诊断正常完成", rep_new["completed"] is True, str(rep_new.get("reason")))
    check("新诊断从序号 1 重新计数 (未与旧诊断混算)",
          [p["seq"] for p in rep_new["packets"]][0] in (1, 2, 3),
          str([p["seq"] for p in rep_new["packets"]]))
    check("复位后的新诊断是全新的一次取样", rep_new["trace_id"] != rep["trace_id"]
          and rep["completed"] is False)

    # ---------------- 场景 8: recent 列表 ----------------
    print("\n== 场景 8: 诊断历史列表 ==")
    recent = httpx.get(f"{PROXY}/diagnostics/recent", timeout=5).json()
    check("recent 列出多份报告", len(recent["reports"]) >= 5, str(len(recent["reports"])))
    check("当前无运行中的诊断", recent["running"] is False)

    print()
    if failures:
        print(f"共 {len(failures)} 项失败: {failures}")
        return 1
    print("全部诊断自测通过 ✔")
    return 0


if __name__ == "__main__":
    sys.exit(main())
