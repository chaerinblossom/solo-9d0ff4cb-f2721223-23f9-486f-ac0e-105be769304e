# 园区电视组播换台 API

FastAPI 实现的园区电视组播换台代理，配套一个本地模拟节目源（可延迟发出首包、可拒绝加入、可丢包/延迟投递）。
机顶盒（STB）按频道号选台、退订，并读取代理转发的节目包；值班员可在直播卡顿时发起**节目包追踪诊断**，
跟踪节目源接下来实际发出的 8 个 UDP 节目包在代理侧的去向。

## 架构

```
机顶盒 --HTTP--> 代理 proxy:8000 --HTTP(join/leave/trace)--> 模拟节目源 source:9000
机顶盒 <--HTTP读包-- 代理 <--UDP 节目包(模拟组播转发, 取样包带 trace_id)-- 节目源
```

- `source/`：模拟节目源。控制面 HTTP（join/leave/config/state），数据面 UDP 周期发节目包。
  每个频道模拟一个组播组 `239.0.0.<频道号>`，可配置首包延迟 `delay`、拒绝加入 `refuse`、发包间隔 `interval`、
  丢包概率 `drop`、单包发出前延迟 `latency`、按序号延迟投递 `latency_seqs`（演练迟到包）。
- `proxy/`：换台代理（演示入口）。维护机顶盒状态与每频道一路上游订阅，收到节目包后分发给收看中的机顶盒；
  内含卡顿诊断编排（同一时刻只允许一次）。
- `tests/selftest.py`：换台主流程端到端自测（7 场景 42 项断言）。
- `tests/diag_selftest.py`：节目包追踪诊断端到端自测（9 场景）。

## 启动（Docker Compose）

```bash
docker compose up --build
```

- 机顶盒 API 演示入口： http://localhost:8000/docs （Swagger UI，根路径 `/` 会重定向到这里）
- 节目源控制面： http://localhost:9000/docs

本机无 Docker 时也可裸跑（Python 3.11+，需两个进程）：

```bash
pip install -r source/requirements.txt -r proxy/requirements.txt
cd source && PROXY_HOST=127.0.0.1 PROXY_UDP_PORT=5000 uvicorn app:app --port 9000 &
cd proxy && SOURCE_URL=http://127.0.0.1:9000 uvicorn app:app --port 8000 &
```

## 在 /docs 演示换台

1. `POST /stbs/stb-1/select` 请求体 `{"channel": 1}` → 返回 `202 pending_first_packet`（等待首包）。
2. `GET /stbs/stb-1/status` → 首包到达后 `current_channel` 变为 `1`。
3. `GET /stbs/stb-1/packets` → 读取代理转发的节目包（读取即清空）。
4. 在源侧 `POST /config/2` 设置 `{"delay": 3}` 后选台频道 2，可观察"等待首包"期间旧台照常收包；
   设置 `{"refuse": true}` 可模拟加入失败（机顶盒停留在旧台，`last_error` 可见原因）。
5. `POST /stbs/stb-1/unsubscribe` 退订；`GET /state` 可查看代理内部状态（每频道的收看者/等待者/上游订阅/活跃诊断）。

## 卡顿诊断：节目包追踪（在 proxy 的 /docs 发起）

值班员发现直播卡顿时，指定一台**正在收看**的机顶盒发起诊断：

```
POST /stbs/{sid}/diagnostics/packet-trace
```

诊断流程：

1. 代理锁定该机顶盒**当前频道**，复用该频道既有的上游订阅（不新增 join/leave），向源端登记一次取样；
2. 源端把该频道**接下来实际发出的 8 个 UDP 包**打上本次 `trace_id`，发齐后置 `confirmed=true`；
3. 代理轮询源端确认（截止 10 秒），收到确认后**再等 1 秒**给迟到包，然后出具报告；
4. 报告逐包列出序号与四种去向之一：
   - `not_arrived`：到截止时仍未到代理（源已发出但卡在网络/代理之前）
   - `evicted`：已到代理，但被机顶盒有界队列挤掉（溢出丢最旧）
   - `read`：已由 `GET /stbs/{sid}/packets` 取走
   - `in_queue`：仍在机顶盒队列中
5. 历史报告可经 `GET /diagnostics/recent` 与 `GET /diagnostics/{diag_id}` 查看。

约束与中止条件：

- **只统计本次取样的包**：代理只认带本次 `trace_id` 的 UDP 包；源端 `/reset` 后旧追踪记录删除（查询 404），
  即使新流出现相同序号也不会与旧诊断混算。
- **诊断期间转发与读包照常**：诊断只是旁路记账，不改变数据面行为。
- **代理同一时刻只跑一次诊断**：并发请求返回 `409`；未在收看任何频道的机顶盒发起也返回 `409`。
- **未完成（`completed=false`，并在 `reason` 说明原因）**：
  机顶盒实际换台或退订；诊断启动后 10 秒内未收到源端确认；源端复位导致追踪丢失；代理被 reset。
  未完成时仍返回截止前已采集到的样本快照，并主动释放源端追踪槽位。

演练方法（源侧配置，见 `tests/diag_selftest.py`）：

- 迟到包：`POST /config/{ch}` 设 `{"latency_seqs": {"12": 2.5}}`，源照常确认但该包 UDP 投递推迟 2.5 秒；
- 队列溢出：代理以小 `MAX_QUEUE`（如 10）启动 + 源端小 `interval` 快速发包，且不读包；
- 中途换台/退订：诊断进行中调 `/stbs/{sid}/select` 或 `/unsubscribe`；
- 确认超时：源端 `interval=2.0`，8 包需 14 秒 > 10 秒截止。

## 核心行为（实现要点）

- **同一频道只向上游订阅一路**：收看者与等待首包者共享引用计数；`join` 幂等，进行中的加入不会重复发起。
- **无人收看且无人等候首包时退订**：引用计数归零即向上游 `leave`；加入请求在途时等其完成后立即补发 `leave`，避免 join/leave 乱序。
- **收到新频道首包才切换**：选台只把机顶盒挂入目标频道的等待集合；UDP 首包到达时才迁移收看关系并分发该包。
- **加入失败继续收旧台**：上游拒绝/不可达时，等待中的机顶盒保持 `current_channel` 不变，`last_error` 记录原因。
- **等待中可改选/退订**：每次选台/退订递增机顶盒 `generation` 并把旧请求移出等待集合。
- **已取消的选台不因迟到首包生效**：首包到达时校验 `generation` 与 `pending_channel`，不一致直接丢弃该等待项。
- **诊断取样隔离**：源端仅给本次取样的 8 个实际发出包打 `trace_id`；丢包从未发出、不占样本；代理按 `trace_id` 记账，
  队列挤掉/读包取走时就地更新状态，报告出具后状态冻结，迟到包不会改写历史报告。

## 自测

```bash
python3 tests/selftest.py       # 换台主流程: 需先启动 proxy 与 source
python3 tests/diag_selftest.py  # 诊断流程; SELFTEST_MAX_QUEUE 与代理 MAX_QUEUE 对齐
```

- `selftest.py` 覆盖 7 个场景共 42 项断言：两台共用频道（一路订阅/分别退订）、延迟首包期间不切换、
  等待中改选且迟到首包不生效、等待中退订、加入失败保旧台、两台同时等同一频道首包、收尾无残留订阅。
- `diag_selftest.py` 覆盖 9 组场景：基本 8 包追踪、读包取走（read）、队列溢出（evicted/in_queue）、
  宽限期内迟到、确认后迟到（not_arrived 且历史报告冻结）、中途换台、中途退订、10 秒确认超时、
  并发 409/前置校验、源端复位序号隔离、诊断历史与复用订阅不新增 join。

## 验证结果

- 本沙箱无 Docker，`docker compose` 未实际运行；以裸进程方式启动同一套代码完成等价验证
  （依赖安装在独立用户目录，未改动系统 Python）。
- `tests/selftest.py` 全部 42 项断言通过；`tests/diag_selftest.py` 在 `MAX_QUEUE=200` 与 `MAX_QUEUE=10`
  两种配置下全部通过；proxy:8000 与 source:9000 的 `/docs` 均返回 200，并手动走通
  "选台→状态→读包→发起诊断→查看报告"以及无订阅/未收看 409、丢包不占样本、trace_id 仅标记取样包等检查。

## 已知限制 / 未完成项

- 数据面用"UDP 单播转发"模拟组播，控制面用 HTTP 模拟 IGMP；接真实组播时需替换为
  `IP_ADD_MEMBERSHIP` 组播 socket 与 IGMP 交互。
- 机顶盒读包为轮询模式，队列有界（默认 200，溢出丢最旧）；可扩展 WebSocket/SSE 推送。
- 状态全在内存，单 worker 运行；代理重启即丢失，无鉴权、无持久化、无多副本一致性。
  诊断的单实例锁是进程内 `asyncio.Lock`，多副本部署需换成分布式锁。
- 上游 `leave` 失败（源不可达）不重试，源侧可能短暂残留发包，代理会直接丢弃未订阅频道的包；
  代理中止诊断时的源端 trace 清理失败同样不重试，源端 `/reset` 可兜底清理。
- 诊断报告同步返回（最长约 11 秒），客户端需使用较长 HTTP 读超时；如需异步任务式接口可再扩展。
