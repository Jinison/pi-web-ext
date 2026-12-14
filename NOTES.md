# 浏览器调度台扩展包验证记录（2026-11-19）

## 背景

- 2026-11-19 交付本包：**浏览器管控功能**，形成独立 `pi-web-ext-v1.5.2-kylin-aarch64` 扩展包。
- 依据 2026-11-19 的可行性评估（本机临时产物，未随包分发）采用推荐方案 A：**Python 标准库调度器 + SSE + 静态前端页**，唯一可选路线是官方 apps/p2 的 Web 应用（需 Node ≥22.19，目标机无 Node，不适用）。
- 与 python-ext 同一套机器零改动约束：安装与运行全程使用包内自带环境，不触碰目标机环境配置项。

## 架构

```
浏览器(单文件 index.html) ──HTTP/SSE──> scheduler.py ──stdin/stdout JSONL──> pi --mode rpc × N
                                       (纯标准库)                 (每 worker 一个子进程 = 1 个 agent)
                                              └─ 每任务独立 --session-dir + 独立 cwd
```

- 调度器 `scheduler.py`：Python 3.12 标准库（`subprocess`/`http.server`/`threading`/`queue`），零第三方依赖。
- 前端 `static/index.html`：单文件暗色主题仪表盘，无构建、无外链；EventSource 吃 SSE 命名事件（snapshot/task_created/task_update/task_finished/task_log）+ 通用 onmessage 兜底 + 快照全量对账 + 断线自动重连；日志 DOM 增量渲染并设 1200 行上限防内存膨胀。

## RPC 协议对齐（全部依据官方文档，非推测）

对齐 `docs/rpc.md`、`rpc-commands.md`、`json.md` 与源码：

- **切帧**：只在 LF 处切、剥可选 CR；绝不用 readline（U+2028/U+2029 是合法 JSON 字符，通用行读取器会误切）。
- **背压**：stdout 由常驻 reader 线程持续消费，不读会管道背压卡死 pi。
- **先订阅再发 prompt**：absorber 线程先起，再写 prompt。
- **真正空闲信号是 `agent_settled{aborted}` 而非 `agent_end`**（重试/压缩/steer/follow_up 在 agent_end 后仍会继续）。
- `prompt` 响应 `data.disposition`：`started` / `queued` / `handled`；`handled` 表示本轮不起跑。
- **运行中插入**：`{"type":"steer","message":...}`——当前工具执行完毕后、下一次 LLM 调用前送达；由前台按钮「插入」触发。
- **结束后追加**：`{"type":"follow_up","message":...}`——agent 空闲时作为下一条消息执行；由「追加」触发。
- **中止**：`{"type":"abort"}`，等待会话空闲（走 agent_settled{aborted:true} 判结束）。
- **会话隔离**：每任务 `--session-dir <独立目录>` + 子进程 `cwd=任务目录`；session 文件路径 `<agentDir>/sessions/--<编码cwd>--`，两者独立保证 N 个并行 agent 绝不碰撞（session-manager.ts:588-595）。
- **关闭**：先关 stdin 优雅收尾 → 等 5s → SIGTERM → 等 5s → SIGKILL。

## 并行语义

- `--workers N` 固定 N 个 worker 槽位；每任务一个 `pi --mode rpc` 子进程（不只一条共享会话）。
- 需求「多 agent 并行加快执行进度」由槽位 × 独立子进程满足：N 个任务同时跑在 N 个独立 agent 上。

## 本轮修复的关键 bug

1. `_send_to_worker` 曾从 worker 槽读 `proc`，但槽位从未存过进程引用 → abort/steer/follow_up 静默失效。已改为 Popen 后立即把 proc 存入槽位，发送前在锁内取值并判空。
2. `Task` dataclass 缺动态字段的默认值（settled/abort_requested/prompt_handled/prompt_rejected/message_open/bash_buffer）→ `_wait_for_settled` 首轮读 `task.settled`、bash_execution_update 做 `task.bash_buffer + delta` 会 AttributeError 打挂调度线程。已声明为带默认值字段。
3. 全部 worker 忙碌时 `_dispatch_loop` 拿到的 tid 被 `continue` 丢弃（任务丢失）→ 改为放回队列尾部等待。
4. `handled` disposition 的 prompt 过 15s 兜底时被误判 FAILED → 改为进程存活即按正常结束（DONE）。
5. `/api/tasks` 响应补上 `stats`（前端 worker 槽位栏显示 N/N 依赖它）。

## 本机验证（macOS——仅静态）

- `python3 -m py_compile scheduler.py` 通过；`ast.parse` 通过。
- `install.sh` 通过 `bash -n` 语法检查。
- JSON 载荷（README/NOTES/SHA256SUMS/PAYLOAD_SHA256SUMS）全部解析校验通过。
- 三包的 SHA256SUMS 与 tarball 的 `.sha256` 全部 `shasum -a 256 -c` 复验通过。
- **本机为 macOS，无法执行 aarch64 Linux 二进制 → 调度器与页面的运行时行为未在真机跑通。**

## 部署后需在目标机验证

```bash
pi --version                                  # 基础包本体
~/.local/pi/python/bin/python3 -VV            # python-ext
~/.local/pi/python/bin/python3 ~/.local/pi/web-ext/scheduler.py --workers 2 --port 8199 --state-dir /tmp/pws --workdir /tmp &
BUILTIN=~/.local/pi/python/bin/python3
$BUILTIN -m py_compile ~/.local/pi/web-ext/scheduler.py
cd ~/.local/pi/web-ext && sha256sum -c PAYLOAD_SHA256SUMS
curl -s http://127.0.0.1:8199/api/stats                       # {"ok":true,"stats":{...}}
curl -s -X POST http://127.0.0.1:8199/api/tasks -H 'Content-Type: application/json' \
  -d '{"prompt":"用一句话自我介绍","cwd":"/tmp"}'              # 最小全链路
# 浏览器打开 http://127.0.0.1:8199/ → 提交任务 → 观察 SSE 实时日志与页面各按钮
```

## 载荷清单

- `runtime/PAYLOAD_SHA256SUMS` 随包提供完整载荷校验清单，路径相对 `runtime/`；条目以清单为准，`web-ext/install.sh` 安装前校验整个清单：
  ```bash
  cd runtime && shasum -a 256 -c PAYLOAD_SHA256SUMS   # 或 sha256sum -c（目标机）
  ```


## 实机演示追加发现（2026-11-19 晚，macOS + 协议桩）

- macOS 上用协议兼容桩（work/demo-fake-pi.py，吃 prompt/steer/follow_up/abort，吐标准 RPC 事件流）实跑调度器，页面全链路动起来：3 任务真并行、steer/abort 生效、follow_up 对空闲任务正确拒绝。
- 又抓出并修复 3 个静态检查漏掉的 bug：
  1. _dispatch_loop 调用了不存在的 _get_task → AttributeError 打挂调度线程（改为锁内取 STATE["tasks"]）。
  2. pump 用 BufferedReader.read(65536) —— 流式小记录永远凑不满 64KB，事件全部滞留（改 read1）。**这是真机最可能踩的坑：症状是任务永远停在 starting。**
  3. dispatcher 同步调用 _run_task，单任务阻塞全部并行度（改每任务独立线程 + 兜底异常保槽位释放）。
- 以上已入包并重建 SHA256SUMS / PAYLOAD_SHA256SUMS / tarball（sha 6c0a5d85…bc00）。
- SHA256SUMS 不含自身（自引用会 FAILED）；打包时注意。

## 未能在本机验证

- 本机为 macOS，无法执行 aarch64 二进制；`install.sh` 已通过 `bash -n`；部署后按上一节自检。

## 观测能力追加（2026-11-19 深夜：链路追踪 + 性能指标 + 工具/skill 清单）

三块观测能力落地。交互模式借鉴 [yetone/magpie](https://github.com/yetone/magpie)（MIT）的优秀实践——增量 span 事件 + 按需全量拉取、时钟对齐采样、TTFT 拆分、按名聚合工具清单——全部代码为适配纯标准库/纯内存/离线约束重写，未复制其代码。

### 链路追踪（span 瀑布）

- 每 Task 新增 `spans`（扁平列表）+ `span_stack`（LIFO 栈）+ `span_seq`（单调序号兼 spanId）；kind：`run`/`turn`/`tool`/`phase`（context-compaction、auto-retry）。
- span：`{id:"kind:seq", kind, name, parent, args≤240, detail≤400, startedAt, endedAt, durationMs, status: open|ok|err|aborted, ttftMs}`；`id` 全任务唯一，前端按 id upsert。
- 事件对齐：`agent_start/end` ↔ run；`turn_start/end` ↔ turn；`tool_execution_start/end` ↔ tool；`compaction_start/end`、`auto_retry_start/end` ↔ phase。
- **配对坑**：真 pi 的 `tool_execution_end` 可能不带 `toolName` → 每任务 `tool_stack` LIFO pop 兜底取名与计时长。
- **容错关闭**：同 kind 异常重入先强关旧条；任务收尾 `_close_open_spans` 把残留 open span 全部补关闭（abort/崩溃不断链）。
- **TTFT**：首个 `text_delta` 时刻 − turn 开始时刻，写回 turn span 并推一次更新。
- 上限：每任务软截断 3000 条（`SPAN_MAX`，超限丢最旧 1/4，`span_head` 偏移记位）。
- SSE：`task_span` 事件逐条推送；REST `GET /api/tasks/{id}/trace` 全量补齐（页面刷新/展开时）。任务 JSON 新增 `spanCount`。

### 性能指标（metrics）

- 内存池 `STATE["metrics"]`：任务计数、队列 now/peak、完成时刻环形表（4096）、耗时直方图 6 桶（<1s/1-5s/5-30s/30-120s/2-10m/>10m，**按任务墙钟**计——含进程冷启动，比 run span 长约 3~4s 属预期）、词元三元组累计、进程采样、worker 明细（busy/runs/busy_seconds）。
- SSE：`metrics` 事件每 5s 广播（时钟对齐）；REST `GET /api/metrics` 同形。`/api/stats` 增补 uptime/tokens/tool_calls_total/tool_count。
- **进程采样（仅 Linux /proc）**：调度器 + 各 worker pi 进程每 10s 采样 CPU%（Δutime+Δstime 差分 / SC_CLK_TCK）与 RSS；`/proc/<pid>/stat` 解析按 `rfind(")")`（comm 可含空格括号）。macOS 无 /proc → `supported:false`，页面显示「不支持」，不影响其它功能。**目标机 Kylin 上这是默认开启的真实采样**。
- worker 池利用率/吞吐 sparkline/直方图前端纯 CSS 渲染，无图表库。

### 工具 / skill 使用清单

- `STATE["tool_stats"][toolName]`：`{calls, errors, total_ms, last_at, last_args}`；start 时计数、end 时累计时长与失败。
- 端到端出现在：`/api/metrics` 的 `tools` 数组（按 calls 降序，含 avg_ms）+ SSE metrics 帧 + 左栏「工具 / skill 使用」面板。
- skill 也是工具：agent 调用的 skill 以 `skill` 工具名进清单（参数含 skillName），失败计 errors。

### 演示桩扩展（不进包）

- `work/demo-fake-pi.py` 增加 4 种回合形态：default（原样）/ multi-tool（bash 成功 + skill 失败 + Read 长耗时，durationMs 差异化）/ no-tool / compact；切换优先级 `data.variant` > 消息内 `#variant=NAME` 标记 > `--variant` 参数 > `FAKE_PI_VARIANT` 环境变量。默认行为逐字节不变。
- **本轮本机实跑全链路验证通过**（macOS + 桩）：run→turn→3 工具树正确、skill err 80ms 红条、TTFT 504ms 白标、compact phase 1208ms、实时增长（3s 时 3 行 → 6.5s 时 5 行）、工具清单 3 项聚合正确、metrics/吞吐/直方图有数、favicon 404 外控制台零报错。
- 本机进程采样显示「不支持」（macOS 无 /proc）——目标机上会真采样。

## 会话管理追加（2026-11-20）

会话管理范式参考 [NousResearch/hermes-agent](https://github.com/NousResearch/hermes-agent)（MIT），按本包的纯标准库、离线和零环境改动约束重写：

- `--state-dir/state.db` 使用 SQLite WAL；`sessions` 保存 `id/name/prompt/cwd/status/end_reason/exit_code/created_at/started_at/ended_at/tokens/tool_calls/turn_count/span_count/archived/pinned/session_dir`，`snapshots` 保存 zlib+JSON 历史快照及 SHA-256。
- 每任务独立 `--session-dir` 和子进程 `cwd`；目录创建、删除均限制在 state-dir 下，不移动归档目录。
- 归档是 `archived` 标记；恢复、重命名、置顶都是显式 REST 操作。置顶会话豁免 prune。
- 删除必须二次确认；运行中普通删除返回 409，强制删除先 abort，等 `agent_settled` 后自动 purge，页面显示“待结束后清除”。
- 重启后历史会话仍出现在列表，trace/log 首次展开时才从快照懒加载；前端支持活跃/已归档筛选、搜索、cwd 历史建议。
- `task_deleted` 与 `task_span` 一样，后端广播使用无名 `data:` 帧；页面必须在 `onmessage` 兜底按 `p.type` 分发，命名监听不是唯一路径。

### 打包注意（相对上一轮的增量）

- `runtime/PAYLOAD_SHA256SUMS` 与包根 `SHA256SUMS` 需重算（scheduler.py 与 index.html 都变了）；SHA256SUMS 仍不含自身。
- 新增 API：`/api/metrics`、`/api/tasks/{id}/trace`；SSE 新增 `task_span`、`metrics` 事件（仍走无名 data 帧按 `type` 分发——**页面命名监听只是摆设，真实分发在 onmessage 兜底**，扩展前端时勿重复踩）。
## 2026-11-21 前端 UI 重设计（A+C 混合方案）

- `static/index.html` 全面改版：KPI strip、会话卡（左状态条/chevron/⋯ 菜单/运行中止止按钮）、卡底 6px 活动条（运行中 60s 脉冲 / 结束后全任务缩略条）、Trace 瀑布重写（ruler/grid/legend/父子折叠/Fit/TTFT）、日志三段式（时间列/类型徽标/工具载荷 details 折叠 + 搜索高亮 + 跟随开关 + 1200 行上限）、metrics 重设计（worker 分段块/30 分钟吞吐柱/耗时直方图/工具 Top5 比例条）、三态主题（跟随系统/亮/暗，页头按钮循环，localStorage 持久化，日志区恒终端深色）。
- 术语：界面全部用「词元」（不写「令牌」）；协议字段名 `tokens`/`totalTokens` 未动。
- 历史快照（2026-11-21）：该轮未改动 `scheduler.py`（hash 不变）；本轮只动 `static/index.html` 与两份文档。
- 幽灵复活防线：`task_deleted` 后迟到的 `upsert`/`log`/`span` 帧被 tombstone 丢弃；Esc 统一收起菜单/改名/展开体。
- 键盘可达：卡片头/活动条/trace 父行均为 role=button + Enter/Space；tab 带 aria-selected；搜索与改名输入带 aria-label。
- 打包：`runtime/__pycache__` 不入包；两级 SHA256（包根 6 件套 + runtime 2 件）重算并已两级校验通过。
- **aarch64 真机冒烟仍待目标机执行**（见上「部署后需在目标机验证」节）；本机 macOS + 协议桩验证通过，不视为生产验收。

## 2026-11-22 前端模块化拆分（三视图 + hash 路由）


- **三视图 + hash 路由**：总览（`#/overview`）＝ KPI 卡 + workers 槽位 + 工具/skill 清单；会话库（`#/sessions`）＝ 会话卡列表 + 搜索/筛选；详情（`#/session/<id>`）＝ 状态头 + 日志/时间线子标签 + 操作行。`location.hash` 为唯一路由源，`parseRoute/applyRoute` 分发，深链直开详情、缺失 id 回库并 toast、Esc 从详情回库、前进/后退由 history 驱动。`?token=` 在 `location.search`，不受 hash 操作影响。
- **列表 ↔ 详情卡片语义统一**：任务以 `task-list-item` 卡片形式同时呈现在列表与详情（详情带状态头折叠），菜单/改名/归档/删除行为一致（探针断言卡片与详情菜单五件套文案一致）。
- **详情轻量补丁（不重建列表）**：`upsertTask` 分流——当前路由为 session 且 `expandedId === t.id` 时 `patchDetailStatus` 原地改状态面（badge/abort/按钮禁用/时长/pulse），保留 fuInput 节点+值、日志 box 节点 + scrollTop、子标签焦点；否则 `renderList()`；`renderStats()` 恒跑。
- **双槽脉冲**：`pulseTargets(id)` = 列表槽 `#pulse-<id>` + 详情槽 `#dpulse-<id>`；`paintPulse` 跳过 `closest(".view")` 无 `.on` 的隐藏面板；模式类 `pulse`（活态）/`rec`（终态有 spans）/`dim`（无数据）。
- **SSE 回调守卫**：`appendLog`/`upsertSpan` 对 `tombstone[tid]` 丢弃幽灵帧；`es.onmessage` 兜底按 `p.type` 分发。
- 键盘可达：详情卡片头/back-btn/tab 均 role+tabindex 或原生 button；tab 带 aria-selected；搜索与改名输入带 name+标签（本次补 `log_search` 消除 DevTools issue）。
- 术语：界面统一「词元」，`tokens`/`totalTokens` 协议字段未动。
- 历史快照（2026-11-22）：该轮未改动 `scheduler.py`（hash fd43c0d0…826 不变）；本轮只动 `static/index.html` 与 NOTES.md。
- 打包：`runtime/__pycache__` 不入包；两级 SHA256 重算并校验通过；tarball 顶层前缀 `pi-web-ext-v1.5.2-kylin-aarch64/`，包根 SHA256SUMS 不含自身；index.html sha256 `9d17e633…fa08`。
- **aarch64 真机冒烟仍待目标机执行**（边界原样强调，见上「部署后需在目标机验证」节）；历史记录（2026-11-22）：当时本机 macOS + 协议桩全量验收探针 38/38 + 双槽 8/8 通过，不视为生产验收。

## 2026-12-07 网页 Pi 接入工程纪律
- 后端：`Task.prompt` 保留去首尾空白后的用户输入，新增 `effective_prompt` 发送给 Pi；`work_mode / authorization / verification / evidence / authorization_note` 持久化，旧 `state.db` 经 `PRAGMA table_info` + `ALTER TABLE` 自动迁移。
- API：`POST /api/tasks` 拒绝非法 `workMode`、无 evidence 的 `pass`、无说明的 `owner_approved_write`；任务 JSON 暴露 camelCase 新字段。
- 前端：表单新增工作模式选择、显式授权选择（默认只读审计；仅工程模式且填写说明时可选 owner 已批准写入）与授权说明；卡片/详情显示「日常轻量 / 工程严谨」「默认只读审计 / owner 已授权写入」「待验证 / PASS / INFRA」，详情显示授权说明和证据。
- `verification` 与 `evidence` 为 API / 后续流程字段，当前表单不提供设置控件。
- **aarch64 真机冒烟仍为 PENDING_VERIFICATION**：本机 macOS 只做静态、HTTP、浏览器验证，不视为生产验收。

## 2026-11-23 终审修复（F1/F2，发版前置）

全新上下文最高能力 subagent 终审回执：无 Critical；2 项 Important + 3 项 Minor。按执行纪律 Important 进一轮修复（TDD：每项先复现探针看红 → 修绿 → 全套件绿），Minor 记账本待办。以下计数为该轮历史快照，不代表当前测试覆盖结论。

- **F1 冷加载深链误报**：新页面（无启动快照/none）冷深链 `#/session/<id>` 时 miss-refetch 分支曾以本地 `tasks[id]` 是否已有作命中判据，命中后 `expandTaskOrCreate` 却依赖不同的 `shadow` 快照判断，冷加载竞态下误报「会话不存在或已删除」并把用户弹回会话库。修复：补拉分支改按补拉响应内容判定命中（`hit`），依赖服务端事实而非本地可变状态；命中时清 `detailFetching`、`upsertTask(hit)`、若恰在详情且 id 不同则原地重渲染详情。RED（复现冷加载误报）→ GREEN，该轮全量测试仍绿（历史计数见本节开头，非当前结论）。
- **F2 详情内重命名/归档后头部不即时刷新**：详情内改名保存 / 归档后，`.detail-name`、`.chip.arch` 停在旧值，直到重进详情。修复：`patchDetailStatus` 扩展三分支——名称即时刷（`t.name || t.prompt || id`，与 `renderDetail` 同表达式）；保存成功（`renamingId` 已清）即移除 `.rename-row`；归档 chip 按 `t.archived` 增删（文案「已归档」与 `renderDetail` 一致）。RED（真实 DOM 菜单驱动探针，改名/归档/恢复三断言失败）→ GREEN，该轮全量测试仍绿（历史计数见本节开头，非当前结论）。
- **菜单生命周期**（既有设计，不改）：详情菜单由 `renderDetail` 整重建（闭包快照），归档后用菜单「恢复到活跃」须重进详情（renderDetail 重建菜单）——列表视图同语义，非缺陷。
- **3 项 Minor 记账本（deferred，不修）**：Bug A 详情补拉找到后短滞留「加载中…」（先清 loading 再补拉可避免）；Bug B 详情节流中 `detailFetching` 未清导致二次深链死面板（`expandedId` 变更未清理）;Bug C 终态任务冷进详情 dpulse 空白（冷进不画终态槽，仅实时事件驱动）。
- 终审 16 条 Ruling 裁决 14 Stand / 2 Note / 0 Overrule；结论从「可交付（有条件）」升级为可发版。
- 终版打包（本轮重建）：`__pycache__` 不入包；两级 SHA256 重算校验通过；index.html sha256 `5d0149e1…07`；历史快照（2026-11-23）中 scheduler.py 保持 `fd43c0d0…826` 未改动。
- **aarch64 真机冒烟仍待目标机执行**（边界原样强调）；历史记录（2026-11-23 终审时）：当时本机 macOS + 协议桩全绿，不视为生产验收。

## 2026-12-11 修复轮（P0-P3）

### SSE 鉴权勘误

此前 NOTES 描述「SSE 用 query token」已过时。现实现为：前端从首页 URL `?token=` 注入一次并立即从地址栏移除，之后所有 `/api/*`（含 SSE）统一用 `Authorization: Bearer` 头——SSE 用 fetch 流式读取，不用 `EventSource`，也不用 query token；token 不再进入任何 API URL。

### 本轮修复要点

- P0 只读审计隔离 fail-closed：目标机缺 bubblewrap 时启动任务报 `IsolationUnavailable`，新增 `--allow-no-isolation` 显式降级开关（明确不是安全边界）。
- P1 沙箱网络放行改 `--allow-net-host host:port`（macOS 沙箱放行的模型网关，默认不放行）。
- P1 收尾 bridge 证据采集加预算，防 ~15s 阻塞。
- P2 resume 错误码映射修正。
- P2 SessionStore 连接关闭。
- P2 任务级超时 `--task-timeout-seconds`（任务总超时，0=不限）。
- install.sh 安装后验证失败由 warn 改为 die（非零码退出，阻断安装）。

**aarch64 真机验收仍 PENDING_VERIFICATION。**
