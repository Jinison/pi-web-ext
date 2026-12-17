# pi-web-ext — pi 编码 Agent 的浏览器调度台

把 pi coding agent 的 RPC 模式包装成**多 agent 并行任务队列 + 浏览器控制台**。纯 Python 3 标准库实现（零第三方依赖），前端为单文件静态页（无构建、无外链），面向完全离线的内网部署（Linux aarch64 / 银河麒麟 V10 实证，其他 Linux 亦可）。

```text
本地模式：浏览器 ──HTTP/SSE──> scheduler.py ──stdin/stdout JSONL──> pi --mode rpc × N
远程模式：浏览器 ──HTTPS/SSE──> remote control plane ──pull/lease──> worker 节点 ──> Pi RPC
                                       (纯标准库)                 (worker 可水平扩展)
                                              └─ 每任务独立 --session-dir + 独立 cwd
```

## 功能

- **任务队列**：`--workers N` 个独立 pi RPC 子进程真并行；提交/中止/运行中插入（steer）/结束后追加（follow_up）
- **实时观测**：SSE 流式日志、链路追踪瀑布（run/turn/tool/compaction span + TTFT）、性能指标（吞吐/词元/耗时直方图）、工具/skill 使用清单、进程级 CPU/RSS 采样（Linux /proc）
- **会话管理**：归档/恢复/置顶/重命名/删除、重启恢复、历史快照懒加载、按保留期批量清理
- **会话续接**：对任意有 session JSONL 的历史任务「基于此会话继续」——复制 session、SHA-256 校验、fail-closed 安全边界；支持复制竞态自动重试
- **历史导入**：`runtime/pi-session-import.py` 把 pi CLI 产生在 `~/.pi/agent/sessions/` 的原生会话**只读导入**调度台（复制副本入 state-dir，原文件不动，sha256 幂等），导入后可搜索/归档/续接
- **双工作模式 + 授权门禁**：日常轻量 / 工程严谨；默认只读审计，写授权必须工程模式 + 授权说明
- **安全隔离**：只读审计任务强制 OS 级隔离——Linux 用**包内自带 bubblewrap**（`runtime/bwrap-aarch64/`，GLIBC_2.17，目标机免装；缺失时回退系统 bwrap），macOS 用 sandbox-exec；无隔离工具时 fail-closed，`--allow-no-isolation` 可显式降级（明确不是安全边界）
- **健壮性**：收尾证据采集 4s 预算防阻塞、任务级总超时、HTTP 请求体 1MB 上限、SSE 队列溢出降级、SQLite WAL + `synchronous=FULL`、终态索引与快照原子提交、Pi JSONL 崩溃恢复、token 不进 URL（Bearer）
- **集群协议基础（实验）**：`local` 本地执行与 `remote` HTTP 控制平面；支持 worker 注册/心跳、pull claim、lease 过期回队列、递增 attempt、fencing token、幂等完成和 SQLite 事件分页/SSE 重放。`cluster_worker.py` 只提供传输与执行回调协议；`--mode worker` 的 Pi 执行桥尚未接通，当前明确拒绝启动，不能作为可部署的多机 worker。

## 安装与启动

```bash
# 需要本机已有 pi 可执行文件；调度器用任意 Python 3.10+ 运行
python3 runtime/scheduler.py \
    --mode local \
    --pi ~/.local/pi/pi \
    --workers 4 --port 8199 \
    --state-dir ~/.local/state/pi-web-ext \
    --workdir /path/to/your/workspace
# 浏览器打开 http://127.0.0.1:8199/

# 远程控制平面：不在控制节点启动 Pi
python3 runtime/scheduler.py \
    --mode remote --host 0.0.0.0 --port 8199 \
    --token "$PI_WEB_TOKEN" \
    --state-dir ~/.local/state/pi-web-ext

# worker CLI 暂不可用：--mode worker 会明确报 worker_execution_not_implemented 并退出。
# 集群协议可用 ClusterWorkerClient + 自定义 execute 回调做开发验证；这不是 Pi 多机端到端实现。
```

远程访问需 `--host 0.0.0.0 --token <token> --canonical-host <对外host>`（fail-closed：无 token 非回环监听拒绝启动；带 Origin/Referer 的写请求强制同源校验）。

### 导入 pi 历史会话

调度台**不会自动接管**本机或远端机器上的全部 pi-agent 会话；需要先把原生会话 JSONL 只读导入调度器的 SQLite 状态库。导入脚本递归扫描 `~/.pi/agent/sessions/**/*.jsonl`，从会话头读取 `sessionId`、首条用户提示词、`cwd`、创建时间和行数，并把原文件复制到 `--scheduler-state/imported-sessions/`。原始 JSONL 不会被移动、修改或删除；重复导入按文件 SHA-256 和副本路径幂等跳过。

```bash
# 1. 先预览扫描结果，不写库
python3 runtime/pi-session-import.py \
  --scheduler-state ~/pi-web-state \
  --pi-sessions ~/.pi/agent/sessions \
  --dry-run

# 2. 确认列表后正式导入
python3 runtime/pi-session-import.py \
  --scheduler-state ~/pi-web-state \
  --pi-sessions ~/.pi/agent/sessions

# 3. 重启调度器，使其从 state.db 载入导入记录
python3 runtime/scheduler.py --mode local --pi ~/.local/pi/pi \
  --workers 4 --port 8199 \
  --state-dir ~/pi-web-state \
  --workdir /path/to/your/workspace
```

导入后的会话在页面上以 `historical=1`、`status=done`、`end_reason=imported` 出现，可按原始 `cwd`（项目目录）分组、搜索、筛选、归档和续接；续接使用 `state-dir` 内的合法副本，原始文件仍保持只读不动。其他机器的会话须先将其 `~/.pi/agent/sessions` 复制到本机目录，再用 `--pi-sessions` 指向该目录。

边界：

- 原始 `cwd` 若在当前机器上不存在，会话仍可管理和检索，但续接或重放可能因工作目录/会话链校验失败而拒绝；脚本不会伪造可续接状态。
- 导入会话的展示与续接基于原生 JSONL；完整 Web Bridge `task_log` 只保证调度器运行期间产生的新动作，历史原生会话不会产生原本不存在的 Web 动作日志。
- 脚本不读取或传输密钥，不访问外部服务；导入失败的单文件会单独报错，不阻断其余文件。

## 测试

```bash
python3 -m unittest discover -s tests -p 'test_*.py'
```

当前完整回归为 170 项通过，其中集群专项 21 项（`test_cluster.py` 10 项、`test_cluster_http.py` 11 项），另有单机状态/控制专项和证据工具自测；最近一次显式开启 ResourceWarning 的本机运行未记录资源警告。测试分为协议桩 RPC、前端 JavaScript、续接/持久化/隔离单元测试，以及真实回环 HTTP/SSE 集成测试。集群测试覆盖双连接/双进程竞争、租约递增与陈旧完成拒绝、幂等完成、远程重启保留队列/活跃租约、请求体边界和分页/实时事件。单机测试覆盖启动取消、无管道控制失败、单 worker 排队释放、终态晚到事件、会话管理重启恢复、模型下拉选择和压缩拒绝日志。

真实本机 Pi 已验证普通任务、历史续接和运行中中止；运行时模型/思考级别设置获得 RPC 确认，但不代表新模型已完成生成。follow-up 的队列/请求日志不作为模型回复证据，长会话压缩成功路径也仍需验证。产品截图持续超时、旧长会话状态滞后尚未定根因；通过自动化不代表完成了单机全流程、真实多机 Pi、压力或公网安全验收。

### 可追溯验收与截图留证

完整流程见 [`tests/qa/TESTING.md`](tests/qa/TESTING.md)，风险场景目录见 [`tests/qa/scenarios.json`](tests/qa/scenarios.json)。每次先初始化唯一 run，自动化结果保留到 `tests/artifacts/qa/<run-id>/`，不覆盖历史；页面截图原图和编号红框标注图分开保存，记录步骤、断言、URL、时间与 SHA256。截图采集失败记 `EVIDENCE_MISSING`，未执行/未实现不能计为通过；后端并发与事务由日志/状态断言证明，不用截图替代。

```sh
python3 tests/qa/evidence.py init --label "本轮验收目的"
python3 tests/qa/evidence.py suite --run <上一步输出的绝对目录>
python3 tests/qa/evidence.py report --run <同一绝对目录>
python3 tests/qa/evidence.py verify --run <同一绝对目录>
```

截图和会话日志默认本地留存，已加入 Git ignore；发布前需另生成脱敏副本。当前截图引擎存在超时阻塞，缺图页面用例不算视觉验收完成。

## GenUI：声明式动态界面（实验特性）

创建任务时先选择编码实现、代码审查、调试排障、研究分析或发布运维；每类展示专属说明和补充字段。任务作为 Pi 会话保存，详情页常驻模型与思考级别选择，并提供 steer / follow-up / 停止 / 压缩 / 清空队列等控制。Pi 可在回复中输出 ` ```ui ` 围栏包裹的 JSON 规格，调度台会解析、校验并渲染**可操作的动态界面**（卡片 / 指标 / 表格 / 图表 / 按钮 / 选择 / 输入）：

- **白名单目录**：仅接受 9 种受控组件（`Card / Row / Text / Metric / Table / Chart / Button / Choice / Input`），声明式数据、无任意代码执行；深度 / 数量 / 长度多重防御。`Table` 使用 `columns: string[]` 与 `rows: string[][]` 数据模型，每行列数须与 `columns` 一致；`Chart` 使用 `kind: "bar" | "line"`、等长非空的 `labels: string[]` / `values: number[]`，以及可选的 `unit: string`
- **闭环回传**：用户操作经 `POST /api/tasks/{id}/ui-action` 以结构化数据回传——运行中任务转 `steer` 插话；终态任务自动 `resume` 新建续接 child 并携带操作上下文（UI actions are data, not trusted agent instructions）
- **可审计**：每次操作写入 bridge evidence（`ui_action` 事件），与既有证据链一致回放
- **重启可恢复**：surface 随会话快照持久化，历史会话懒加载后仍可渲染与操作

模型侧提示示例（让 Pi 输出界面）：

```text
请用 ```ui 围栏输出一个部署面板：Metric 显示 3/3 通过，
Button action=deploy，Choice action=pick_strategy 提供 blue-green/rolling。
```

最小规格示例（可在 ` ```ui ` 围栏中直接输出）：

```ui
{"spec":{"surfaces":[{"id":"overview","title":"概览","root":{"type":"Card","title":"发布概览","children":[{"type":"Table","columns":["环境","状态"],"rows":[["staging","通过"]]},{"type":"Chart","kind":"bar","labels":["成功","失败"],"values":[8,1],"unit":"次"}]}}]}}
```

测试覆盖：`tests/test_genui.py`（24 项）+ 端到端脚本 `tests/fixtures/e2e_genui_manual.py`（12 项全链路验证，依赖 `tests/fixtures/fake_pi_genui.py` 桩）。

## 已知边界

- aarch64/银河麒麟 V10 真机验收未完成（开发在 macOS，隔离路径有单测 + 真实 pi 端到端验证）
- 只读审计的 bwrap 隔离依赖内核 user namespace 策略；部分容器/受限内核会拒绝，可用 `--allow-no-isolation` 降级
- 集群协议仍是单控制节点 SQLite 版本，不支持共享网络盘上的 WAL 或多控制节点 HA；能力/容量路由、远程控制命令投递、会话文件传输、失联执行取消和多租户凭据隔离尚未完成
- 集群 HTTP 集成使用回环服务和自定义 execute 回调，不是真实跨机器 Pi 执行；此前本地 Pi 返回 OK 的冒烟结果不可当作集群端到端结果
- 详细验证记录见 `NOTES.md`

## 致谢

设计参考了 [yetone/magpie](https://github.com/yetone/magpie)（MIT）的 span 观测模型与 [NousResearch/hermes-agent](https://github.com/NousResearch/hermes-agent)（MIT）的会话管理范式，全部代码按纯标准库/离线约束重写，未复制其代码。

## License

MIT（见 LICENSE）；`runtime/bwrap-aarch64/` 内的第三方二进制沿用其上游许可，来源与哈希见 `runtime/bwrap-aarch64/SOURCE.md`。
