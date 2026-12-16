# 2026-12-15 对话框 ↔ 命令行双端切换模式

## 目标

在同一个 Pi task / session 执行上下文内提供「对话」和「命令行」两种交互表面。切换只改变输入表达与展示方式，不创建第二个 agent、不复制会话状态、不绕过 scheduler 的 steer/follow_up/resume 控制面。

## 权威来源与边界

- 代码基线：`/Users/admin/Documents/pi-web-ext-main`，远端 `Jinison/pi-web-ext` 的 `main`，提交 `c681701`。
- 实际交付物仍是 `/Users/admin/Documents/package-offline/web-ext/runtime/`；本地离线包契约与增强测试必须保留，不能整目录覆盖。
- Pi CLI 是 session/entry/compaction 的唯一事实来源；Web 端只保存派生 UI 偏好和证据。
- 默认只读审计；不新增绕过授权的本地 shell 执行能力。
- macOS/HTTP 测试只算本机验证，aarch64/银河麒麟 V10 继续 `PENDING_VERIFICATION`。

## 设计决策

1. 后端不新增 shell 执行器。命令行模式的动词先映射为现有控制面动作：
   - `/steer <message>` → `POST /api/tasks/{id}/steer`
   - `/follow <message>` / `/append <message>` → `POST /api/tasks/{id}/follow_up`
   - `/abort` → `POST /api/tasks/{id}/abort`
   - `/resume <message>` → `POST /api/tasks/{id}/resume`（终态且 session 可用）
   - `/help` 为纯前端帮助文本
2. 运行中和终态的可执行性由 task status 与 sessionFile/sessionId 决定，按钮 disabled 不能替代后端校验。
3. 模式选择按 task 持久化到 `sessions.interaction_mode`（默认 `chat`），服务重启后恢复；非法值回退 `chat`。
4. 所有模式切换和命令提交写入 `bridge_events`，先落库再广播，可使用现有 evidence API 补拉。
5. 对话表面继续复用 `renderReplyConversation` / `renderResumeConversation` 与日志流；命令行表面是同一会话的终端式视图，不是新会话。
6. 终态 resume 成功后按现有逻辑导航到 child task。

## 实施任务

### 任务 1：后端状态与 API（独立文件 `runtime/scheduler.py`）

- `Task` 增加 `interaction_mode: str = "chat"`。
- `SESSIONS_SCHEMA` / `SCHEMA_COLUMNS` / `SET_FIELDS` 增加 `interaction_mode TEXT NOT NULL DEFAULT 'chat'`。
- `SessionStore.insert/update/_params` 和 `_row_to_task` 持久化并恢复该字段，历史缺省回退 `chat`。
- `task_json()` 输出 `interactionMode`。
- 新增 `Scheduler.set_interaction_mode(tid, mode)`：只接受 `chat|cli`，未知任务失败，写入 bridge evidence，持久化并 emit `task_update`。
- 新增 `Scheduler.submit_cli_command(tid, raw)`：解析动词、校验当前状态、复用 steer/follow_up/abort/resume，记录证据并返回结构化的 `{ok, mode, action, taskId, childTaskId?, error}`；不直接执行 shell。
- `do_POST()` 增加：
  - `POST /api/tasks/{id}/interaction-mode`
  - `POST /api/tasks/{id}/cli-command`
- 注意保留 prompt response 状态机和所有现有路由，不修改 Pi JSONL。

验收：`py_compile`；后端 unit 测试覆盖 schema 迁移、非法 mode、非法命令、running/terminal 分支、证据落库。

### 任务 2：前端双表面（独立文件 `runtime/static/index.html`）

- 详情头部增加 `对话 / 命令行` 切换按钮，带 `role=tab` / `aria-selected`，当前值来自 `task.interactionMode`。
- 新增 `.cli-console` 视图：命令历史、输入框、帮助文本和提交按钮；运行中显示可用动词，终态显示 resume/help。
- `postJSON` 调新 API；成功更新任务状态、term 输出和 URL 当前 task 不变；resume 成功按现有 child 导航。
- SSE `task_update` 到达时保留半条输入和滚动位置，不因状态刷新重建整个 view。
- 在 bridge evidence 面板中可见新的切换/命令事件。

验收：`node --check`；DOM 级测试验证按钮、disabled 条件、命令动词映射和 child 导航。

### 任务 3：测试与契约（独立文件 `tests/test_dual_surface.py`）

- 新建测试文件，不修改既有失败断言。
- 用 fake scheduler/store/HTTP 覆盖任务 1 与任务 2 的关键行为。
- 运行 `python3 -m unittest discover -s tests -v`，并确认既有测试无回归。
- HTTP smoke：首页、详情任务 JSON `interactionMode`、两个新 POST 路由、evidence API 可回读命令事件。

## 并行执行方式

任务 1、2、3 一开始由独立 agent 并行只读设计/审查；实际写入按文件所有权串行合并以避免同文件冲突：先后端+其测试，再前端+其测试，最后集成验证。Owner 明确要求多 agent 并行，使用并行 agent 完成独立审查与测试设计。

## 验证命令

```bash
cd /Users/admin/Documents/pi-web-ext-main
python3 -m py_compile runtime/scheduler.py
python3 -m unittest discover -s tests -v
python3 - <<'PY'
import re
from pathlib import Path
s=Path('runtime/static/index.html').read_text(encoding='utf-8')
scripts=re.findall(r'<script>(.*?)</script>',s,re.S)
for i,script in enumerate(scripts): Path(f'/tmp/dual_surface_{i}.js').write_text(script,encoding='utf-8')
print(len(scripts))
PY
node --check /tmp/dual_surface_0.js
```

## 完成定义

- 后端、前端、测试全部通过本机验证。
- 未伪造真实 Pi 子进程、真实浏览器或 aarch64 结果；未宣称任意 fork parentId 已支持。
- 差异同步回 `/Users/admin/Documents/package-offline/web-ext` 时保留其 README/SHA256SUMS/test_doc_contract.py 及增强测试；不覆盖离线交付契约。
