# pi-web-ext 验收与测试留证流程

## 完成判定

150 个旧测试通过不能代表功能完成。当前 worker CLI 尚未接通 Pi 执行桥，真实多机、远程命令/文件传输、网络分区、压力与公网安全未验收。以 `scenarios.json` 为可追溯的风险场景目录，不声称穷举或 100% 覆盖。

结果状态：`PASS` / `FAIL` / `ERROR` / `SKIP` / `NOT_RUN` / `NOT_IMPLEMENTED` / `PARTIAL` / `EVIDENCE_MISSING` / `MISSING_TEST`。未执行不得默认 PASS。一次重试成功不得覆盖同一 run 内的失败记录。

## 一轮测试的固定产物

`tests/artifacts/qa/<时间>-<唯一后缀>/`：

- `manifest.json`：Git SHA、分支、工作区状态、源码 SHA256、环境和范围。
- `unit-results.json`：逐用例状态、时长和失败堆栈。
- `logs/unittest.log`：原始输出，保留 warning，不用 shell tail 掩盖退出码。
- `cases/*.json`：页面步骤、实际断言、执行器（模拟/真实 Pi）、URL、时间、截图与标注坐标。
- `raw/*.png`：原始浏览器截图，禁止覆盖；失败截图同样保留。
- `annotated/*.svg` / `*.png`：原图的单独副本加编号红框，不修改原图。
- `logs/*.snapshot.txt`：页面可访问性快照，不得冒充截图。
- `coverage.json`：每项需求到实际执行测试 ID 的映射、范围限制和缺口。
- `report.html` / `summary.json` / `checksums.json`：报告、真实结论和证据完整性校验。

原始截图及会话/日志默认留在本地忽略目录，可能含路径或对话；公开分享前另作脱敏副本，不能上传凭据。没有安全清理策略前不自动删除历史 run。

## 命令

1. 初始化新 run：

```sh
python3 tests/qa/evidence.py init --label "本轮验收目的"
```

2. 将输出路径作为 `--run` 输入，运行完整测试（每 run 只能写一份，重测新建 run）：

```sh
python3 tests/qa/evidence.py suite --run <绝对run目录>
```

3. 独立 QA 服务（只绑定 127.0.0.1，不占原有 8199，不读取/改动原有会话）：

```sh
python3 tests/qa/evidence.py serve --run <绝对run目录> --port 8280 --pi <真实Pi绝对路径>
```

8280 是真实产品页面+模拟 RPC，8281 才是真实 Pi。协议桩只验证展示/状态，不证明 provider 或集群执行成功。真实 Pi 的 allow-no-isolation 冒烟仅作本地可信测试，不证明沙箱隔离。

4. 读取浏览器指南并在同一目标空间核验页面/稳定选择器，然后运行：

```sh
ego-browser skill
python3 tests/qa/evidence.py browser --run <绝对run目录> --space-id <已观察空间ID> --page-label <已观察页面标签> --fixture-url http://127.0.0.1:8280 --real-url http://127.0.0.1:8281
```

截图失败时遵循当前浏览器指南，不循环重试或另开空间绕过；将截图引擎异常记为阻塞。`--no-screenshots` 只允许诊断 DOM/API，所有原本成功的页面项降为 EVIDENCE_MISSING，不算视觉验收通过。

5. 生成报告：

```sh
python3 tests/qa/evidence.py report --run <绝对run目录>
```

SVG 标注为纯标准库、包含真实 PNG 的自包含副本；macOS 可用 Swift/AppKit 生成 PNG 标注副本。编译或转换失败时保留 SVG 并报告错误，不丢原图。

## 必须通过的发布门槛

- P0 场景无 FAIL/ERROR/NOT_RUN/NOT_IMPLEMENTED/EVIDENCE_MISSING。
- 页面场景有原图、标注图、断言和步骤；后端场景有日志/状态证据，不能用截图代替事务或并发证明。
- 修复后的新 run 重新跑相关单元+HTTP+真实页面；旧失败 run 保留并关联，不篡改历史。
- 真实多机至少完成 claim→Pi执行→心跳→日志/会话/结果传回、取消、断网和重启演练后，才讨论集群就绪。
- 资源泄漏警告、测试脚本自身错误和截图采集阻塞必须被列出，不能只展示绿色测试总数。

## 已修复项与未完成边界

- 详情模型 onchange 已只更新思考级别，不再按旧 task.piModel 重建并复位选择；真实页面函数有 Node 行为回归，深链模型目录延迟到达时补齐控制台。
- 启动窗口取消、无管道不得伪报控制成功、终态拒绝晚到 RPC 和子进程管道释放均有单机专项测试；会话管理与日志重启恢复由协议桩验证。
- 真实本机 HTTP/SSE 已覆盖 snapshot、task_created/update/log/finished；旧长会话状态停滞尚未定根因，最小页面流程通过不能替代长任务和断网重连验收。
- 终态压缩被拒绝属于预期结果，页面测试等待反馈再断言；短会话压缩返回明确拒绝，不得仅凭 compaction_start/end 判压缩成功。拒绝日志自测不证明真实 Pi 不会中断当前回合。
- 真实 Pi 的 follow-up 必须检查 assistant text，不得把请求或 queue_update 中包含标记认作模型已回复；切换模型后的实际生成和长会话压缩成功仍未完成验收。
- 截图调用曾在静态对照页成功，重复超时后静态页也失败，不能据此认定特定 CSS 或产品根因。缺少真实产品原图/标注的场景继续标 EVIDENCE_MISSING，控制探针不得冒充验收截图。
- `report_index.html`、`screenshot_diagnosis.json`、`current_controls_result.json` 为本机历史诊断产物，不随源码发布；其中未交叉验证的结论不可当作发布依据。
