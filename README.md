# pi-web-ext — pi 编码 Agent 的浏览器调度台

把 pi coding agent 的 RPC 模式包装成**多 agent 并行任务队列 + 浏览器控制台**。纯 Python 3 标准库实现（零第三方依赖），前端为单文件静态页（无构建、无外链），面向完全离线的内网部署（Linux aarch64 / 银河麒麟 V10 实证，其他 Linux 亦可）。

```text
浏览器(单文件 index.html) ──HTTP/SSE──> scheduler.py ──stdin/stdout JSONL──> pi --mode rpc × N
                                       (纯标准库)                 (每 worker 一个子进程 = 1 个 agent)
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
- **健壮性**：收尾证据采集 4s 预算防阻塞、任务级总超时、HTTP 请求体 1MB 上限、SSE 队列溢出降级、SQLite WAL + 幂等迁移、token 不进 URL（Bearer）

## 安装与启动

```bash
# 需要本机已有 pi 可执行文件；调度器用任意 Python 3.10+ 运行
python3 runtime/scheduler.py \
    --pi ~/.local/pi/pi \
    --workers 4 --port 8199 \
    --state-dir ~/pi-web-state \
    --workdir /path/to/your/workspace
# 浏览器打开 http://127.0.0.1:8199/
```

远程访问需 `--host 0.0.0.0 --token <token> --canonical-host <对外host>`（fail-closed：无 token 非回环监听拒绝启动；带 Origin/Referer 的写请求强制同源校验）。

### 导入 pi 历史会话

```bash
python3 runtime/pi-session-import.py --scheduler-state ~/pi-web-state [--dry-run]
# 重启调度器后，原生 pi 会话出现在页面，可搜索/归档/续接
```

## 测试

```bash
python3 -m unittest discover -s tests -p 'test_*.py'
```

101 项测试：RPC 协议对齐、resume 幂等/安全、隔离 fail-closed、证据门禁、任务超时、HTTP 上限等。macOS 沙箱路径与 Linux bwrap 路径分别有单测覆盖。

## 已知边界

- aarch64/银河麒麟 V10 真机验收未完成（开发在 macOS，隔离路径有单测 + 真实 pi 端到端验证）
- 只读审计的 bwrap 隔离依赖内核 user namespace 策略；部分容器/受限内核会拒绝，可用 `--allow-no-isolation` 降级
- 详细验证记录见 `NOTES.md`

## 致谢

设计参考了 [yetone/magpie](https://github.com/yetone/magpie)（MIT）的 span 观测模型与 [NousResearch/hermes-agent](https://github.com/NousResearch/hermes-agent)（MIT）的会话管理范式，全部代码按纯标准库/离线约束重写，未复制其代码。

## License

MIT（见 LICENSE）；`runtime/bwrap-aarch64/` 内的第三方二进制沿用其上游许可，来源与哈希见 `runtime/bwrap-aarch64/SOURCE.md`。
