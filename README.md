# pi-agent 浏览器调度台扩展包 v1.5.2（Linux aarch64 / KylinOS V10）

适用于 KylinOS V10 aarch64 目标机，完全离线部署。调度器基于 Python 标准库，前端为单文件静态页。

## 前置条件

- 必须先安装基础包 `pi-offline-v1.5.2-kylin-aarch64.tar.gz` 和 Python 扩展包 `pi-python-ext-v1.5.2-kylin-aarch64.tar.gz`。
- 三包使用相同 `PI_PREFIX`（默认 `~/.local/pi`）；安装顺序：基础包 → Python 扩展包 → 本包。
- 安装脚本要求 Linux/aarch64，并要求同一前缀下已有可执行 `pi` 与 `python/bin/python3`。

## 包内容

| 路径 | 说明 |
|---|---|
| `runtime/scheduler.py` | 调度器：worker × `pi --mode rpc`、HTTP/SSE/REST |
| `runtime/static/index.html` | 单文件浏览器页面 |
| `runtime/PAYLOAD_SHA256SUMS` | 相对 `runtime/` 的载荷校验清单 |
| `install.sh` | 一键离线安装脚本 |

## 安装

按实际发布包解包后执行 `./install.sh`；系统级安装使用 `sudo PI_PREFIX=/opt/pi ./install.sh`，前缀必须与基础包和 Python 扩展包一致。候选包名和解包目录名不作为稳定契约。

## 安装脚本做什么

1. 校验 Linux/aarch64 与基础包、Python 扩展包的前置条件。
2. 安装前检查 `runtime/scheduler.py`、`runtime/static/index.html` 和 `runtime/PAYLOAD_SHA256SUMS`，并按清单校验载荷；`sha256sum` 不可用时回退到 `shasum -a 256`。
3. 在临时 `staging` 复制载荷，完成编译与导入检查后才替换 `$PREFIX/web-ext`；旧目录移入 staging 仅表示安装路径被替换，不承诺自动回滚或备份保留。
4. 安装后验证失败会以错误信息退出（非零码），不再静默放行。
5. 不写 shell 环境、不注入 `settings.json`，也没有 `PI_WRITE_ENV` 开关。

## 启动调度器

```bash
~/.local/pi/python/bin/python3 ~/.local/pi/web-ext/scheduler.py \
    --workers 4 --port 8199 \
    --state-dir ~/pi-web-state \
    --workdir /path/to/your/workspace
```

可用 `--host`、`--token`、`--canonical-host` 等参数控制远程访问；同名环境变量见脚本帮助。工程严谨模式注入的是提示词纪律，不是沙箱或安全边界；默认只读审计，外发与持久化变更需 owner 许可。

其它参数：

- `--allow-no-isolation`：目标机未安装 bubblewrap（`bwrap`，Linux 只读审计隔离依赖）时，调度器启动任务会报 `IsolationUnavailable`；使用该参数可显式降级为无隔离运行——明确这不是安全边界，仅用于排障或受控环境。
- `--allow-net-host host:port`：macOS 沙箱下放行指定模型网关 host:port；默认不放行任何网络。
- `--task-timeout-seconds N`：任务总超时秒数；`0` 表示不限时。

## 页面能力

- 提交任务、实时查看日志与工具调用、插入 steer、追加 follow_up、中止任务。
- 时间线追踪、性能指标与工具/skill 使用清单；进程级 CPU/RSS 采样依赖 Linux `/proc`。
- 会话归档/恢复、置顶、重命名、删除与重启恢复；删除不可撤销。
- 主题三态循环与本地偏好存储。

## 验证（部署后在目标机执行）

```bash
~/.local/pi/python/bin/python3 -m py_compile ~/.local/pi/web-ext/scheduler.py
cd ~/.local/pi/web-ext && (sha256sum -c PAYLOAD_SHA256SUMS || shasum -a 256 -c PAYLOAD_SHA256SUMS)
curl -s http://127.0.0.1:8199/api/stats
```

目标机 aarch64/银河麒麟 V10 的安装与浏览器链路仍为 `PENDING_VERIFICATION`。

## 故障排查

| 现象 | 处理 |
|---|---|
| 找不到 pi 可执行文件 | 用 `--pi` 指定，或确认基础包装在同一前缀 |
| Python 问题 | 用 `$PREFIX/python/bin/python3 -VV` 检查内嵌 Python |
| 页面打不开 | 检查端口与 `--host`；跨机访问需显式 host 与 token |
| 401 unauthorized | 页面地址或请求带正确 token |
| 任务启动报 `IsolationUnavailable` | 目标机未装 bubblewrap（`bwrap`，Linux 只读审计隔离依赖）；安装 bwrap，或用 `--allow-no-isolation` 显式降级（不是安全边界） |
| 卸载 | 删除 `$PREFIX/web-ext` 与运行态 `--state-dir` |

## 与基础包的关系 / 扩展机制

本扩展只依赖基础包和 Python 扩展包的前缀布局，不修改其文件。各包独立解包、安装、卸载，互不覆盖。

详细验证记录见 `NOTES.md`。
