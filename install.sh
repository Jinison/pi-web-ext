#!/usr/bin/env bash
# pi-agent v1.5.2 扩展包安装脚本：浏览器调度台（多 agent 并行）— Linux aarch64 / 银河麒麟 V10
# 前置条件：基础包（pi 本体）与 Python 扩展包（内嵌 CPython）均已安装到同一目录（默认 ~/.local/pi），
# 安装顺序：pi-offline → pi-python-ext → 本包。
# 本扩展把「前端调度台」装进 $PREFIX/web-ext/：调度器启动 N 个 worker，每个持有一个
# `pi --mode rpc` 子进程；浏览器页面经 SSE 实时看进度，可运行中插入（steer）/ 结束后追加（follow_up）/ 中止。
# 用法:
#   ./install.sh                           # 扩展到 ~/.local/pi（推荐，与其它包同前缀）
#   sudo PI_PREFIX=/opt/pi ./install.sh    # 系统级安装（前缀须与基础包/Python 扩展包一致）
# 环境变量:
#   PI_PREFIX  安装目录（默认 ~/.local/pi）
# 本扩展不做任何 env 写入：调度器由内嵌 Python 直接运行、用绝对路径调用 pi，浏览器访问 HTTP 端口。
# 无 PI_WRITE_ENV 开关 —— 没有任何需要暴露到交互 shell 的工具；机器环境零改动。
set -euo pipefail

PKG_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PREFIX="${PI_PREFIX:-$HOME/.local/pi}"

info()  { printf '\033[1;32m[pi-web-ext]\033[0m %s\n' "$*"; }
warn()  { printf '\033[1;33m[pi-web-ext]\033[0m %s\n' "$*"; }
die()   { printf '\033[1;31m[pi-web-ext]\033[0m %s\n' "$*" >&2; exit 1; }

# ---------- 1. 目标平台检查 ----------
os_name="$(uname -s)"
[ "$os_name" = "Linux" ] || die "本扩展仅支持 Linux，当前为 $os_name"
arch="$(uname -m)"
[ "$arch" = "aarch64" ] || die "本扩展仅支持 Linux/aarch64，当前为 $arch"
info "目标平台检查通过: $os_name/$arch"

# ---------- 2. 前置检查：基础包 + Python 扩展包必须先装 ----------
[ -x "$PREFIX/pi" ] || die "未检测到基础包: $PREFIX/pi 不存在。
请先安装基础包 pi-offline-v1.5.2-kylin-aarch64.tar.gz（用相同的 PI_PREFIX）。"
info "检测到基础包: $PREFIX/pi"

[ -x "$PREFIX/python/bin/python3" ] || die "未检测到 Python 扩展包: $PREFIX/python/bin/python3 不存在。
调度器须由内嵌 Python 运行，请先安装 pi-python-ext-v1.5.2-kylin-aarch64.tar.gz（用相同的 PI_PREFIX）。"
info "检测到 Python 扩展包: $PREFIX/python/bin/python3"

# ---------- 3. 载荷检查（全部通过后才触碰 live prefix） ----------
[ -f "$PKG_DIR/runtime/scheduler.py" ] || die "载荷缺失: runtime/scheduler.py"
[ -f "$PKG_DIR/runtime/static/index.html" ] || die "载荷缺失: runtime/static/index.html"
[ -f "$PKG_DIR/runtime/PAYLOAD_SHA256SUMS" ] || die "载荷缺失: runtime/PAYLOAD_SHA256SUMS"
if command -v sha256sum >/dev/null 2>&1; then
	(cd "$PKG_DIR/runtime" && sha256sum -c --quiet PAYLOAD_SHA256SUMS) || die "PAYLOAD_SHA256SUMS 校验失败"
else
	(cd "$PKG_DIR/runtime" && shasum -a 256 -c --quiet PAYLOAD_SHA256SUMS) || die "PAYLOAD_SHA256SUMS 校验失败"
fi
info "载荷检查通过"

# ---------- 4. 在临时 staging 完成复制和验证，成功后才安装到 live prefix ----------
STAGE_ROOT="$(mktemp -d "${TMPDIR:-/tmp}/pi-web-ext.XXXXXX")"
cleanup() { rm -rf "$STAGE_ROOT"; }
trap cleanup EXIT
mkdir -p "$STAGE_ROOT/web-ext"
cp -R "$PKG_DIR/runtime/." "$STAGE_ROOT/web-ext/"
PY="$PREFIX/python/bin/python3"
[ -x "$PY" ] || die "未检测到 Python 扩展包: $PY"
"$PY" -m py_compile "$STAGE_ROOT/web-ext/scheduler.py" || die "scheduler.py 编译失败"
"$PY" -I -c "import sys; sys.path.insert(0, '$STAGE_ROOT/web-ext'); import scheduler" || die "scheduler 模块导入失败"
mkdir -p "$PREFIX"
if [ -e "$PREFIX/web-ext" ]; then
	mv "$PREFIX/web-ext" "$STAGE_ROOT/previous-web-ext"
fi
mv "$STAGE_ROOT/web-ext" "$PREFIX/web-ext"
info "载荷已验证并安装: scheduler.py static/ PAYLOAD_SHA256SUMS → $PREFIX/web-ext"

# ---------- 5. 机器环境零改动（本扩展无 env 写入步骤，故无 PI_WRITE_ENV 开关） ----------
# 调度器命令示例: $PREFIX/python/bin/python3 $PREFIX/web-ext/scheduler.py --workers N --port 8199
# 不写 ~/.bashrc / /etc/profile.d；不导出 PATH / PYTHONHOME 等任何全局变量；
# 不注入 settings.json（调度器经 stdin/stdout 直接驱动 pi，不经 bash 工具链）。

# ---------- 6. 验证 ----------
info "验证扩展安装:"
PY="$PREFIX/python/bin/python3"
SCHED="$PREFIX/web-ext/scheduler.py"

if "$PY" -m py_compile "$SCHED"; then
	info "  scheduler.py 语法/字节码编译 OK"
else
	die "  scheduler.py 编译失败"
fi
[ -f "$PREFIX/web-ext/static/index.html" ] && info "  static/index.html 存在" || die "  static/index.html 缺失"

# 包内 bwrap payload（linux-aarch64，GLIBC_2.17）：存在则校验可执行与依赖库齐全
if [ -f "$PREFIX/web-ext/bwrap-aarch64/bwrap" ]; then
	chmod 755 "$PREFIX/web-ext/bwrap-aarch64/bwrap" 2>/dev/null || true
	[ -x "$PREFIX/web-ext/bwrap-aarch64/bwrap" ] \
		&& info "  包内 bwrap 存在（目标机免装 bubblewrap）" \
		|| die "  包内 bwrap 不可执行（权限或架构问题）"
	for lib in libcap.so.2 libselinux.so.1 libpcre.so.3; do
		[ -f "$PREFIX/web-ext/bwrap-aarch64/$lib" ] || die "  包内 bwrap 依赖缺失: $lib"
	done
	info "  包内 bwrap 依赖库齐全（libcap/libselinux/libpcre）"
else
	warn "  未发现包内 bwrap（runtime/bwrap-aarch64/）：只读审计将依赖系统 bubblewrap 或 --allow-no-isolation"
fi

if command -v sha256sum >/dev/null 2>&1; then
	(cd "$PREFIX/web-ext" && sha256sum -c --quiet PAYLOAD_SHA256SUMS) \
		&& info "  PAYLOAD_SHA256SUMS 校验通过" || die "  PAYLOAD_SHA256SUMS 校验失败"
else
	(cd "$PREFIX/web-ext" && shasum -a 256 -c PAYLOAD_SHA256SUMS) \
		&& info "  PAYLOAD_SHA256SUMS 校验通过" || die "  PAYLOAD_SHA256SUMS 校验失败"
fi

# 运行级冒烟：仅验证模块可导入（http.server / dataclasses / queue 等 stdlib 齐全），不启动服务
if "$PY" -I -c "import sys; sys.path.insert(0, '$PREFIX/web-ext'); import scheduler; print('  scheduler 模块导入 OK')"; then
	info "  scheduler 模块导入 OK（http.server/queue/dataclasses 原生可用）"
else
	die "  scheduler 模块导入失败：请用 $PY -VV 检查内嵌 Python 可用性（见 python-ext/NOTES.md）"
fi

cat <<EOF

浏览器调度台扩展安装完成。要点：
  - 调度器: $PREFIX/web-ext/scheduler.py（由 $PREFIX/python/bin/python3 运行，
    stdin/stdout JSONL 直驱 pi RPC，零第三方依赖）
  - 并行度: --workers N 启动 N 个 worker，每个独占一个 pi --mode rpc 子进程 = N 个真正并行 agent
  - 启动  : $PY $SCHED --workers 4 --port 8199 --state-dir ~/pi-web-state --workdir /path/to/workspace
  - 页面  : 浏览器打开 http://<本机IP>:<port>/（默认仅监听 127.0.0.1；远程可 --host 0.0.0.0 --token xxx --canonical-host <对外host>，否则带 Origin/Referer 的写请求会 403）
  - 控制  : 运行中插入（steer）/ 结束后追加（follow_up）/ 中止（abort），SSE 实时进度
  - 会话隔离: 每任务独立 --session-dir + 独立 cwd，多 agent 并行互不碰撞
  - 机器零改动: 未写 ~/.bashrc、/etc/profile.d，未导出任何全局变量（含 PYTHONHOME）
  - 卸载  : 删除 $PREFIX/web-ext 即可，机器其余部分零影响
EOF