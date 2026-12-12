#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""pi-web-ext GenUI：声明式动态界面（prompt-first / 组件目录白名单）。

设计对齐 A2UI 思想的「prompt-first」模式（模型在回复文本中内嵌 UI 规格），
但协议按本项目「零依赖、纯标准库、离线」约束独立实现：

  - 模型输出 ```` ```ui ```` 围栏包裹的 JSON 规格（surface 列表）；
  - 解析器只接受 **组件目录白名单** 内的组件类型与字段（声明式数据，非可执行代码）；
  - 校验器做结构/尺寸/深度防御（防注入膨胀），不渲染任意 HTML/JS；
  - 前端按目录渲染原生 DOM 控件；用户操作经 `/api/tasks/{id}/ui-action`
    以结构化数据回传调度器（UI actions are data, not trusted agent instructions）。

安全边界：
  - 字符串一律原样转义（前端 textContent / value 赋值，不走 innerHTML）；
  - 组件类型 / 字段名 / action 名全部白名单；越界即整条 surface 丢弃并记录 warn；
  - 深度 / 数量 / 长度上限防规格炸弹；JSON 解析失败静默降级为纯文本展示。
"""

from __future__ import annotations

import json
import math
from typing import Any, Optional

# ---------------- 组件目录（白名单；新增组件 = 目录项 + 前端渲染器） ----------------
# 字段类型：str / strlist / itemlist / strmatrix / numlist
#   strlist: list[str]；itemlist: list[{label, value}]（value 为字符串化字面量）
#   strmatrix: list[list[str]]；numlist: list[有限数值]
CATALOG: dict[str, dict[str, str]] = {
    # 布局容器
    "Card": {"title": "str"},
    "Row": {},
    # 展示
    "Text": {"text": "str"},
    "Metric": {"label": "str", "value": "str"},
    "Table": {"columns": "strlist", "rows": "strmatrix"},
    "Chart": {"kind": "str", "labels": "strlist", "values": "numlist", "unit": "str"},
    # 交互（操作经 action 结构化回传）
    "Button": {"label": "str", "action": "str"},
    "Choice": {"label": "str", "action": "str", "options": "itemlist"},
    "Input": {"label": "str", "action": "str", "placeholder": "str"},
}

MAX_SPEC_BYTES = 64 * 1024          # 单条 ```ui 围栏体积上限
MAX_SURFACES = 4                    # 单次回复最多 surface 数
MAX_NODES = 64                      # 单 surface 组件节点上限
MAX_DEPTH = 6                       # children 嵌套深度上限
MAX_TEXT = 2_000                    # 单字符串字段上限
MAX_LIST = 24                       # options / children / chart points 上限
MAX_COLUMNS = 12                     # Table 最大列数
MAX_ROWS = 24                        # Table 最大行数
MAX_CELL_TEXT = 500                  # Table 单元格最大长度
MAX_ACTION = 64                     # action 名上限

UI_FENCE = "```ui"

SENTINEL_FIELD = "spec"             # 规格根键：{"spec": {"surfaces": [...]}}


class SpecError(ValueError):
    """UI 规格非法（附原因；不携带原文，避免回显注入）。"""


def extract_ui_specs(text: str) -> list[tuple[str, str]]:
    """从一段 assistant 文本中抽取所有 ```ui 围栏，返回 [(fence_body, rest_prefix)]。

    只识别行首 ```ui 开栏与行首 ``` 闭栏；未闭合围栏忽略（流式尾部无害）。
    """
    if not text or UI_FENCE not in text:
        return []
    specs: list[tuple[str, str]] = []
    lines = text.split("\n")
    i = 0
    consumed = 0  # 已扫描到的字符偏移（用于切出围栏前缀）
    while i < len(lines):
        line = lines[i]
        stripped = line.strip()
        if stripped.startswith(UI_FENCE):
            prefix = "\n".join(lines[consumed:i])
            body_lines: list[str] = []
            j = i + 1
            closed = False
            while j < len(lines):
                if lines[j].strip() == "```":
                    closed = True
                    break
                body_lines.append(lines[j])
                j += 1
            if closed:
                specs.append(("\n".join(body_lines), prefix))
                consumed = j + 1
                i = j + 1
                continue
            # 未闭合：流式中途，忽略剩余
            break
        i += 1
    return specs


def _check_str(value: Any, *, field: str, max_len: int = MAX_TEXT) -> str:
    if not isinstance(value, str):
        raise SpecError(f"{field} 必须是字符串")
    if len(value) > max_len:
        raise SpecError(f"{field} 超长（>{max_len}）")
    return value


def _check_number(value: Any, *, field: str) -> int | float:
    # bool 是 int 的子类，但不能作为图表数据接受。
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise SpecError(f"{field} 必须是数值")
    number = float(value)
    if not math.isfinite(number):
        raise SpecError(f"{field} 必须是有限数值")
    return value


def _validate_component(node: Any, *, depth: int, count: list[int]) -> dict[str, Any]:
    """递归校验单组件节点；非法即抛 SpecError（整条 surface 丢弃）。"""
    if depth > MAX_DEPTH:
        raise SpecError(f"嵌套超过 {MAX_DEPTH} 层")
    count[0] += 1
    if count[0] > MAX_NODES:
        raise SpecError(f"组件节点超过 {MAX_NODES} 个")
    if not isinstance(node, dict):
        raise SpecError("组件必须是对象")
    ctype = node.get("type")
    if not isinstance(ctype, str) or ctype not in CATALOG:
        raise SpecError(f"未知组件类型: {type(ctype).__name__}")
    spec: dict[str, Any] = {"type": ctype}
    fields = CATALOG[ctype]
    for name, ftype in fields.items():
        if name not in node or node[name] is None:
            continue
        value = node[name]
        if ftype == "str":
            spec[name] = _check_str(value, field=name)
        elif ftype == "strlist":
            if not isinstance(value, list) or len(value) > MAX_LIST:
                raise SpecError(f"{name} 必须是 ≤{MAX_LIST} 的字符串列表")
            spec[name] = [_check_str(v, field=f"{name}[]") for v in value]
        elif ftype == "itemlist":
            if not isinstance(value, list) or not value or len(value) > MAX_LIST:
                raise SpecError(f"{name} 必须是 1~{MAX_LIST} 个 label/value 项")
            items: list[dict[str, str]] = []
            for item in value:
                if not isinstance(item, dict):
                    raise SpecError(f"{name} 项必须是对象")
                label = _check_str(item.get("label"), field=f"{name}.label", max_len=200)
                iv = item.get("value", label)
                items.append({
                    "label": label,
                    "value": _check_str(iv, field=f"{name}.value", max_len=200),
                })
            spec[name] = items
        elif ftype == "strmatrix":
            if not isinstance(value, list) or not value or len(value) > MAX_ROWS:
                raise SpecError(f"{name} 必须是 1~{MAX_ROWS} 行")
            matrix: list[list[str]] = []
            for row_index, row in enumerate(value):
                if not isinstance(row, list) or len(row) > MAX_COLUMNS:
                    raise SpecError(f"{name}[{row_index}] 列数非法")
                matrix.append([
                    _check_str(cell, field=f"{name}[{row_index}][]", max_len=MAX_CELL_TEXT)
                    for cell in row
                ])
            spec[name] = matrix
        elif ftype == "numlist":
            if not isinstance(value, list) or not value or len(value) > MAX_LIST:
                raise SpecError(f"{name} 必须是 1~{MAX_LIST} 个数值")
            spec[name] = [_check_number(number, field=f"{name}[]") for number in value]
        else:  # pragma: no cover - 目录枚举受控
            raise SpecError(f"字段类型未定义: {ftype}")
    if ctype == "Table":
        columns = spec.get("columns")
        rows = spec.get("rows")
        if not columns or not rows:
            raise SpecError("Table 需要 columns 和 rows")
        if len(columns) > MAX_COLUMNS:
            raise SpecError(f"Table 列数超过 {MAX_COLUMNS}")
        if any(len(row) != len(columns) for row in rows):
            raise SpecError("Table 每行列数必须与 columns 一致")
    if ctype == "Chart":
        kind = spec.get("kind")
        if kind not in ("bar", "line"):
            raise SpecError("Chart kind 必须是 bar 或 line")
        labels = spec.get("labels")
        values = spec.get("values")
        if not labels or not values or len(labels) != len(values):
            raise SpecError("Chart labels 和 values 长度必须一致且非空")
        if len(values) > MAX_LIST:
            raise SpecError(f"Chart 数据点超过 {MAX_LIST}")
    if "action" in spec:
        _check_str(spec["action"], field="action", max_len=MAX_ACTION)
        if not spec["action"].strip():
            raise SpecError("action 不能为空白")
    children = node.get("children")
    if children is not None:
        if not isinstance(children, list) or len(children) > MAX_LIST:
            raise SpecError(f"children 必须是 ≤{MAX_LIST} 的组件列表")
        spec["children"] = [
            _validate_component(child, depth=depth + 1, count=count) for child in children
        ]
    return spec


def parse_ui_spec(body: str) -> Optional[dict[str, Any]]:
    """解析并校验一条 ```ui 围栏内容；非法返回 None（原因写入 stderr 由调用方记录）。"""
    if not body or not body.strip():
        return None
    if len(body.encode("utf-8", "replace")) > MAX_SPEC_BYTES:
        return None
    try:
        obj = json.loads(body)
    except (json.JSONDecodeError, UnicodeDecodeError):
        return None
    if not isinstance(obj, dict):
        return None
    payload = obj.get(SENTINEL_FIELD)
    if not isinstance(payload, dict):
        return None
    surfaces_raw = payload.get("surfaces")
    if not isinstance(surfaces_raw, list) or not surfaces_raw:
        return None
    if len(surfaces_raw) > MAX_SURFACES:
        return None
    surfaces: list[dict[str, Any]] = []
    for item in surfaces_raw:
        if not isinstance(item, dict):
            return None
        sid = item.get("id")
        if not isinstance(sid, str) or not sid.strip() or len(sid) > 64:
            return None
        title = item.get("title", "")
        if not isinstance(title, str) or len(title) > 200:
            return None
        root = item.get("root")
        if root is None:
            return None
        count = [0]
        try:
            root_v = _validate_component(root, depth=0, count=count)
        except SpecError:
            return None
        surfaces.append({"id": sid.strip()[:64], "title": title[:200], "root": root_v})
    return {"surfaces": surfaces}


def format_ui_log(surface: dict[str, Any]) -> str:
    """surface 的纯文本摘要（日志行 / 快照展示用；不渲染 HTML）。"""
    title = surface.get("title") or surface.get("id", "")
    return f"UI 组件 {title or surface.get('id', '')}"
