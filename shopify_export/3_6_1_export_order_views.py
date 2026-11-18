"""Config-driven Shopify Order exports for Console Core."""

from __future__ import annotations

import csv
import ipaddress
import json
import os
import random
import re
import tempfile
import time
import uuid
from collections import Counter
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Optional
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

import requests

from shopify_ops import config_fields


MODULE_PATH = "shopify_export.3_6_1_export_order_views"
MODULE_VERSION = "2026-11-18-order-views-v4"
DEFAULT_JOB_NAME = "export_order_views"

CUSTOMER_MATCH_VIEW = "V_ORDER_CUSTOMER_MATCH"
EMAIL_FIELD = "ORDER|core.email"
IP_FIELD = "ORDER|core.client_ip"
TIMESTAMP_FIELD = "ORDER|core.created_at"
ORDER_PATH = re.compile(r"order(?:\.[_A-Za-z][_0-9A-Za-z]*)+")
EMAIL_PATTERN = re.compile(r"[^@\s]+@[^@\s]+")
RETRYABLE_HTTP = {429, 500, 502, 503, 504}


class OrderExportError(RuntimeError):
    def __init__(self, message, *, result=None):
        super().__init__(message)
        self.result = result


def _sheets_error_status(exc: BaseException) -> Optional[int]:
    response = getattr(exc, "response", None)
    status = getattr(response, "status_code", None)
    if status is None:
        status = getattr(response, "status", None)
    try:
        return int(status) if status is not None else None
    except Exception:
        return None

def _exception_chain_text(exc: BaseException) -> str:
    """Return a compact lower-case description of an exception chain."""
    parts = []
    seen = set()
    cur: Optional[BaseException] = exc
    while cur is not None and id(cur) not in seen:
        seen.add(id(cur))
        parts.append(type(cur).__name__)
        parts.append(str(cur))
        cur = getattr(cur, "__cause__", None) or getattr(cur, "__context__", None)
    return " | ".join(parts).lower()

def _is_retryable_sheets_error(exc: BaseException) -> bool:
    """Retry transient Google Sheets HTTP/network failures."""
    status = _sheets_error_status(exc)
    if status == 429 or status in {500, 502, 503, 504}:
        return True

    text = _exception_chain_text(exc)
    if "certificate_verify_failed" in text or "certificate verify failed" in text:
        return False
    if status is not None and 400 <= status < 500:
        return False
    retry_tokens = (
        # quota / transient API failures
        "resource_exhausted",
        "ratelimitexceeded",
        "userratelimitexceeded",
        "rate limit exceeded",
        "quota exceeded",
        "too many requests",
        # transport failures seen through requests / urllib3 / http.client
        "connectionerror",
        "ssleoferror",
        "unexpected_eof_while_reading",
        "protocolerror",
        "remotedisconnected",
        "remote end closed connection without response",
        "connection aborted",
        "connection reset",
        "connection broken",
        "max retries exceeded",
        "readtimeout",
        "connecttimeout",
        "read timed out",
        "connect timed out",
        "temporarily unavailable",
    )
    return any(token in text for token in retry_tokens)


def _progress(message):
    print(f"[Orders] {message}", flush=True)


def _error_name(exc):
    status = _sheets_error_status(exc)
    return f"HTTP {status}" if status is not None else type(exc).__name__


def with_sheets_retry(operation, *, action, max_attempts=5):
    """沿用 Product View 的异常识别，在读取边界处理断连与配额等待。"""
    for attempt in range(1, max_attempts + 1):
        try:
            return operation()
        except Exception as exc:
            if not _is_retryable_sheets_error(exc) or attempt == max_attempts:
                raise
            status = _sheets_error_status(exc)
            is_quota = status == 429 or any(
                token in _exception_chain_text(exc)
                for token in ("quota", "resource_exhausted", "rate limit", "ratelimit")
            )
            delay = 60.0 if is_quota else min(2 ** (attempt - 1), 16.0) + random.random()
            _progress(f"{action} 重试 {attempt}/{max_attempts}，{_error_name(exc)}，等待 {delay:.1f} 秒")
            time.sleep(delay)


def resolve_runtime_context(**kwargs):
    return with_sheets_retry(
        lambda: config_fields.resolve_runtime_context(**kwargs),
        action="读取 Workspace Registry 与项目配置",
    )


@dataclass(frozen=True)
class OrderView:
    view_id: str
    label: str
    worksheet: str
    columns: list[tuple[str, str]]
    paths: dict[str, tuple[str, ...]]
    filters: dict[str, list[Any]]
    filter_mode: str


def _read_views(config, view_ids: list[str]) -> list[OrderView]:
    read_rows = config_fields._rows_as_dicts
    tabs = read_rows(config.worksheet("Cfg__ExportTabs"))
    definitions: dict[str, dict[str, str]] = {}
    for row in read_rows(config.worksheet("Cfg__Fields")):
        field_id = row.get("field_id", "")
        if field_id.startswith("ORDER|"):
            if field_id in definitions:
                raise OrderExportError(f"Duplicate field_id in Cfg__Fields: {field_id}.")
            definitions[field_id] = row

    field_rows = read_rows(config.worksheet("Cfg__ExportTabFields"))
    views = []
    for view_id in view_ids:
        matches = [row for row in tabs if row.get("view_id") == view_id]
        if len(matches) != 1:
            raise OrderExportError(f"Cfg__ExportTabs must contain exactly one row for {view_id}.")
        entries = [row for row in field_rows if row.get("view_id") == view_id]
        views.append(_parse_view(view_id, matches[0], definitions, entries))
    return views


def _parse_view(view_id, tab, definitions, entries) -> OrderView:
    if (tab.get("base_entity_type"), tab.get("layout")) != ("ORDER", "WIDE"):
        raise OrderExportError(f"{view_id} must use base_entity_type=ORDER and layout=WIDE.")
    if tab.get("base_sheet"):
        raise OrderExportError(f"{view_id}: leave base_sheet blank for a Shopify Orders query.")
    label, worksheet = tab.get("target_sheet_label"), tab.get("target_sheet")
    if not label or not worksheet:
        raise OrderExportError(f"{view_id}: set target_sheet_label and target_sheet in Cfg__ExportTabs.")
    if not entries:
        raise OrderExportError(f"Cfg__ExportTabFields has no rows for {view_id}.")

    ordered: list[tuple[int, str, str]] = []
    overrides: dict[str, dict[str, str]] = {}
    for row in entries:
        field_id = row.get("field_id", "")
        if field_id not in definitions:
            raise OrderExportError(f"Missing ORDER field definition in Cfg__Fields: {field_id}.")
        if field_id in overrides:
            raise OrderExportError(f"{view_id} has duplicate field_id: {field_id}.")
        try:
            sequence = int(row.get("seq", ""))
        except ValueError as exc:
            raise OrderExportError(f"{view_id} requires an integer seq for {field_id}.") from exc
        if sequence < 1:
            raise OrderExportError(f"{view_id} requires a positive seq for {field_id}.")
        alias = row.get("alias") or definitions[field_id].get("display_name") or field_id
        overrides[field_id] = row
        ordered.append((sequence, field_id, alias))
    if len({seq for seq, _, _ in ordered}) != len(ordered):
        raise OrderExportError(f"{view_id} has duplicate seq values.")
    if len({alias.casefold() for _, _, alias in ordered}) != len(ordered):
        raise OrderExportError(f"{view_id} has duplicate output aliases.")
    columns = [(field_id, alias) for _, field_id, alias in sorted(ordered)]

    if view_id == CUSTOMER_MATCH_VIEW:
        missing = {EMAIL_FIELD, IP_FIELD, TIMESTAMP_FIELD} - overrides.keys()
        if missing:
            raise OrderExportError(f"{view_id} is missing required fields: {', '.join(sorted(missing))}.")

    try:
        filter_values = json.loads(tab.get("fixed_filters_json") or "{}")
    except ValueError as exc:
        raise OrderExportError(f"{view_id} fixed_filters_json must be valid JSON.") from exc
    if not isinstance(filter_values, dict):
        raise OrderExportError(f"{view_id} fixed_filters_json must be a JSON object.")
    filter_mode = (tab.get("fixed_filter_mode") or "AND").upper()
    if filter_mode not in {"AND", "OR"}:
        raise OrderExportError(f"{view_id}: fixed_filter_mode must be AND or OR.")

    filters = {}
    for field_id, expected in filter_values.items():
        choices = expected if isinstance(expected, list) else [expected]
        if not choices or any(isinstance(option, (dict, list)) for option in choices):
            raise OrderExportError(f"{view_id}: filter {field_id} requires a scalar or a list of scalars.")
        filters[field_id] = choices

    paths = {}
    for field_id in dict.fromkeys([*overrides, *filters]):
        base = definitions.get(field_id)
        if base is None:
            raise OrderExportError(f"{view_id} references an unknown ORDER field: {field_id}.")
        override = overrides.get(field_id, {})
        expr = override.get("expr") or base.get("expr", "")
        field_type = override.get("field_type") or base.get("field_type", "")
        data_type = override.get("data_type") or base.get("data_type", "")
        if field_type.upper() != "RAW" or data_type.lower().startswith("list") or not ORDER_PATH.fullmatch(expr):
            raise OrderExportError(f"Order Views supports RAW scalar order fields. Check {field_id}: {expr!r}.")
        paths[field_id] = tuple(expr.split(".")[1:])
    return OrderView(view_id, label, worksheet, columns, paths, filters, filter_mode)


def _order_selection(paths: list[tuple[str, ...]]) -> str:
    root: dict[str, Any] = {}
    for path in paths:
        node = root
        for piece in path[:-1]:
            child = node.setdefault(piece, {})
            if child is None:
                raise OrderExportError(f"Conflicting GraphQL field paths at {piece!r}.")
            node = child
        if node.setdefault(path[-1], None) is not None:
            raise OrderExportError(f"Conflicting GraphQL field paths at {path[-1]!r}.")

    def render(tree):
        return " ".join(
            field if children is None else f"{field} {{ {render(children)} }}"
            for field, children in tree.items()
        )

    return render(root)


def _get_orders_page(session, url, query, variables, selected_fields):
    for attempt in range(5):
        try:
            response = session.post(url, json={"query": query, "variables": variables}, timeout=60)
        except (requests.ConnectionError, requests.Timeout):
            if attempt == 4:
                raise OrderExportError("Shopify did not respond after five attempts.") from None
        else:
            if response.status_code not in RETRYABLE_HTTP:
                if response.status_code >= 400:
                    raise OrderExportError(f"Shopify Admin API returned HTTP {response.status_code}.")
                try:
                    result = response.json()
                except ValueError:
                    raise OrderExportError("Shopify Admin API returned invalid JSON.") from None
                errors = result.get("errors") or []
                if not errors:
                    connection = (result.get("data") or {}).get("orders")
                    if not isinstance(connection, dict):
                        raise OrderExportError("Shopify response did not include an Orders connection.")
                    warnings = (result.get("extensions") or {}).get("search") or []
                    if any(item.get("warnings") for item in warnings):
                        raise OrderExportError("Shopify reported a search filter warning. Orders were not written.")
                    return connection
                codes = {str((err.get("extensions") or {}).get("code") or "UNKNOWN") for err in errors}
                if codes != {"THROTTLED"}:
                    raise OrderExportError(
                        "Shopify GraphQL rejected the Orders query. "
                        f"Codes: {', '.join(sorted(codes))}. Fields: {selected_fields}. "
                        "Check the API version, read_orders scope and protected field access."
                    )
        if attempt < 4:
            _progress(f"Shopify 请求重试 {attempt + 1}/5，等待 {2 ** attempt} 秒")
            time.sleep(2 ** attempt)
    raise OrderExportError("Shopify remained throttled or unavailable after five attempts.")


def _iter_orders(account, token: str, paths: list[tuple[str, ...]], search: str, page_size: int):
    selection = _order_selection([("id",), *paths])
    query = (
        "query OrderExport($first: Int!, $after: String, $filter: String!) {"
        " orders(first: $first, after: $after, query: $filter, sortKey: CREATED_AT, reverse: true) {"
        f" nodes {{ {selection} }} pageInfo {{ hasNextPage endCursor }} "
        "} }"
    )
    url = f"https://{account['shop_domain']}/admin/api/{account['api_version']}/graphql.json"
    cursor = None
    seen_cursors = set()
    page_count = 0
    total = 0
    with requests.Session() as session:
        session.headers.update({"X-Shopify-Access-Token": token})
        while True:
            variables = {"first": page_size, "after": cursor, "filter": search}
            page = _get_orders_page(session, url, query, variables, selection)
            nodes, page_info = page.get("nodes"), page.get("pageInfo")
            if not isinstance(nodes, list) or not isinstance(page_info, dict) or not isinstance(page_info.get("hasNextPage"), bool):
                raise OrderExportError("Shopify response could not be fully paginated.")
            page_count += 1
            total += len(nodes)
            _progress(f"Shopify 第 {page_count} 页，本页 {len(nodes)} 笔，累计 {total} 笔")
            yield from nodes
            if not page_info["hasNextPage"]:
                return
            cursor = page_info.get("endCursor")
            if not cursor or cursor in seen_cursors:
                raise OrderExportError("Shopify pagination cursor is missing or repeated.")
            seen_cursors.add(cursor)


def _value(order, path):
    for piece in path:
        if order is None:
            return None
        if not isinstance(order, dict) or piece not in order:
            raise OrderExportError(f"Field missing in Shopify response: order.{'.'.join(path)}.")
        order = order[piece]
    if isinstance(order, (dict, list)):
        raise OrderExportError(f"Expected Shopify scalar: order.{'.'.join(path)}.")
    return order


def _format_timestamp(value):
    if not value:
        return ""
    try:
        parsed = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
    except ValueError:
        return ""
    if parsed.tzinfo is None:
        return ""
    return parsed.astimezone(timezone.utc).isoformat().replace("+00:00", "Z")


def _build_rows(orders, view: OrderView):
    rows = []
    counts = Counter()
    seen_orders = set()
    for order in orders:
        counts["fetched"] += 1
        order_id = _value(order, ("id",))
        if not order_id:
            raise OrderExportError("Shopify returned an order without its ID.")
        if order_id in seen_orders:
            counts["duplicate_order"] += 1
            continue
        seen_orders.add(order_id)
        values = {field_id: _value(order, path) for field_id, path in view.paths.items()}
        if view.filters:
            compare = any if view.filter_mode == "OR" else all
            if not compare(values[field_id] in choices for field_id, choices in view.filters.items()):
                counts["filtered_out"] += 1
                continue
        if view.view_id == CUSTOMER_MATCH_VIEW:
            email = str(values[EMAIL_FIELD] or "").strip().lower()
            ip = str(values[IP_FIELD] or "").strip()
            timestamp = _format_timestamp(values[TIMESTAMP_FIELD])
            try:
                address = ipaddress.ip_address(ip) if "%" not in ip else None
            except ValueError:
                address = None
            valid_email = bool(EMAIL_PATTERN.fullmatch(email))
            if not valid_email:
                counts["missing_or_invalid_email"] += 1
            if address is None:
                counts["missing_or_invalid_ip"] += 1
            if not timestamp:
                counts["missing_or_invalid_timestamp"] += 1
            if not valid_email or address is None or not timestamp:
                counts["invalid_customer_match_row"] += 1
                continue
            values.update({EMAIL_FIELD: email, IP_FIELD: str(address), TIMESTAMP_FIELD: timestamp})
        rows.append(["" if values[field_id] is None else str(values[field_id])
                     for field_id, _ in view.columns])
    return rows, dict(counts)


def _column_letter(number):
    result = ""
    while number:
        number, remainder = divmod(number - 1, 26)
        result = chr(65 + remainder) + result
    return result


def _read_target(worksheet, width=None):
    if width is not None and worksheet.row_count > 2000:
        matrix = []
        column = _column_letter(width)
        ranges = [
            f"A{offset + 1}:{column}{min(offset + 2000, worksheet.row_count)}"
            for offset in range(0, worksheet.row_count, 2000)
        ]
        for offset in range(0, len(ranges), 10):
            group = ranges[offset:offset + 10]
            blocks = with_sheets_retry(
                lambda: worksheet.batch_get(group, value_render_option="FORMULA"),
                action=f"分批读取 {worksheet.title}",
            )
            if len(blocks) != len(group):
                raise OrderExportError("目标表分批读取返回的范围数量不完整。")
            for number, block in enumerate(blocks, offset):
                expected = min(2000, worksheet.row_count - number * 2000)
                matrix.extend(list(row) for row in block)
                matrix.extend([] for _ in range(expected - len(block)))
            _progress(f"读取 {worksheet.title}，已检查 {len(matrix)}/{worksheet.row_count} 行")
        return matrix
    return with_sheets_retry(
        lambda: worksheet.get_all_values(value_render_option="FORMULA"),
        action=f"读取目标 {worksheet.title}",
    )


def _managed_matrix(values, width):
    matrix = [list(row[:width]) + [""] * max(0, width - len(row)) for row in values]
    while matrix and not any(str(value) for value in matrix[-1]):
        matrix.pop()
    return matrix


def _write_plan(rows, existing):
    width = len(rows[0])
    old = _managed_matrix(existing, width)
    end_row = max(len(old), len(rows))
    return {
        "range": f"A1:{_column_letter(width)}{end_row}",
        "end_row": end_row,
        "width": width,
        "previous_rows": max(0, len(old) - 1),
        "rows_planned": len(rows) - 1,
        "cols_planned": width,
        "old": old,
    }


def _needs_staging(rows):
    return len(rows) > 2000 or (
        len(json.dumps(rows, ensure_ascii=True).encode("utf-8"))
        + sum(len(row) for row in rows) * 45
    ) > 900_000


def _replace_worksheet(spreadsheet, worksheet, rows, plan, result):
    """一个 batchUpdate 只替换 Config 管理列，分块数据与清理操作一起提交。"""
    if _needs_staging(rows):
        return _replace_large_worksheet(spreadsheet, worksheet, rows, plan, result)
    sheet_id = worksheet.id
    properties = {}
    if plan["end_row"] > worksheet.row_count:
        properties["rowCount"] = plan["end_row"]
    if plan["width"] > worksheet.col_count:
        properties["columnCount"] = plan["width"]
    batch = []
    if properties:
        batch.append({"updateSheetProperties": {
            "properties": {"sheetId": sheet_id, "gridProperties": properties},
            "fields": ",".join(f"gridProperties.{key}" for key in properties),
        }})
    managed_range = {
        "sheetId": sheet_id, "startRowIndex": 0, "endRowIndex": plan["end_row"],
        "startColumnIndex": 0, "endColumnIndex": plan["width"],
    }
    batch.append({"repeatCell": {
        "range": managed_range, "cell": {}, "fields": "userEnteredValue",
    }})
    chunk_size = 2000
    for offset in range(0, len(rows), chunk_size):
        batch.append({"updateCells": {
            "start": {"sheetId": sheet_id, "rowIndex": offset, "columnIndex": 0},
            "fields": "userEnteredValue",
            "rows": [
                {"values": [
                    {"userEnteredValue": {"stringValue": value}} if value else {}
                    for value in row
                ]}
                for row in rows[offset:offset + chunk_size]
            ],
        }})
    # 同一批次完全替换同一范围，重试保持相同的目标与值。
    with_sheets_retry(
        lambda: spreadsheet.batch_update({"requests": batch}),
        action=f"写入 {worksheet.title}",
    )
    return (len(rows) + chunk_size - 1) // chunk_size


def _upload_chunks(rows):
    """每批最多 2000 行，values 请求正文控制在约 1 MB 内。"""
    chunk = []
    size = 256
    offset = 0
    for row in rows:
        row_size = len(json.dumps(row, ensure_ascii=True).encode("utf-8")) + 2
        if row_size > 999_000:
            raise OrderExportError("单行数据超过上传批次容量，请缩小该 view 的字段范围。")
        if chunk and (len(chunk) == 2000 or size + row_size > 999_000):
            yield offset, chunk
            offset += len(chunk)
            chunk, size = [], 256
        chunk.append(row)
        size += row_size
    if chunk:
        yield offset, chunk


def _replace_large_worksheet(spreadsheet, worksheet, rows, plan, result):
    """分批上传隐藏暂存表，最后由 Sheets 服务端复制到固定目标。"""
    stage = None
    batches = 0
    result["phase"] = "SHEET_STAGE"
    result["sheet_status"] = "NOT_WRITTEN"
    result["staging_tab"] = f"_tmp_order_{uuid.uuid4().hex[:16]}"
    result["staging_status"] = "CREATING"
    try:
        # 创建仅执行一次，避免超时后重复创建。创建结果未知时摘要保留名称。
        stage = spreadsheet.add_worksheet(
            title=result["staging_tab"], rows=len(rows), cols=plan["width"],
        )
        result["staging_status"] = "CREATED"
        with_sheets_retry(lambda: spreadsheet.batch_update({"requests": [{
            "updateSheetProperties": {
                "properties": {"sheetId": stage.id, "hidden": True}, "fields": "hidden",
            },
        }]}), action="隐藏暂存 tab")
        column = _column_letter(plan["width"])
        for offset, chunk in _upload_chunks(rows):
            target_range = f"A{offset + 1}:{column}{offset + len(chunk)}"
            with_sheets_retry(
                lambda: stage.update(values=chunk, range_name=target_range, value_input_option="RAW"),
                action=f"暂存上传第 {batches + 1} 批",
            )
            batches += 1
            result["upload_batches"] = batches
            result["rows_uploaded"] = max(0, offset + len(chunk) - 1)
            _progress(
                f"{result['view_id']} 暂存第 {batches} 批，"
                f"数据 {result['rows_uploaded']}/{len(rows) - 1} 行"
            )
        result["staging_status"] = "UPLOADED"
        result["phase"] = "TARGET_CHECK"
        current = _managed_matrix(_read_target(worksheet, plan["width"]), plan["width"])
        if current != plan["old"]:
            raise OrderExportError("分批上传期间正式导出区发生变化，停止替换。")
        batch = []
        properties = {}
        if plan["end_row"] > worksheet.row_count:
            properties["rowCount"] = plan["end_row"]
        if plan["width"] > worksheet.col_count:
            properties["columnCount"] = plan["width"]
        if properties:
            batch.append({"updateSheetProperties": {
                "properties": {"sheetId": worksheet.id, "gridProperties": properties},
                "fields": ",".join(f"gridProperties.{key}" for key in properties),
            }})
        batch.append({"repeatCell": {
            "range": {"sheetId": worksheet.id, "startRowIndex": 0,
                      "endRowIndex": plan["end_row"], "startColumnIndex": 0,
                      "endColumnIndex": plan["width"]},
            "cell": {}, "fields": "userEnteredValue",
        }})
        batch.append({"copyPaste": {
            "source": {"sheetId": stage.id, "startRowIndex": 0, "endRowIndex": len(rows),
                       "startColumnIndex": 0, "endColumnIndex": plan["width"]},
            "destination": {"sheetId": worksheet.id, "startRowIndex": 0, "endRowIndex": len(rows),
                            "startColumnIndex": 0, "endColumnIndex": plan["width"]},
            "pasteType": "PASTE_VALUES", "pasteOrientation": "NORMAL",
        }})
        result["phase"] = "SHEET_WRITE"
        result["sheet_status"] = "UNKNOWN"
        with_sheets_retry(
            lambda: spreadsheet.batch_update({"requests": batch}),
            action=f"服务端提交 {worksheet.title}",
        )
        result["staging_status"] = "COMMITTED"
        return batches
    finally:
        if stage is None and result["staging_status"] == "CREATING":
            result["staging_status"] = "CREATION_UNKNOWN"
        if stage is not None:
            try:
                with_sheets_retry(lambda: spreadsheet.del_worksheet(stage), action="清理暂存 tab")
                result["staging_status"] = "DELETED"
            except Exception:
                result["staging_status"] = "CLEANUP_FAILED"
                result["warnings"].append(f"临时 tab 清理失败，可核对后删除 {result['staging_tab']}。")


def _stage_csv(path, rows):
    path.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.NamedTemporaryFile(
        mode="w", encoding="utf-8", newline="", dir=path.parent,
        prefix=f".{path.name}.", delete=False,
    ) as stream:
        temporary = Path(stream.name)
        try:
            csv.writer(stream).writerows(rows)
            stream.flush()
        except BaseException:
            temporary.unlink(missing_ok=True)
            raise
    return temporary


def _save_outputs(spreadsheet, worksheet, rows, csv_path, plan, result):
    temporary = None
    result["phase"] = "TARGET_CHECK"
    try:
        current = _managed_matrix(_read_target(worksheet, plan["width"]), plan["width"])
        if current != plan["old"]:
            result["sheet_status"] = "NOT_WRITTEN"
            raise OrderExportError("读取计划后目标导出区发生变化，停止本 view 写入。")
        if csv_path is not None:
            result["phase"] = "CSV_STAGE"
            temporary = _stage_csv(csv_path, rows)
            result["csv_status"] = "STAGED"

        result["phase"] = "SHEET_WRITE"
        result["sheet_status"] = "UNKNOWN"
        result["write_batches"] = _replace_worksheet(spreadsheet, worksheet, rows, plan, result)
        result["sheet_status"] = "WRITTEN"
        result["sheet_written"] = True
        result["rows_written"] = len(rows) - 1

        result["phase"] = "SHEET_VERIFY"
        actual = _managed_matrix(_read_target(worksheet, plan["width"]), plan["width"])
        if actual != rows:
            result["sheet_status"] = "VERIFY_MISMATCH"
            raise OrderExportError("目标表回读与计划值不一致，请根据摘要核对该 view。")
        result["sheet_status"] = "VERIFIED"
        result["sheet_verified"] = True
        if csv_path is not None:
            result["phase"] = "CSV_FINALIZE"
            os.replace(temporary, csv_path)
            temporary = None
            result["csv_status"] = "WRITTEN"
            result["csv_path"] = str(csv_path)
        result["phase"] = "COMPLETE"
        result["status"] = "SUCCEEDED"
    except Exception as exc:
        if result["phase"] == "SHEET_WRITE" and not _is_retryable_sheets_error(exc):
            result["sheet_status"] = "FAILED"
        if result["phase"] == "SHEET_WRITE" and _sheets_error_status(exc) == 429:
            result["sheet_status"] = "FAILED"
        if result["phase"] in {"CSV_STAGE", "CSV_FINALIZE"}:
            result["csv_status"] = "FAILED"
        if result["phase"] == "SHEET_VERIFY" and result["sheet_status"] == "WRITTEN":
            result["sheet_status"] = "WRITTEN_VERIFY_FAILED"
        raise
    finally:
        if temporary is not None:
            try:
                temporary.unlink(missing_ok=True)
            except OSError:
                result["warnings"].append("临时 CSV 清理失败，请检查本地输出目录。")



def _date_window(start_date, end_date, lookback_days, project_timezone):
    if not isinstance(start_date, str) or not isinstance(end_date, str):
        raise OrderExportError("START_DATE 和 END_DATE 请使用 YYYY-MM-DD 字符串。")
    start_date, end_date = start_date.strip(), end_date.strip()
    if not start_date and not end_date:
        if not isinstance(lookback_days, int) or not 1 <= lookback_days <= 3650:
            raise OrderExportError("LOOKBACK_DAYS 必须为 1–3650 的整数。")
        end = datetime.now(timezone.utc).replace(microsecond=0)
        start = end - timedelta(days=lookback_days)
        return start, end, {
            "mode": "LOOKBACK", "lookback_days": lookback_days, "timezone": "UTC",
            "start_inclusive": start.isoformat(), "end_exclusive": end.isoformat(),
        }
    if not start_date or not end_date:
        raise OrderExportError("自定义日期需要同时填写 START_DATE 和 END_DATE。")
    try:
        if not all(re.fullmatch(r"\d{4}-\d{2}-\d{2}", value) for value in (start_date, end_date)):
            raise ValueError
        first, last = date.fromisoformat(start_date), date.fromisoformat(end_date)
        if first > last:
            raise ValueError
        next_day = last + timedelta(days=1)
    except (ValueError, OverflowError):
        raise OrderExportError("日期无效。请使用 YYYY-MM-DD，且 START_DATE 不晚于 END_DATE。") from None
    if not project_timezone:
        raise OrderExportError("Workspace Registry 缺少 timezone，无法解释自定义日期。")
    try:
        zone = ZoneInfo(project_timezone)
    except (ZoneInfoNotFoundError, ValueError, TypeError):
        raise OrderExportError("Workspace Registry 的 timezone 无效。") from None
    start = datetime.combine(first, datetime.min.time(), tzinfo=zone).astimezone(timezone.utc)
    end = datetime.combine(next_day, datetime.min.time(), tzinfo=zone).astimezone(timezone.utc)
    return start, end, {
        "mode": "CUSTOM", "start_date": start_date, "end_date": end_date,
        "end_date_inclusive": True, "timezone": project_timezone,
        "start_inclusive": start.isoformat(), "end_exclusive": end.isoformat(),
    }


def _search_window(start, end, online_store_only):
    fmt = "%Y-%m-%dT%H:%M:%SZ"
    parts = [f"created_at:>='{start:{fmt}}'", f"created_at:<'{end:{fmt}}'"]
    if online_store_only:
        parts.append("source_name:web")
    return " AND ".join(parts)


def _iter_date_windows(account, token, paths, start, end, zone_name, online_store_only, page_size):
    if end - start <= timedelta(days=31):
        yield from _iter_orders(account, token, paths, _search_window(start, end, online_store_only), page_size)
        return
    zone = ZoneInfo(zone_name)
    cursor = start.astimezone(zone)
    finish = end.astimezone(zone)
    windows = []
    while cursor < finish:
        year = cursor.year + (cursor.month == 12)
        month = 1 if cursor.month == 12 else cursor.month + 1
        boundary = min(datetime(year, month, 1, tzinfo=zone), finish)
        windows.append((cursor.astimezone(timezone.utc), boundary.astimezone(timezone.utc)))
        cursor = boundary
    for index, (first, last) in enumerate(windows, 1):
        _progress(f"日期分段 {index}/{len(windows)}，{first.astimezone(zone).date()} 起")
        yield from _iter_orders(
            account, token, paths, _search_window(first, last, online_store_only), page_size,
        )

def run(
    *,
    runtime_context: dict,
    view_id: str = CUSTOMER_MATCH_VIEW,
    mode: str = "PREVIEW",
    lookback_days: int = 30,
    online_store_only: bool = True,
    page_size: int = 100,
    csv_path: str | Path | None = None,
    start_date: str = "",
    end_date: str = "",
) -> dict:
    """Keep the original single-view entry point and result shape."""
    summary = run_views(
        runtime_context=runtime_context,
        view_toggles=[(view_id, True)],
        mode=mode,
        lookback_days=lookback_days,
        online_store_only=online_store_only,
        page_size=page_size,
        csv_paths={view_id: csv_path} if csv_path is not None else None,
        start_date=start_date,
        end_date=end_date,
    )
    return summary["results"][0]


def run_views(
    *,
    runtime_context: dict,
    view_toggles: Sequence[tuple[str, bool]],
    mode: str = "PREVIEW",
    lookback_days: int = 30,
    online_store_only: bool = True,
    page_size: int = 100,
    csv_paths: Mapping[str, str | Path] | None = None,
    start_date: str = "",
    end_date: str = "",
) -> dict:
    """Fetch one set of orders and render the selected Config views in controller order."""
    toggles: dict[str, bool] = {}
    for entry in view_toggles:
        if not isinstance(entry, (tuple, list)) or len(entry) != 2:
            raise OrderExportError("Each VIEW_TOGGLES entry must be (view_id, True/False).")
        view_id, enabled = entry
        if not isinstance(view_id, str) or not view_id.strip() or not isinstance(enabled, bool):
            raise OrderExportError("Each VIEW_TOGGLES entry must be (view_id, True/False).")
        view_id = view_id.strip()
        if view_id in toggles:
            raise OrderExportError(f"Duplicate view in VIEW_TOGGLES: {view_id}.")
        toggles[view_id] = enabled
    view_ids = [view_id for view_id, enabled in toggles.items() if enabled]
    if not view_ids:
        raise OrderExportError("No enabled views. Set at least one entry in VIEW_TOGGLES to True.")

    mode = mode.strip().upper()
    if mode not in {"PREVIEW", "LIVE"}:
        raise OrderExportError("MODE must be PREVIEW or LIVE.")
    if not isinstance(page_size, int) or not 1 <= page_size <= 250:
        raise OrderExportError("PAGE_SIZE must be an integer between 1 and 250.")
    start, end, date_range = _date_window(
        start_date, end_date, lookback_days, runtime_context["project_route"].get("timezone"),
    )

    paths_by_view = {
        view_id: Path(path).expanduser().resolve()
        for view_id, path in (csv_paths or {}).items() if view_id in view_ids
    }
    if len(set(paths_by_view.values())) != len(paths_by_view):
        raise OrderExportError("Enabled views must write to different CSV paths.")

    project = runtime_context["project_route"]
    credentials = runtime_context["credentials"]
    site = project["project_code"]
    gc = config_fields._build_gspread_client_from_value(credentials["gsheet_sa_value"])
    _progress(f"{mode}，启用 {len(view_ids)} 个 view，读取配置")
    console = with_sheets_retry(
        lambda: gc.open_by_url(project["console_core_url"]), action="打开 Console Core",
    )
    config_route = with_sheets_retry(
        lambda: config_fields._read_site_route(console, "Cfg__Sites", site, "config"),
        action="读取 config 路由",
    )
    config = with_sheets_retry(
        lambda: gc.open_by_url(config_route["sheet_url"]), action="打开 Config",
    )
    views = with_sheets_retry(lambda: _read_views(config, view_ids), action="读取视图与字段配置")
    spreadsheets = {}
    target_tabs = set()
    targets = []
    for view in views:
        if view.label not in spreadsheets:
            target = with_sheets_retry(
                lambda: config_fields._read_site_route(console, "Cfg__Sites", site, view.label),
                action=f"读取 {view.label} 路由",
            )
            spreadsheets[view.label] = with_sheets_retry(
                lambda: gc.open_by_url(target["sheet_url"]), action=f"打开 {view.label}",
            )
        spreadsheet = spreadsheets[view.label]
        worksheet = with_sheets_retry(
            lambda: spreadsheet.worksheet(view.worksheet), action=f"打开 {view.worksheet}",
        )
        tab_key = (spreadsheet.url.split("#")[0], worksheet.id)
        if tab_key in target_tabs:
            raise OrderExportError(f"Multiple enabled views target the same worksheet: {view.worksheet}.")
        target_tabs.add(tab_key)
        existing = _read_target(worksheet, len(view.columns))
        targets.append((view, spreadsheet, worksheet, existing))

    search = _search_window(start, end, online_store_only)
    query_paths = list(dict.fromkeys(path for view in views for path in view.paths.values()))
    orders = _iter_date_windows(
        runtime_context["account"], credentials["shopify_access_token"], query_paths,
        start, end, date_range["timezone"], online_store_only, page_size,
    )
    if len(views) == 1:
        rendered = [_build_rows(orders, views[0])]
    else:
        shared_orders = list(orders)
        rendered = [_build_rows(shared_orders, view) for view in views]

    summary = {
        "run_id": str(uuid.uuid4()),
        "module_version": MODULE_VERSION,
        "mode": mode,
        "site_code": site,
        "enabled_views": view_ids,
        "search": search,
        "date_range": date_range,
        "orders_fetched": rendered[0][1].get("fetched", 0),
        "status": "PREVIEW" if mode == "PREVIEW" else "PENDING",
        "results": [],
    }
    prepared = []
    for (view, spreadsheet, worksheet, existing), (rows, counts) in zip(targets, rendered):
        headers = [alias for _, alias in view.columns]
        path = paths_by_view.get(view.view_id)
        matrix = [headers, *rows]
        plan = _write_plan(matrix, existing)
        result = {
            "mode": mode,
            "site_code": site,
            "view_id": view.view_id,
            "target_sheet_label": view.label,
            "target_sheet": view.worksheet,
            "target_sheet_url": f"{spreadsheet.url.split('#')[0]}#gid={worksheet.id}",
            "search": search,
            "date_range": date_range,
            "columns": headers,
            "orders_fetched": counts.get("fetched", 0),
            "export_rows": len(rows),
            "counts": counts,
            "rows_planned": len(rows),
            "cols_planned": len(headers),
            "rows_written": 0,
            "write_range": plan["range"],
            "write_strategy": "STAGED_CHUNKED" if _needs_staging(matrix) else "DIRECT_SMALL_BATCH",
            "max_upload_rows": 2000,
            "previous_rows": plan["previous_rows"],
            "status": "PREVIEW" if mode == "PREVIEW" else "PENDING",
            "phase": "PLANNED",
            "sheet_status": "NOT_WRITTEN",
            "sheet_written": False,
            "sheet_verified": False,
            "write_batches": 0,
            "csv_status": "NOT_WRITTEN" if path is not None else "DISABLED",
            "csv_path": None,
            "csv_target": str(path) if path is not None else None,
            "warnings": ["No eligible rows. The output sheet and any existing CSV were kept."] if not rows else [],
        }
        summary["results"].append(result)
        prepared.append((spreadsheet, worksheet, matrix, path, plan, result))
        _progress(f"{view.view_id}，计划 {len(rows)} 行，范围 {plan['range']}，目标 {view.label}/{view.worksheet}")

    for spreadsheet, worksheet, matrix, path, plan, result in prepared:
        if len(matrix) == 1:
            result["status"] = "SKIPPED_EMPTY"
            continue
        if mode == "PREVIEW":
            continue
        _progress(f"写入 {result['view_id']}，{plan['range']}")
        try:
            _save_outputs(spreadsheet, worksheet, matrix, path, plan, result)
        except Exception as exc:
            result["status"] = "FAILED"
            result["error"] = str(exc) if isinstance(exc, OrderExportError) else _error_name(exc)
            has_effects = any(
                item["sheet_written"] or item["sheet_status"] == "UNKNOWN"
                for item in summary["results"]
            )
            summary["status"] = "PARTIAL_FAILURE" if has_effects else "FAILED"
            for item in summary["results"]:
                if item["status"] == "PENDING":
                    item["status"] = "NOT_RUN"
            summary["rows_written"] = sum(item["rows_written"] for item in summary["results"])
            raise OrderExportError(
                f"View {result['view_id']} 在 {result['phase']} 阶段失败，请查看逐 view 摘要。",
                result=summary,
            ) from exc
        _progress(f"{result['view_id']} 完成，写入并核验 {result['rows_written']} 行，CSV {result['csv_status']}")
    if mode == "LIVE":
        summary["status"] = "SUCCEEDED"
    summary["rows_written"] = sum(row["rows_written"] for row in summary["results"])
    return summary
