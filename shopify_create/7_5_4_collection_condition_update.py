"""Apply complete target condition sets to existing Shopify Collections."""
from importlib import import_module
from collections import Counter, defaultdict
import re
import time
import requests

MODULE_VERSION = "7.5.4 v1.2.0"
# Existing previews use this hash scope. The target/plan format is unchanged.
PREVIEW_HASH_VERSION = "7.5.4 v1.1.0"
MODULE_PATH = "shopify_create.7_5_4_collection_condition_update"

prepare = import_module("shopify_create.7_5_1_collection_create_prepare")
cp = import_module("shopify_create.7_5_2_collection_create_input")
gp = cp.gp

# Console Core authentication helpers used by the Notebook bootstrap.
read_secret = gp.read_secret
build_gspread_client = gp._build_gspread_client
sheets_retry = gp._sheets_retry

PREVIEW_COLUMNS = [
    "site", "run_id", "sheet_row", "handle", "status", "before_match", "after_match",
    "keep", "add", "update", "remove", "before", "after", "changes", "message",
    "collection_gid", "source_gid", "target_hash", "plan_hash",
]
RESULT_COLUMNS = [
    "site", "run_id", "sheet_row", "handle", "status", "message",
    "collection_gid", "source_gid", "job_gid", "plan_hash",
]

# These are the same condition types supported by Collection Creation.
TYPED_RULES = {
    "ProductVendor": "productVendor",
    "ProductType": "productType",
    "ProductStatus": "productStatus",
    "ProductTag": "productTag",
    "MetafieldString": "metafieldString",
    "MetafieldStringList": "metafieldStringList",
}
CONDITION_PREFIX = "CollectionSourceInclusionCondition"
COLLECTION_FIELDS = """
    id handle
    sources {
      __typename id title
      ... on CollectionConditionsSource {
        targetType shareable
        inclusion {
          matchType
          conditions {
            __typename id
            CONDITION_FIELDS
          }
        }
      }
    }
""".replace("CONDITION_FIELDS", "\n".join(
    f"... on {CONDITION_PREFIX}{suffix} {{ "
    f"{key}Relation: relation {key}Values: values matchType "
    + ("definition { id namespace key } " if key.startswith("metafield") else "")
    + "}"
    for suffix, key in TYPED_RULES.items()
))

UPDATE_FIELDS = """
    collection { id }
    job { id done }
    userErrors { field message }
"""


def read_update_rows(values):
    if not values:
        raise ValueError("Update 页是空的。请复制说明中的表头，再填 Handle 和目标条件。")
    headers = [cp._normalize_header(value) for value in values[0]]
    if headers[:2] != ["handle", "action"]:
        raise ValueError("Update 页 A、B 列必须是 Handle、Action。")
    named = [header for header in headers if header]
    if len(set(named)) != len(named):
        raise ValueError("Update 页有重复表头。")

    optional = {
        name: headers.index(name) for name in ("match_type", "source_gid") if name in headers
    }
    pair_columns = [index for index in range(2, len(headers)) if index not in optional.values()]
    specs = prepare._parse_prepare_schema(["Title", "Handle", *[values[0][i] for i in pair_columns]])
    # The Prepare parser uses two leading columns. Translate its positions to Update.
    positions = [0, 1, *pair_columns]

    rows = []
    for number, cells in enumerate(values[1:], start=2):
        cells = [gp._safe_str(value) for value in cells]
        if not any(cells):
            continue
        cells += [""] * max(0, len(headers) - len(cells))
        errors = []
        if any(cells[len(headers):]) or any(cells[i] and not header for i, header in enumerate(headers)):
            errors.append("有内容的列需要填写表头。")
        match_type = cells[optional["match_type"]].upper() if "match_type" in optional else ""
        source_gid = cells[optional["source_gid"]] if "source_gid" in optional else ""
        handle = cells[0]
        action = cells[1].upper()
        if not handle or handle != cp._normalize_handle(handle):
            errors.append("Handle 请填写 Shopify 中的原始小写 Handle。")
        if action != "REPLACE":
            errors.append("Action 必须填写 REPLACE。")
        if match_type not in {"", "ALL", "ANY"}:
            errors.append("Match Type 只能填 ALL、ANY 或留空。")
        if source_gid and not re.fullmatch(r"gid://shopify/CollectionConditionsSource/[^/\s]+", source_gid):
            errors.append("Source GID 必须是完整的 CollectionConditionsSource GID。")
        pairs = [
            (spec, cells[positions[spec.condition_col]], cells[positions[spec.value_col]])
            for spec in specs
        ]
        rows.append({
            "sheet_row": number, "handle": handle, "match_type": match_type,
            "source_gid": source_gid, "pairs": pairs, "errors": errors,
        })

    if not rows:
        raise ValueError("Update 页没有数据行。")
    handle_counts = Counter(row["handle"] for row in rows if row["handle"])
    for row in rows:
        if handle_counts[row["handle"]] > 1:
            row["errors"].append("Handle 重复。每个 Handle 只填一行。")
    return rows


def resolve_targets(row, cfg_fields, definitions):
    targets = []
    descriptions = {}
    for spec, descriptor, value in row["pairs"]:
        if not descriptor and not value:
            continue
        if not value:
            raise ValueError(f"第 {spec.seq} 组缺少 Value-{spec.seq}。")
        namespace = key = ""
        if spec.condition_type == "PRODUCT_METAFIELD":
            if not descriptor:
                raise ValueError(f"第 {spec.seq} 组缺少 Metafield 显示名。")
            namespace, key, _ = prepare._resolve_product_metafield(
                descriptor, cfg_fields, source_row=row["sheet_row"], seq=spec.seq
            )
        condition, _ = cp._resolve_condition(
            cp.InputRow(row["sheet_row"], "", row["handle"], "", spec.condition_type,
                        namespace, key, "AUTO", value),
            definitions,
        )
        label = descriptor if namespace else spec.condition_type
        signature = rule_signature(condition)
        if signature in descriptions:
            raise ValueError(f"目标条件重复：{label} / {value}。")
        targets.append(condition)
        descriptions[signature] = describe_rule(condition, label)

    if not targets:
        raise ValueError("REPLACE 至少需要一条目标条件。")
    return targets, descriptions


def fetch_collections(client, handles):
    if not handles:
        return {}
    declaration = ", ".join(f"$h{i}: CollectionIdentifierInput!" for i in range(len(handles)))
    body = "\n".join(
        f"c{i}: collectionByIdentifier(identifier: $h{i}) {{ {COLLECTION_FIELDS} }}"
        for i in range(len(handles))
    )
    data = client.gql(
        f"query FindUpdateCollections({declaration}) {{ {body} }}",
        {f"h{i}": {"handle": handle} for i, handle in enumerate(handles)},
        operation_name="FindUpdateCollections",
    )
    result = {}
    for index, handle in enumerate(handles):
        alias = f"c{index}"
        if alias not in data:
            raise RuntimeError(f"Shopify 查询结果缺少 {handle}。")
        node = data[alias]
        if node is not None and (not isinstance(node, dict) or node.get("handle") != handle or not node.get("id")):
            raise RuntimeError(f"Shopify 返回了不匹配的 Collection：{handle}。")
        result[handle] = node
    return result


def read_current_source(node, requested_gid):
    if node is None:
        raise ValueError("Shopify 中找不到该 Handle。")
    sources = node.get("sources")
    if not isinstance(sources, list):
        raise ValueError("Shopify 没有返回 Collection 的 Sources。")
    editable = [
        source for source in sources
        if source.get("__typename") == "CollectionConditionsSource"
        and source.get("targetType") == "PRODUCTS"
        and source.get("shareable") is False
        and source.get("id")
    ]
    if requested_gid:
        editable = [source for source in editable if source["id"] == requested_gid]
    if len(editable) != 1:
        candidates = " | ".join(f'{s.get("title") or ""} ({s["id"]})' for s in editable)
        raise ValueError(
            f"需要定位一个可编辑的商品条件组，找到 {len(editable)} 个。"
            + (f" 请在 Source GID 中指定一个：{candidates}" if candidates else "")
        )
    source = editable[0]
    inclusion = source.get("inclusion") or {}
    match_type = inclusion.get("matchType")
    rules = inclusion.get("conditions")
    if match_type not in {"ALL", "ANY"} or not isinstance(rules, list):
        raise ValueError("该条件组没有可读取的 ALL / ANY 和条件清单。")

    current = []
    for condition in rules:
        typename = condition.get("__typename") or ""
        key = TYPED_RULES.get(typename.removeprefix(CONDITION_PREFIX))
        if not key or not condition.get("id"):
            raise ValueError(f"该条件组包含本版无法核对的规则：{typename or '未知类型'}。")
        values = condition.get(f"{key}Values")
        relation = condition.get(f"{key}Relation")
        rule_match = condition.get("matchType")
        if not isinstance(values, list) or not all(isinstance(value, str) for value in values) or not relation or rule_match not in {"ALL", "ANY"}:
            raise ValueError(f"Shopify 未返回完整的 {key} 条件。")
        content = {"matchType": rule_match, "relation": relation, "values": values}
        label = key
        if key.startswith("metafield"):
            definition = condition.get("definition") or {}
            if not definition.get("id"):
                raise ValueError(f"现有 {key} 条件缺少 Metafield Definition ID。")
            content["definitionId"] = definition["id"]
            label = f'{definition.get("namespace")}.{definition.get("key")}'
        payload = {key: content}
        current.append((condition["id"], payload, describe_rule(payload, label)))

    if len({gid for gid, _, _ in current}) != len(current):
        raise ValueError("Shopify 返回了重复的 Condition ID。")
    return source["id"], match_type, current


def rule_key(payload):
    key, content = next(iter(payload.items()))
    return key, content.get("definitionId", "")


def rule_signature(payload):
    _, content = next(iter(payload.items()))
    values = tuple(sorted(content["values"]))
    # For a single value, ANY and ALL are equivalent inside the rule.
    match = content["matchType"] if len(values) > 1 else "ANY"
    return (*rule_key(payload), content["relation"], match, values)


def describe_rule(payload, label):
    _, content = next(iter(payload.items()))
    values = ", ".join(content["values"])
    if len(content["values"]) > 1:
        values = f'{content["matchType"]} [{values}]'
    return f'{label} {content["relation"]} {values}'


def build_plan(row, node, targets, descriptions, scope):
    source_gid, before_match, current = read_current_source(node, row["source_gid"])
    after_match = row["match_type"] or before_match
    old_by_signature = defaultdict(list)
    for item in current:
        old_by_signature[rule_signature(item[1])].append(item)

    keep_count = 0
    missing = []
    for target in targets:
        matches = old_by_signature[rule_signature(target)]
        if matches:
            matches.pop()
            keep_count += 1
        else:
            missing.append(target)
    unused = [item for items in old_by_signature.values() for item in items]

    # Update in place when exactly one old and one new rule use the same field.
    old_by_key = defaultdict(list)
    new_key_counts = Counter(rule_key(target) for target in missing)
    for item in unused:
        old_by_key[rule_key(item[1])].append(item)
    creates, updates, changes = [], [], []
    updated_gids = set()
    for target in missing:
        key = rule_key(target)
        previous = old_by_key[key]
        detail = descriptions[rule_signature(target)]
        if len(previous) == 1 and new_key_counts[key] == 1:
            gid, _, before = previous[0]
            updates.append({"id": gid, "condition": target})
            updated_gids.add(gid)
            changes.append(f"UPDATE: {before} → {detail}")
        else:
            creates.append(target)
            changes.append(f"ADD: {detail}")

    deletes = []
    for gid, _, before in unused:
        if gid not in updated_gids:
            deletes.append(gid)
            changes.append(f"REMOVE: {before}")

    inclusion = {}
    if creates:
        inclusion["conditionsToCreate"] = creates
    if updates:
        inclusion["conditionsToUpdate"] = updates
    if deletes:
        inclusion["conditionsToDelete"] = deletes
    if after_match != before_match:
        inclusion["matchType"] = after_match
        changes.append(f"MATCH: {before_match} → {after_match}")

    target_signatures = sorted(map(rule_signature, targets))
    target_hash = cp._hash_plan({
        "scope": scope, "handle": row["handle"], "collection_gid": node["id"],
        "source_gid": source_gid, "match": after_match, "rules": target_signatures,
    })
    plan_hash = cp._hash_plan({
        "target_hash": target_hash, "before_match": before_match,
        "before": sorted((gid, rule_signature(payload)) for gid, payload, _ in current),
    })
    return {
        "status": "READY" if inclusion else "NO_CHANGE",
        "before_match": before_match, "after_match": after_match,
        "keep": keep_count, "add": len(creates), "update": len(updates), "remove": len(deletes),
        "before": "\n".join(detail for _, _, detail in current),
        "after": "\n".join(descriptions[rule_signature(target)] for target in targets),
        "changes": "\n".join(changes), "message": "",
        "collection_gid": node["id"], "source_gid": source_gid,
        "target_hash": target_hash, "plan_hash": plan_hash,
        "inclusion": inclusion, "target_signatures": target_signatures,
    }


def verify_readback(node, plan):
    if not node or node["id"] != plan["collection_gid"]:
        raise ValueError("回读时 Collection ID 不匹配。")
    _, match_type, current = read_current_source(node, plan["source_gid"])
    signatures = sorted(rule_signature(payload) for _, payload, _ in current)
    return match_type == plan["after_match"] and signatures == plan["target_signatures"]


def make_mutator(session, shop_domain, version, token, timeout):
    endpoint = f"https://{shop_domain}/admin/api/{version}/graphql.json"
    headers = {"X-Shopify-Access-Token": token, "Content-Type": "application/json"}

    def mutate(plans):
        aliases = [f"m{index}" for index in range(len(plans))]
        declarations = ", ".join(f"${alias}: CollectionUpdateInput!" for alias in aliases)
        fields = "\n".join(
            f"{alias}: collectionUpdate(collection: ${alias}) {{ {UPDATE_FIELDS} }}"
            for alias in aliases
        )
        variables = {
            alias: {
                "id": plan["collection_gid"],
                "sourcesToUpdate": [{
                    "condition": {"id": plan["source_gid"], "inclusion": plan["inclusion"]},
                }],
            }
            for alias, plan in zip(aliases, plans)
        }
        body = {
            "query": f"mutation UpdateCollectionConditions({declarations}) {{ {fields} }}",
            "variables": variables,
        }
        for attempt in range(6):
            # Only retry requests explicitly rejected before any write.
            response = session.post(endpoint, headers=headers, json=body,
                                    timeout=timeout, allow_redirects=False)
            if response.status_code == 429:
                if attempt == 5:
                    raise RuntimeError("Shopify HTTP 限流，请稍后重跑 LIVE。")
                time.sleep(2 ** attempt)
                continue
            if response.status_code != 200:
                raise RuntimeError(f"Shopify 更新请求返回 HTTP {response.status_code}。")
            payload = response.json()
            errors = payload.get("errors") or []
            data = payload.get("data") or {}
            if errors and not data and all(
                (error.get("extensions") or {}).get("code") == "THROTTLED"
                and not error.get("path") for error in errors
            ):
                if attempt == 5:
                    raise RuntimeError("Shopify GraphQL 限流，请稍后重跑 LIVE。")
                cost = (payload.get("extensions") or {}).get("cost") or {}
                throttle = cost.get("throttleStatus") or {}
                requested = cost.get("requestedQueryCost") or 0
                available = throttle.get("currentlyAvailable") or 0
                restore = throttle.get("restoreRate") or 0
                wait = (requested - available) / restore if restore > 0 else 0
                time.sleep(max(2 ** attempt, wait + 0.1))
                continue

            alias_errors = defaultdict(list)
            for error in errors:
                path = error.get("path") or []
                alias_errors[path[0] if path else None].append(
                    error.get("message") or "Shopify GraphQL error"
                )

            outcomes = []
            for alias in aliases:
                result = data.get(alias)
                if not isinstance(result, dict) or "userErrors" not in result:
                    messages = alias_errors[alias] + alias_errors[None]
                    outcomes.append((None, " | ".join(messages) or "Shopify 未返回此 Handle 的更新结果。"))
                else:
                    outcomes.append((result, " | ".join(alias_errors[alias] + alias_errors[None])))
            return outcomes

    return mutate


def poll_jobs(client, jobs):
    ids = list(jobs)
    declarations = ", ".join(f"$j{i}: ID!" for i in range(len(ids)))
    fields = "\n".join(f"j{i}: job(id: $j{i}) {{ id done }}" for i in range(len(ids)))
    data = client.gql(
        f"query CheckCollectionJobs({declarations}) {{ {fields} }}",
        {f"j{i}": gid for i, gid in enumerate(ids)},
        operation_name="CheckCollectionJobs",
    )
    return {
        gid for i, gid in enumerate(ids)
        if (data.get(f"j{i}") or {}).get("id") == gid and data[f"j{i}"].get("done") is True
    }


def apply_batch(client, mutate, candidates, wait_seconds):
    """Write the eligible plans once, then poll jobs and verify rules in batches."""
    if not candidates:
        return

    try:
        outcomes = mutate([plan for _, plan in candidates])
    except Exception as exc:
        # A timeout may follow a successful write. Re-read every handle, never replay.
        outcomes = [(None, f"{type(exc).__name__}: {exc}")] * len(candidates)

    verification = []
    jobs = defaultdict(list)
    for (record, plan), (result, error) in zip(candidates, outcomes):
        if result is not None:
            if result["userErrors"]:
                message = " | ".join(item.get("message", "") for item in result["userErrors"])
                record.update(status="FAILED", message=message)
                continue
            job = result.get("job") or {}
            job_gid = job.get("id") or ""
            record["job_gid"] = job_gid
            returned_id = (result.get("collection") or {}).get("id")
            if returned_id and returned_id != plan["collection_gid"]:
                record.update(status="UNVERIFIED", message="更新返回了不同的 Collection ID。")
                continue
            if job_gid and job.get("done") is not True:
                jobs[job_gid].append(record)
            if not returned_id and not job_gid and not error:
                error = "更新响应缺少 Collection ID 和 Job。"
        verification.append((record, plan, error))

    deadline = time.monotonic() + wait_seconds
    job_error = ""
    while jobs and time.monotonic() < deadline:
        time.sleep(max(0, min(2, deadline - time.monotonic())))
        try:
            for gid in poll_jobs(client, jobs):
                del jobs[gid]
        except Exception as exc:
            job_error = f"后台任务状态读取失败：{type(exc).__name__}: {exc}"
            break

    for job_records in jobs.values():
        for record in job_records:
            record.update(
                status="PENDING", message=job_error or "Shopify 后台任务仍在运行。",
            )

    remaining = [item for item in verification if item[0].get("status") != "PENDING"]
    for attempt in range(3):
        if not remaining:
            break
        try:
            nodes = fetch_collections(client, [record["handle"] for record, _, _ in remaining])
        except Exception as exc:
            for record, _, error in remaining:
                message = " | ".join(filter(None, (error, f"回读失败：{type(exc).__name__}: {exc}")))
                record.update(status="UNVERIFIED", message=message)
            break

        retry = []
        for record, plan, error in remaining:
            try:
                if verify_readback(nodes[record["handle"]], plan):
                    record.update(
                        status="SUCCESS",
                        message=("已回读核对条件值和匹配方式。"
                                 + (f" 更新响应提示：{error}" if error else "")),
                    )
                    continue
            except ValueError as exc:
                error = " | ".join(filter(None, (error, str(exc))))
            if attempt == 2:
                message = " | ".join(filter(None, (error, "回读条件与目标不一致。请检查 Shopify 当前状态。")))
                record.update(status="UNVERIFIED", message=message)
            else:
                retry.append((record, plan, error))
        remaining = retry
        if remaining:
            time.sleep(1)


def read_preview(values):
    if not values or not set(PREVIEW_COLUMNS).issubset(values[0]):
        raise ValueError("没有可用的 Update_Preview，请先运行 PREVIEW。")
    previous = {}
    for values_row in values[1:]:
        record = dict(zip(values[0], values_row))
        if record.get("status") not in {"READY", "NO_CHANGE"}:
            continue
        handle = record["handle"]
        if handle in previous:
            raise ValueError(f"Update_Preview 有重复 Handle：{handle}。请重跑 PREVIEW。")
        previous[handle] = record
    return previous


def preview_updates(client, rows, cfg_fields, definitions, scope, batch_size, progress):
    handles = [row["handle"] for row in rows if not row["errors"]]
    nodes = {}
    for offset in range(0, len(handles), batch_size):
        batch = handles[offset:offset + batch_size]
        nodes.update(fetch_collections(client, batch))
        progress(f"Shopify 查询 {min(offset + len(batch), len(handles))}/{len(handles)}")
    results = []
    for row in rows:
        try:
            if row["errors"]:
                raise ValueError(" ".join(row["errors"]))
            targets, details = resolve_targets(row, cfg_fields, definitions)
            plan = build_plan(row, nodes[row["handle"]], targets, details, scope)
        except ValueError as exc:
            plan = {"status": "BLOCKED", "message": str(exc)}
        results.append({"sheet_row": row["sheet_row"], "handle": row["handle"], **plan})
    return results


def live_updates(client, mutate, rows, previous, cfg_fields, definitions, scope,
                 wait_seconds, progress, batch_size):
    results = []
    total_batches = (len(rows) + batch_size - 1) // batch_size
    for offset in range(0, len(rows), batch_size):
        batch = rows[offset:offset + batch_size]
        candidates = []
        batch_records = []
        ready_to_check = []
        for row in batch:
            handle = row["handle"]
            record = {"sheet_row": row["sheet_row"], "handle": handle}
            batch_records.append(record)
            try:
                if row["errors"]:
                    raise ValueError(" ".join(row["errors"]))
                approved = previous.get(handle)
                if not approved:
                    record.update(status="NEEDS_PREVIEW", message="请先运行 PREVIEW 并检查此 Handle。")
                    continue
                targets, details = resolve_targets(row, cfg_fields, definitions)
                ready_to_check.append((row, record, approved, targets, details))
            except ValueError as exc:
                record.update(status="BLOCKED", message=str(exc))

        try:
            nodes = fetch_collections(client, [row["handle"] for row, *_ in ready_to_check])
        except Exception as exc:
            for _, record, *_ in ready_to_check:
                record.update(status="FAILED", message=f"写入前查询失败：{type(exc).__name__}: {exc}")
            ready_to_check = []

        for row, record, approved, targets, details in ready_to_check:
            try:
                plan = build_plan(row, nodes[row["handle"]], targets, details, scope)
                for key in ("collection_gid", "source_gid", "plan_hash"):
                    record[key] = plan[key]
                if approved.get("target_hash") != plan["target_hash"]:
                    record.update(status="STALE", message="目标条件或 Collection 已变化，请重跑 PREVIEW。")
                elif plan["status"] == "NO_CHANGE":
                    record.update(status="NO_CHANGE", message="Shopify 当前条件已与目标一致。")
                elif approved.get("status") != "READY" or approved.get("plan_hash") != plan["plan_hash"]:
                    record.update(status="STALE", message="Shopify 条件与预览时不同，请重跑 PREVIEW。")
                else:
                    candidates.append((record, plan))
            except ValueError as exc:
                record.update(status="BLOCKED", message=str(exc))

        if candidates:
            progress(f"批次 {offset // batch_size + 1}/{total_batches} | 提交 {len(candidates)} 个 Collection")
            apply_batch(client, mutate, candidates, wait_seconds)

        results.extend(batch_records)
        counts = dict(Counter(record["status"] for record in batch_records))
        progress(f"批次 {offset // batch_size + 1}/{total_batches} | {len(results)}/{len(rows)} | {counts}")
    return results


def run(
    *,
    mode,
    site_code,
    console_core_url,
    bootstrap_gsheet_secret_name,
    account_config_tab,
    project_google_secret,
    timezone,
    secret_home=None,
    cfg_sites_tab="Cfg__Sites",
    create_sheet_label="create_collection",
    config_sheet_label="config",
    handle_batch_size=10,
    api_timeout_seconds=120,
    api_max_retries=6,
    job_wait_seconds=45,
):
    """Read Update, build a preview or apply it, and return the result rows."""
    mode = gp._safe_str(mode).upper()
    site_code = gp._safe_str(site_code).upper()
    if mode not in {"PREVIEW", "LIVE"}:
        raise ValueError('Cell 1 的 MODE 只能是 "PREVIEW" 或 "LIVE"。')
    if type(handle_batch_size) is not int or not 1 <= handle_batch_size <= 25:
        raise ValueError("HANDLE_BATCH_SIZE 必须是 1–25 的整数。")
    if job_wait_seconds < 0:
        raise ValueError("JOB_WAIT_SECONDS 必须大于或等于 0。")

    def progress(message):
        print(f"[{mode}] {message}")

    def sheet_values(book, tab):
        worksheet = gp._require_worksheet(book, tab)
        return gp._sheets_retry(f"read {tab}", worksheet.get_all_values)

    def open_routed_book(label):
        url = gp._resolve_sheet_url_by_label(console, cfg_sites_tab, site_code, label)
        return gp._sheets_retry(f"open {label}", lambda: gc.open_by_url(url))

    run_id = gp._make_run_id("collection_condition_update", timezone)
    gc, _ = gp._build_gspread_client(project_google_secret)
    console = gp._sheets_retry("open Console Core", lambda: gc.open_by_url(console_core_url))
    account = gp._load_account_values(console, account_config_tab)
    configured_secret = gp._safe_str(account.get("GSHEET_SA_B64_SECRET"))
    if configured_secret and configured_secret != bootstrap_gsheet_secret_name:
        raise ValueError("项目注册表的 Google Secret 与账户配置不一致。")
    book = open_routed_book(create_sheet_label)
    progress(f"工作簿 {book.title} | 读取 Update")

    rows = read_update_rows(sheet_values(book, "Update"))
    previous = read_preview(sheet_values(book, "Update_Preview")) if mode == "LIVE" else {}
    has_metafields = any(
        spec.condition_type == "PRODUCT_METAFIELD" and (descriptor or value)
        for row in rows if not row["errors"] for spec, descriptor, value in row["pairs"]
    )
    cfg_fields = (
        prepare._read_cfg_field_records(sheet_values(open_routed_book(config_sheet_label), "Cfg__Fields"))
        if has_metafields else {}
    )
    account_domain = gp._safe_str(account.get("SHOP_DOMAIN")).lower()
    if not re.fullmatch(r"[a-z0-9](?:[a-z0-9-]*[a-z0-9])?\.myshopify\.com", account_domain):
        raise ValueError("账户配置的 SHOP_DOMAIN 必须是店铺的 .myshopify.com 域名。")
    version, _ = cp._effective_flexible_collection_api(account.get("SHOPIFY_API_VERSION"))
    token_name = gp._safe_str(account.get("SHOPIFY_TOKEN_SECRET"))
    if not token_name:
        raise ValueError("账户配置缺少 SHOPIFY_TOKEN_SECRET。")
    token = gp.read_secret(
        cp._project_secret_name_for_runtime(token_name, site_code),
        project_code=site_code,
        secret_home=secret_home,
    )
    client = cp._shopify_client_from_account(
        account=account, site_code=site_code, shopify_token_value=token.value,
        secret_home=secret_home, local_secret_aliases=None,
        api_timeout_seconds=api_timeout_seconds, api_max_retries=api_max_retries,
        print_progress=True,
    )
    definitions = cp._load_metafield_definitions(client) if has_metafields else {}
    scope = [PREVIEW_HASH_VERSION, site_code, book.id, account_domain, version]

    if mode == "PREVIEW":
        records = preview_updates(client, rows, cfg_fields, definitions, scope, handle_batch_size, progress)
        columns, output_tab = PREVIEW_COLUMNS, "Update_Preview"
    else:
        with requests.Session() as session:
            mutate = make_mutator(session, account_domain, version, token.value, api_timeout_seconds)
            records = live_updates(client, mutate, rows, previous, cfg_fields, definitions,
                                   scope, job_wait_seconds, progress, handle_batch_size)
        columns, output_tab = RESULT_COLUMNS, "Update_Result"

    for record in records:
        record.update(site=site_code, run_id=run_id)
    matrix = [columns, *[[record.get(column, "") for column in columns] for record in records]]
    summary = dict(Counter(record["status"] for record in records))
    progress(f"Run ID {run_id} | {summary}")
    cp._write_single_header_matrix_overwrite(book, output_tab, matrix)
    progress(f"结果写入 {output_tab} | {len(records)} 行")
    return {
        "run_id": run_id, "output_tab": output_tab, "summary": summary,
        "columns": columns, "rows": matrix[1:],
    }
