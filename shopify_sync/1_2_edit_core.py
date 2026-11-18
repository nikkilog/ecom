# delivery_name: NRP_Edit_Core_Tags_Batch_20261118_R01.zip / shopify_sync/1_2_edit_core.py
# deployment_path: shopify_sync/1_2_edit_core.py
# Full Edit__Core apply engine: core fields, product status, metafields, SKU/cost/prices, and media.
# core.cost uses the shop default currency and supports SET/CLEAR; core.cost_currency is intentionally not read or written.
# core.status supports SET with ACTIVE, DRAFT, or ARCHIVED.
# core.title supports PRODUCT and COLLECTION using their respective update mutations.

from __future__ import annotations

MODULE_PATH = "shopify_sync.1_2_edit_core"
MODULE_VERSION = "2026-11-18-edit-core-tags-batch-v5-r01"
DEFAULT_JOB_NAME = "edit_core"

import base64
import copy
import threading
import unicodedata
from contextlib import contextmanager
from decimal import Decimal, InvalidOperation
import datetime as dt
import html
import json
import os
import random
import re
import sys
import time
from urllib.parse import unquote, urlsplit
from collections import defaultdict
from dataclasses import dataclass
from typing import Any, Dict, List, Optional, Tuple

import gspread
import pandas as pd
import requests
from google.oauth2 import service_account



# =========================================================
# Constants
# =========================================================

SCOPES = [
    "https://www.googleapis.com/auth/spreadsheets",
    "https://www.googleapis.com/auth/drive",
]

CFG_SITES_TAB_DEFAULT = "Cfg__Sites"
CFG_FIELDS_TAB_DEFAULT = "Cfg__Fields"

RUNLOG_HEADER = [
    "run_id",
    "ts_cn",
    "job_name",
    "phase",
    "log_type",
    "status",
    "site_code",
    "entity_type",
    "gid",
    "field_key",
    "rows_loaded",
    "rows_pending",
    "rows_recognized",
    "rows_planned",
    "rows_written",
    "rows_skipped",
    "message",
    "error_reason",
]

SUPPORTED_ENTITY_TYPES = {"PRODUCT", "VARIANT", "COLLECTION", "PAGE"}
SUPPORTED_METAFIELD_ACTIONS = {"SET", "CLEAR"}
SUPPORTED_CORE_TAG_ACTIONS = {"SET", "CLEAR", "ADD", "REMOVE"}
SUPPORTED_CORE_SCALAR_ACTIONS = {"SET", "CLEAR"}
SUPPORTED_PRODUCT_STATUS_ACTIONS = {"SET"}
SUPPORTED_PRODUCT_STATUS_VALUES = {"ACTIVE", "DRAFT", "ARCHIVED"}
SUPPORTED_CORE_PRICE_ACTIONS = {"SET"}
SUPPORTED_CORE_SKU_ACTIONS = {"SET"}
SUPPORTED_CORE_COST_ACTIONS = {"SET", "CLEAR"}
SUPPORTED_CORE_COMPARE_AT_ACTIONS = {"SET", "CLEAR"}
SUPPORTED_PRODUCT_MEDIA_ACTIONS = {"SET"}
SUPPORTED_VARIANT_MEDIA_ACTIONS = {"SET", "CLEAR"}

PRODUCT_IMAGES_FIELD_KEY = "core.product.images_urls"
VARIANT_IMAGE_FIELD_KEY = "core.variant.image_url"
MEDIA_CORE_KEYS = {PRODUCT_IMAGES_FIELD_KEY, VARIANT_IMAGE_FIELD_KEY}

ALLOWED_PREFIXES = ("mf.", "v_mf.", "core.")
FORBIDDEN_SHOPIFY_PREFIXES = ("mf.shopify.", "v_mf.shopify.", "v.mf.shopify.")

PRODUCT_CORE_KEYS = {
    "core.title",
    "core.product_type",
    "core.status",
    "core.tags",
    "core.description_html",
    "core.description",
    "core.seo_title",
    "core.seo_description",
    "core.vendor",
    PRODUCT_IMAGES_FIELD_KEY,
}
VARIANT_CORE_KEYS = {"core.sku", "core.cost", "core.weight", "core.weight_unit", "core.price", "core.compare_at_price", VARIANT_IMAGE_FIELD_KEY}
COLLECTION_CORE_KEYS = {"core.title", "core.description", "core.seo_title", "core.seo_description"}
PAGE_CORE_KEYS = {"core.seo_title", "core.seo_description"}
PAGE_SEO_METAFIELD_MAP = {
    "core.seo_title": "title_tag",
    "core.seo_description": "description_tag",
}

Q_PRODUCT_BY_HANDLE = """
query($handle: String!) {
  productByHandle(handle: $handle) { id handle title }
}
"""

Q_COLLECTION_BY_HANDLE = """
query($handle: String!) {
  collectionByHandle(handle: $handle) { id handle title }
}
"""

Q_PAGES_BY_QUERY = """
query($q: String!, $first: Int!) {
  pages(first: $first, query: $q) { edges { node { id handle title } } }
}
"""

Q_VARIANTS_BY_QUERY = """
query($q: String!, $first: Int!) {
  productVariants(first: $first, query: $q) { edges { node { id sku } } }
}
"""

Q_NODES_EXIST = """
query($ids: [ID!]!) {
  nodes(ids: $ids) { id }
}
"""

M_METAFIELDS_SET = """
mutation setMf($metafields: [MetafieldsSetInput!]!) {
  metafieldsSet(metafields: $metafields) {
    metafields { id namespace key type value }
    userErrors { field message code }
  }
}
"""

M_PRODUCT_UPDATE = """
mutation productUpdate($input: ProductInput!) {
  productUpdate(input: $input) {
    product {
      id
      title
      productType
      status
      vendor
      tags
      descriptionHtml
      seo {
        title
        description
      }
    }
    userErrors {
      field
      message
    }
  }
}
"""

M_COLLECTION_UPDATE = """
mutation collectionUpdate($input: CollectionInput!) {
  collectionUpdate(input: $input) {
    collection {
      id
      title
      descriptionHtml
      seo {
        title
        description
      }
    }
    userErrors {
      field
      message
    }
  }
}
"""

Q_VARIANT_CONTEXT_CORE = """
query($ids: [ID!]!) {
  nodes(ids: $ids) {
    ... on ProductVariant { id product { id } inventoryItem { id } }
  }
}
"""

Q_VARIANT_CONTEXT_MAP = """
query($ids: [ID!]!) {
  nodes(ids: $ids) {
    ... on ProductVariant {
      id
      product {
        id
      }
      inventoryItem {
        id
      }
      media(first: 50) {
        nodes {
          id
        }
      }
    }
  }
}
"""

M_PRODUCT_VARIANTS_BULK_UPDATE = """
mutation productVariantsBulkUpdate(
  $productId: ID!,
  $variants: [ProductVariantsBulkInput!]!,
  $allowPartialUpdates: Boolean
) {
  productVariantsBulkUpdate(
    productId: $productId,
    variants: $variants,
    allowPartialUpdates: $allowPartialUpdates
  ) {
    product {
      id
    }
    productVariants {
      id
      sku
      price
      compareAtPrice
      inventoryItem {
        id
        measurement {
          weight {
            unit
            value
          }
        }
      }
    }
    userErrors {
      field
      message
    }
  }
}
"""


Q_PRODUCT_MEDIA_PAGE = """
query productMediaPage($id: ID!, $first: Int!, $after: String) {
  product(id: $id) {
    id
    media(first: $first, after: $after) {
      pageInfo {
        hasNextPage
        endCursor
      }
      nodes {
        id
        alt
        mediaContentType
        preview {
          status
          image {
            url
          }
        }
        ... on MediaImage {
          image {
            url
          }
        }
      }
    }
  }
}
"""

M_PRODUCT_ADD_MEDIA = """
mutation productAddMedia($product: ProductUpdateInput!, $media: [CreateMediaInput!]) {
  productUpdate(product: $product, media: $media) {
    product {
      id
      media(first: 250) {
        nodes {
          id
          alt
          mediaContentType
          preview {
            status
            image {
              url
            }
          }
          ... on MediaImage {
            image {
              url
            }
          }
        }
      }
    }
    userErrors {
      field
      message
    }
  }
}
"""

M_PRODUCT_REORDER_MEDIA = """
mutation productReorderMedia($id: ID!, $moves: [MoveInput!]!) {
  productReorderMedia(id: $id, moves: $moves) {
    job {
      id
      done
    }
    mediaUserErrors {
      field
      message
      code
    }
    userErrors {
      field
      message
    }
  }
}
"""

Q_JOB_STATUS = """
query jobStatus($id: ID!) {
  node(id: $id) {
    ... on Job {
      id
      done
    }
  }
}
"""

M_VARIANT_APPEND_MEDIA = """
mutation productVariantAppendMedia(
  $productId: ID!,
  $variantMedia: [ProductVariantAppendMediaInput!]!
) {
  productVariantAppendMedia(productId: $productId, variantMedia: $variantMedia) {
    product {
      id
    }
    productVariants {
      id
    }
    userErrors {
      field
      message
      code
    }
  }
}
"""

M_VARIANT_DETACH_MEDIA = """
mutation productVariantDetachMedia(
  $productId: ID!,
  $variantMedia: [ProductVariantDetachMediaInput!]!
) {
  productVariantDetachMedia(productId: $productId, variantMedia: $variantMedia) {
    product {
      id
    }
    productVariants {
      id
    }
    userErrors {
      field
      message
      code
    }
  }
}
"""


# =========================================================
# Small data objects
# =========================================================

@dataclass
class ShopifyClient:
    graph_url: str
    headers: dict[str, str]
    timeout: int = 60


# =========================================================
# Generic utils
# =========================================================

def _utc_run_id(prefix: str = "edit") -> str:
    return dt.datetime.utcnow().strftime(f"{prefix}_%Y%m%d_%H%M%S")


def _now_cn_str() -> str:
    try:
        from zoneinfo import ZoneInfo
        tz = ZoneInfo("Asia/Shanghai")
        return dt.datetime.now(tz).strftime("%Y-%m-%d %H:%M:%S")
    except Exception:
        return dt.datetime.utcnow().strftime("%Y-%m-%d %H:%M:%S")


def _norm_str(x: Any) -> str:
    if x is None:
        return ""
    s = str(x).strip()
    return "" if s.lower() == "nan" else s


def _safe_int(x: Any) -> int:
    try:
        return int(x)
    except Exception:
        return 0


def _chunk_list(items: list[Any], size: int):
    for i in range(0, len(items), size):
        yield i, items[i:i + size]


def _split_items(s: str) -> list[str]:
    s = _norm_str(s)
    if not s:
        return []
    parts = re.split(r"[,\n;|]+", s)
    return [p.strip() for p in parts if p and p.strip()]


def _is_json_array_string(s: str) -> bool:
    s = _norm_str(s)
    if not (s.startswith("[") and s.endswith("]")):
        return False
    try:
        return isinstance(json.loads(s), list)
    except Exception:
        return False


def _upper_strip(s: Any) -> str:
    return _norm_str(s).upper()


def _lower_strip(s: Any) -> str:
    return _norm_str(s).lower()



def _dedupe_keep_order(items: list[str]) -> list[str]:
    seen = set()
    out = []
    for item in items:
        value = _norm_str(item)
        if not value or value in seen:
            continue
        seen.add(value)
        out.append(value)
    return out


def _is_http_url(value: str) -> bool:
    try:
        parts = urlsplit(_norm_str(value))
        return parts.scheme.lower() in {"http", "https"} and bool(parts.netloc)
    except Exception:
        return False


def _normalize_media_url(value: str) -> str:
    """Normalize Shopify CDN URLs for matching while ignoring query strings such as ?v=."""
    s = _norm_str(value)
    if not s:
        return ""
    try:
        parts = urlsplit(s)
        host = parts.netloc.lower()
        path = unquote(parts.path or "").rstrip("/")
        return f"{host}{path}".lower()
    except Exception:
        return s.split("?", 1)[0].split("#", 1)[0].strip().lower()


def _media_basename_key(value: str) -> str:
    normalized = _normalize_media_url(value)
    return normalized.rsplit("/", 1)[-1] if normalized else ""


def _json_array_of_urls(value: str) -> list[str]:
    s = _norm_str(value)
    if not s:
        return []

    try:
        obj = json.loads(s)
    except Exception as e:
        raise ValueError(f"Product image list must be a JSON array: {e}")

    if not isinstance(obj, list):
        raise ValueError("Product image list must be a JSON array")

    urls = _dedupe_keep_order([_norm_str(x) for x in obj])
    invalid = [u for u in urls if not _is_http_url(u)]
    if invalid:
        raise ValueError(f"Invalid image URL(s): {invalid[:3]}")

    return urls


# =========================================================
# Runtime / Secret / Workspace Registry / clients
# =========================================================

@dataclass(frozen=True)
class AccountConfig:
    shop_domain: str
    api_version: str
    gsheet_sa_b64_secret: str
    shopify_token_secret: str


@dataclass(frozen=True)
class SecretValue:
    value: str
    source_type: str
    source_detail: str


def _runtime_mode() -> str:
    try:
        import google.colab  # type: ignore  # noqa: F401
        return "COLAB"
    except Exception:
        return "LOCAL"


def _normalize_project_code(value: Any) -> str:
    return _norm_str(value).upper()


def _normalize_registry_header(value: Any) -> str:
    return re.sub(r"[\s_]+", " ", _norm_str(value).lower()).strip()


def _extract_spreadsheet_id(value: Any) -> str:
    text = _norm_str(value)
    if not text:
        raise ValueError("Workspace Project Registry ID/URL is empty.")
    match = re.search(r"/spreadsheets/d/([A-Za-z0-9_-]+)", text)
    if match:
        return match.group(1)
    if re.fullmatch(r"[A-Za-z0-9_-]+", text):
        return text
    raise ValueError("Workspace Project Registry must be a Google Sheets ID or URL.")


def _workspace_secret_result_to_value(result: Any) -> SecretValue:
    source_detail = result.resolved_name
    if result.path is not None:
        source_detail = str(result.path)
        if result.key:
            source_detail += f"::{result.key}"
    elif result.key:
        source_detail = result.key
    return SecretValue(
        value=result.value,
        source_type=result.source_type,
        source_detail=source_detail,
    )


def read_secret(
    name: str,
    *,
    project_code: str,
    explicit_value: Optional[str] = None,
    secret_home: Optional[str] = None,
) -> SecretValue:
    """Resolve one Secret without printing its value."""
    secret_name = _norm_str(name)
    resolved_project_code = _normalize_project_code(project_code)
    if not secret_name:
        raise RuntimeError("Secret name is empty.")
    if not resolved_project_code:
        raise RuntimeError("PROJECT_CODE is required for Secret resolution.")

    if explicit_value is not None and _norm_str(explicit_value):
        return SecretValue(_norm_str(explicit_value), "EXPLICIT_VALUE", "caller")

    if _runtime_mode() == "COLAB":
        try:
            from google.colab import userdata  # type: ignore
        except Exception as exc:
            raise RuntimeError("Colab Secret adapter is unavailable.") from exc
        value = userdata.get(secret_name)
        if value is None or not str(value).strip():
            raise RuntimeError(
                f"Colab Secret {secret_name!r} is missing or not enabled for this notebook."
            )
        return SecretValue(str(value).strip(), "COLAB_SECRETS", secret_name)

    try:
        from workspace_secret_resolver import WorkspaceSecretResolver
    except Exception as exc:
        raise RuntimeError(
            "Workspace Secret Resolver is required for Local execution. "
            "Install it once into the active Python environment with:\n"
            f"{sys.executable} -m pip install -e "
            "/Users/nikki/Documents/AI_Workspace_Next/Projects/Workspace_Secret_Resolver"
        ) from exc

    resolver = WorkspaceSecretResolver(
        resolved_project_code,
        secret_home=secret_home,
    )
    aliases: Tuple[str, ...] = ()
    normalized_secret_name = secret_name.upper()
    canonical_suffixes = (
        "_GSHEET",
        "_SHOPIFY_ACCESS_TOKEN",
        "_SHOPIFY_TOKEN",
    )
    for suffix in canonical_suffixes:
        if normalized_secret_name.endswith(suffix):
            canonical_name = f"{resolved_project_code}{suffix}"
            if canonical_name != secret_name:
                aliases = (canonical_name,)
            break

    result = resolver.read(secret_name, aliases=aliases)
    return _workspace_secret_result_to_value(result)


def _parse_service_account_text(raw_value: str) -> Tuple[Dict[str, Any], str]:
    raw = _norm_str(raw_value)
    if not raw:
        raise RuntimeError("Google service-account Secret is empty.")

    try:
        info = json.loads(raw)
        secret_format = "RAW_JSON"
    except Exception:
        try:
            padded = raw + "=" * ((4 - len(raw) % 4) % 4)
            info = json.loads(base64.b64decode(padded).decode("utf-8"))
            secret_format = "BASE64_JSON"
        except Exception as exc:
            raise RuntimeError(
                "Google service-account Secret is neither valid raw JSON nor Base64 JSON."
            ) from exc

    required = {"type", "project_id", "private_key", "client_email", "token_uri"}
    missing = sorted(key for key in required if not info.get(key))
    if missing or info.get("type") != "service_account":
        raise RuntimeError(
            "Google Secret is not a complete service-account credential; "
            f"missing={missing}."
        )
    return info, secret_format


def _sheets_error_status(exc: BaseException) -> Optional[int]:
    response = getattr(exc, "response", None)
    status = getattr(response, "status_code", None)
    if status is None:
        status = getattr(response, "status", None)
    try:
        return int(status) if status is not None else None
    except Exception:
        return None


def _is_retryable_sheets_error(exc: BaseException) -> bool:
    status = _sheets_error_status(exc)
    if status == 429 or status in {500, 502, 503, 504}:
        return True
    text = str(exc).lower()
    retry_tokens = (
        "resource_exhausted",
        "ratelimitexceeded",
        "userratelimitexceeded",
        "rate limit exceeded",
        "quota exceeded",
        "too many requests",
    )
    return any(token in text for token in retry_tokens)


def _with_sheets_retry(
    operation,
    *,
    action: str,
    max_attempts: int = 5,
    max_delay: float = 16.0,
):
    attempts = max(1, int(max_attempts))
    for attempt in range(1, attempts + 1):
        try:
            return operation()
        except Exception as exc:
            if not _is_retryable_sheets_error(exc) or attempt >= attempts:
                raise
            delay = min(2 ** (attempt - 1), float(max_delay)) + random.random()
            status = _sheets_error_status(exc)
            reason = f"HTTP {status}" if status is not None else type(exc).__name__
            print(
                "[Sheets retry] "
                f"action={action} | attempt={attempt}/{attempts} | "
                f"reason={reason} | sleep={delay:.1f}s"
            )
            time.sleep(delay)
    raise RuntimeError(f"Sheets operation exhausted retries: {action}")


def _build_gspread_client_from_secret(
    secret: SecretValue,
) -> Tuple[gspread.Client, Dict[str, str]]:
    info, secret_format = _parse_service_account_text(secret.value)
    creds = service_account.Credentials.from_service_account_info(info, scopes=SCOPES)
    return gspread.authorize(creds), {
        "source_type": secret.source_type,
        "source_detail": secret.source_detail,
        "secret_format": secret_format,
        "service_account_email": _norm_str(info.get("client_email")),
    }


def build_gsheet_client(gsheet_sa_value: str) -> gspread.Client:
    """Business-side Google client builder; consumes a resolved Secret value."""
    info, _secret_format = _parse_service_account_text(gsheet_sa_value)
    creds = service_account.Credentials.from_service_account_info(info, scopes=SCOPES)
    return gspread.authorize(creds)


def build_shopify_client(
    shopify_access_token: str,
    shop_domain: str,
    api_version: str,
    http_timeout: int = 60,
) -> ShopifyClient:
    """Business-side Shopify client builder; consumes a resolved token value."""
    token = _norm_str(shopify_access_token)
    if not token:
        raise RuntimeError("Resolved Shopify access token is empty.")
    return ShopifyClient(
        graph_url=f"https://{shop_domain}/admin/api/{api_version}/graphql.json",
        headers={
            "X-Shopify-Access-Token": token,
            "Content-Type": "application/json",
        },
        timeout=http_timeout,
    )


def _load_account_config(
    gc: gspread.Client,
    console_core_url: str,
    tab_cfg_account_id: str,
) -> AccountConfig:
    sh = _with_sheets_retry(
        lambda: gc.open_by_url(console_core_url),
        action="account_config.open_console",
    )
    ws = _with_sheets_retry(
        lambda: sh.worksheet(tab_cfg_account_id),
        action=f"account_config.worksheet:{tab_cfg_account_id}",
    )
    values = _with_sheets_retry(
        ws.get_all_values,
        action=f"account_config.get_all_values:{tab_cfg_account_id}",
    )
    if not values:
        raise ValueError(f"{tab_cfg_account_id} is empty.")

    config: Dict[str, str] = {}
    duplicates: List[str] = []
    for row_number, row in enumerate(values, start=1):
        key = _norm_str(row[0] if row else "").upper()
        value = _norm_str(row[1] if len(row) > 1 else "")
        if not key:
            continue
        if row_number == 1 and key.lower() in {"key", "config_key", "name", "setting"}:
            continue
        if key in config:
            duplicates.append(f"{key}@row{row_number}")
        config[key] = value

    if duplicates:
        raise ValueError(f"Duplicated keys in {tab_cfg_account_id}: {duplicates}")

    required = [
        "SHOP_DOMAIN",
        "SHOPIFY_API_VERSION",
        "GSHEET_SA_B64_SECRET",
        "SHOPIFY_TOKEN_SECRET",
    ]
    missing = [key for key in required if not config.get(key)]
    if missing:
        raise ValueError(f"{tab_cfg_account_id} missing required values: {missing}")

    return AccountConfig(
        shop_domain=config["SHOP_DOMAIN"],
        api_version=config["SHOPIFY_API_VERSION"],
        gsheet_sa_b64_secret=config["GSHEET_SA_B64_SECRET"],
        shopify_token_secret=config["SHOPIFY_TOKEN_SECRET"],
    )


def resolve_workspace_project(
    *,
    project_code: str,
    workspace_registry_id: str,
    workspace_gsheet_secret_name: str = "WORKSPACE_GSHEET",
    workspace_registry_tab: str = "Cfg__Projects",
    secret_home: Optional[str] = None,
    explicit_workspace_sa_value: Optional[str] = None,
    print_progress: bool = True,
) -> Dict[str, str]:
    resolved_project_code = _normalize_project_code(project_code)
    if not resolved_project_code:
        raise ValueError("project_code is required.")

    if print_progress:
        print(
            "[Workspace Registry] resolve bootstrap Secret | "
            f"project={resolved_project_code} | secret={workspace_gsheet_secret_name}"
        )

    workspace_secret = read_secret(
        workspace_gsheet_secret_name,
        project_code="WORKSPACE",
        explicit_value=explicit_workspace_sa_value,
        secret_home=secret_home,
    )
    workspace_gc, auth_meta = _build_gspread_client_from_secret(workspace_secret)

    registry_file_id = _extract_spreadsheet_id(workspace_registry_id)
    registry_book = _with_sheets_retry(
        lambda: workspace_gc.open_by_key(registry_file_id),
        action="workspace_registry.open_by_key",
    )
    worksheet = _with_sheets_retry(
        lambda: registry_book.worksheet(workspace_registry_tab),
        action=f"workspace_registry.worksheet:{workspace_registry_tab}",
    )
    values = _with_sheets_retry(
        worksheet.get_all_values,
        action=f"workspace_registry.get_all_values:{workspace_registry_tab}",
    )
    if not values:
        raise ValueError(f"Workspace Project Registry tab {workspace_registry_tab!r} is empty.")

    header_map: Dict[str, int] = {}
    duplicate_headers: List[str] = []
    for index, raw_header in enumerate(values[0]):
        normalized = _normalize_registry_header(raw_header)
        if not normalized:
            continue
        if normalized in header_map:
            duplicate_headers.append(normalized)
        header_map[normalized] = index
    if duplicate_headers:
        raise ValueError(
            "Workspace Project Registry has duplicate normalized headers: "
            + ", ".join(sorted(set(duplicate_headers)))
        )

    def require_column(*aliases: str) -> int:
        for alias in aliases:
            normalized = _normalize_registry_header(alias)
            if normalized in header_map:
                return header_map[normalized]
        raise ValueError(
            "Workspace Project Registry is missing a required column; "
            f"accepted_aliases={aliases}."
        )

    project_col = require_column("project_code", "project code")
    active_col = require_column("active")
    console_url_col = require_column("console_core_url", "console core url")
    gsheet_secret_col = require_column("gsheet_secret_name", "gsheet secret name")
    account_tab_col = require_column("account_config_tab", "account config tab")
    timezone_col = require_column("timezone", "time zone")
    project_name_col = header_map.get(_normalize_registry_header("project_name"))

    matches: List[Tuple[int, List[Any]]] = []
    width = len(values[0])
    for row_number, raw_row in enumerate(values[1:], start=2):
        row = list(raw_row) + [""] * max(0, width - len(raw_row))
        if _normalize_project_code(row[project_col]) == resolved_project_code:
            matches.append((row_number, row))
    if not matches:
        raise ValueError(
            f"Workspace Project Registry has no row for project_code={resolved_project_code}."
        )
    if len(matches) > 1:
        raise ValueError(
            "Workspace Project Registry has duplicate rows for "
            f"project_code={resolved_project_code}; "
            f"rows={[row_number for row_number, _ in matches]}."
        )

    source_row, row = matches[0]
    if _norm_str(row[active_col]).lower() not in {"true", "1", "yes", "y", "是"}:
        raise ValueError(
            "Workspace Project Registry project is inactive: "
            f"project_code={resolved_project_code}, row={source_row}."
        )

    route = {
        "project_code": resolved_project_code,
        "project_name": _norm_str(row[project_name_col]) if project_name_col is not None else "",
        "console_core_url": _norm_str(row[console_url_col]),
        "gsheet_secret_name": _norm_str(row[gsheet_secret_col]),
        "account_config_tab": _norm_str(row[account_tab_col]),
        "timezone": _norm_str(row[timezone_col]),
        "registry_source_row": str(source_row),
        "workspace_auth_source_type": _norm_str(auth_meta.get("source_type")),
    }
    empty_required = [
        key
        for key in ("console_core_url", "gsheet_secret_name", "account_config_tab", "timezone")
        if not route[key]
    ]
    if empty_required:
        raise ValueError(
            "Workspace Project Registry route has empty required values: "
            f"project_code={resolved_project_code}; fields={empty_required}; row={source_row}."
        )

    if print_progress:
        print(
            "[Workspace Registry] resolved | "
            f"project={route['project_code']} | row={source_row} | "
            f"secret={route['gsheet_secret_name']} | "
            f"account_tab={route['account_config_tab']} | timezone={route['timezone']}"
        )
    return route


def resolve_runtime_context(
    *,
    project_code: str,
    workspace_registry_id: str,
    workspace_gsheet_secret_name: str = "WORKSPACE_GSHEET",
    workspace_registry_tab: str = "Cfg__Projects",
    secret_home: Optional[str] = None,
    print_progress: bool = True,
) -> Dict[str, Any]:
    route = resolve_workspace_project(
        project_code=project_code,
        workspace_registry_id=workspace_registry_id,
        workspace_gsheet_secret_name=workspace_gsheet_secret_name,
        workspace_registry_tab=workspace_registry_tab,
        secret_home=secret_home,
        print_progress=print_progress,
    )

    project_google_secret = read_secret(
        route["gsheet_secret_name"],
        project_code=route["project_code"],
        secret_home=secret_home,
    )
    gc, google_auth_meta = _build_gspread_client_from_secret(project_google_secret)
    account = _load_account_config(
        gc,
        route["console_core_url"],
        route["account_config_tab"],
    )
    if account.gsheet_sa_b64_secret != route["gsheet_secret_name"]:
        raise ValueError(
            "Workspace Registry Google Secret does not match Cfg__account_id. "
            f"registry={route['gsheet_secret_name']}; cfg={account.gsheet_sa_b64_secret}"
        )

    shopify_secret = read_secret(
        account.shopify_token_secret,
        project_code=route["project_code"],
        secret_home=secret_home,
    )

    if print_progress:
        print(
            "[Runtime Auth] ready | "
            f"project={route['project_code']} | "
            f"google_source={google_auth_meta['source_type']} | "
            f"shopify_source={shopify_secret.source_type} | "
            f"shop={account.shop_domain} | api={account.api_version}"
        )

    return {
        "project_route": route,
        "account": {
            "shop_domain": account.shop_domain,
            "api_version": account.api_version,
            "gsheet_secret_name": account.gsheet_sa_b64_secret,
            "shopify_token_secret_name": account.shopify_token_secret,
        },
        "credentials": {
            "gsheet_sa_value": project_google_secret.value,
            "shopify_access_token": shopify_secret.value,
        },
        "auth": {
            "runtime_mode": _runtime_mode(),
            "project_google_secret_source_type": google_auth_meta["source_type"],
            "project_google_secret_format": google_auth_meta["secret_format"],
            "shopify_secret_source_type": shopify_secret.source_type,
            "service_account_email": google_auth_meta["service_account_email"],
        },
    }


def update_existing_notebook_registry_row(
    *,
    project_code: str,
    registry_mode: str,
    console_core_url: str,
    bootstrap_gsheet_secret_name: str,
    registry_tab: str,
    job_name: str,
    sheet_label: str,
    tab_name: str,
    current_colab_url: str = "",
    current_colab_name: str = "",
    secret_home: Optional[str] = None,
    print_progress: bool = True,
) -> Dict[str, Any]:
    mode = _norm_str(registry_mode).upper() or "OFF"
    allowed = {"OFF", "CHECK", "UPDATE_URL", "UPDATE_URL_AND_NAME"}
    if mode not in allowed:
        raise ValueError(f"registry_mode must be one of {sorted(allowed)}.")
    if mode == "OFF":
        if print_progress:
            print(
                "[Registry] mode=OFF | "
                f"job_name={job_name} | sheet_label={sheet_label} | tab_name={tab_name}"
            )
        return {"status": "OFF", "changed_fields": [], "target_row": None}

    if mode in {"UPDATE_URL", "UPDATE_URL_AND_NAME"} and not _norm_str(current_colab_url):
        raise ValueError(f"registry_mode={mode} requires current_colab_url.")
    if mode == "UPDATE_URL_AND_NAME" and not _norm_str(current_colab_name):
        raise ValueError("UPDATE_URL_AND_NAME requires current_colab_name.")

    sa_secret = read_secret(
        bootstrap_gsheet_secret_name,
        project_code=project_code,
        secret_home=secret_home,
    )
    gc, auth_meta = _build_gspread_client_from_secret(sa_secret)
    sh = _with_sheets_retry(
        lambda: gc.open_by_url(console_core_url),
        action="registry.open_console",
    )
    worksheet = _with_sheets_retry(
        lambda: sh.worksheet(registry_tab),
        action=f"registry.worksheet:{registry_tab}",
    )
    values = _with_sheets_retry(
        worksheet.get_all_values,
        action=f"registry.get_all_values:{registry_tab}",
    )
    if not values:
        raise ValueError(f"Registry tab {registry_tab!r} is empty.")

    header_map: Dict[str, int] = {}
    duplicate_headers: List[str] = []
    for index, raw_header in enumerate(values[0]):
        normalized = _normalize_registry_header(raw_header)
        if not normalized:
            continue
        if normalized in header_map:
            duplicate_headers.append(normalized)
        header_map[normalized] = index
    if duplicate_headers:
        raise ValueError(
            "Registry tab has duplicate normalized headers: "
            + ", ".join(sorted(set(duplicate_headers)))
        )

    def require_column(*aliases: str) -> int:
        for alias in aliases:
            key = _normalize_registry_header(alias)
            if key in header_map:
                return header_map[key]
        raise ValueError(
            f"Registry tab is missing required column; accepted aliases={aliases}."
        )

    job_col = require_column("job_name", "job name")
    label_col = require_column("sheet_label", "sheet label")
    tab_col = require_column("Tab name", "sheet name", "sheet_name")
    url_col = require_column("colab_url", "colab url")
    name_col = require_column("colab_name", "colab name")

    wanted = (
        _norm_str(job_name).lower(),
        _norm_str(sheet_label).lower(),
        _norm_str(tab_name).lower(),
    )
    matches: List[int] = []
    for row_index, row in enumerate(values[1:], start=2):
        padded = list(row) + [""] * max(0, len(values[0]) - len(row))
        logical_key = (
            _norm_str(padded[job_col]).lower(),
            _norm_str(padded[label_col]).lower(),
            _norm_str(padded[tab_col]).lower(),
        )
        if logical_key == wanted:
            matches.append(row_index)
    if not matches:
        raise ValueError(
            "Registry target row was not found. This function never appends. "
            f"logical_key={wanted}"
        )
    if len(matches) > 1:
        raise ValueError(
            f"Registry logical key is duplicated at rows={matches}; no row was changed."
        )

    row_number = matches[0]
    current_row = values[row_number - 1] + [""] * max(
        0, len(values[0]) - len(values[row_number - 1])
    )
    changes: List[Tuple[str, int, str, str]] = []
    provided_url = _norm_str(current_colab_url)
    provided_name = _norm_str(current_colab_name)
    if provided_url and _norm_str(current_row[url_col]) != provided_url:
        changes.append(("colab_url", url_col + 1, _norm_str(current_row[url_col]), provided_url))
    if provided_name and _norm_str(current_row[name_col]) != provided_name:
        changes.append(("colab_name", name_col + 1, _norm_str(current_row[name_col]), provided_name))

    if mode == "CHECK":
        status = "CHANGE_DETECTED" if changes else "NO_CHANGE"
    else:
        permitted = {"colab_url"} if mode == "UPDATE_URL" else {"colab_url", "colab_name"}
        applied = [change for change in changes if change[0] in permitted]
        for field_name, column_number, _old_value, new_value in applied:
            _with_sheets_retry(
                lambda rn=row_number, cn=column_number, nv=new_value: worksheet.update_cell(rn, cn, nv),
                action=f"registry.update_cell:{field_name}",
            )
        changes = applied
        status = "UPDATED" if changes else "NO_CHANGE"

    if print_progress:
        print(
            "[Registry] "
            f"row={row_number} | status={status} | "
            f"changed_fields={[item[0] for item in changes]}"
        )
    return {
        "status": status,
        "target_row": row_number,
        "changed_fields": [item[0] for item in changes],
        "auth_source_type": auth_meta["source_type"],
    }


class _PartialGqlError(RuntimeError):
    """Preserve successful sibling aliases when GraphQL returns partial data."""

    def __init__(self, data: dict, errors: list):
        super().__init__(f"GraphQL partial response: {errors}")
        self.data = data
        self.errors = errors


class _RetryableGqlError(RuntimeError):
    def __init__(self, message, retry_after=None):
        super().__init__(message)
        self.retry_after = retry_after


@contextmanager
def _request_heartbeat(label: str, interval: float = 15.0):
    """Keep a blocked HTTP request visible; never print headers or payloads."""
    stopped = threading.Event()
    started = time.perf_counter()

    def report():
        while not stopped.wait(interval):
            print(f"[Shopify waiting] {label} | request_elapsed="
                  f"{time.perf_counter() - started:.1f}s | 请求尚未返回", flush=True)

    worker = threading.Thread(target=report, daemon=True)
    worker.start()
    try:
        yield
    finally:
        stopped.set()
        worker.join()


def _gql_operation_label(query: str) -> str:
    # Only a schema field name is logged, never variables, IDs, or credentials.
    match = re.search(r"\{\s*(?:\w+\s*:\s*)?(\w+)", query)
    return match.group(1) if match else "GraphQL"


def _batch_begin(label: str, ids: list[str], size: int):
    started = time.perf_counter()
    batches = (len(ids) + size - 1) // size
    print(f"[{label}] 开始 | unique_ids={len(ids)} | batches={batches} | batch_size={size}", flush=True)
    return started, batches


def _batch_done(label: str, number: int, batches: int, done: int, total: int,
                started: float, batch_started: float):
    elapsed = time.perf_counter() - started
    eta = elapsed / done * (total - done) if done else 0.0
    print(f"[{label}] batch={number}/{batches} 完成 | ids={done}/{total} | "
          f"batch_elapsed={time.perf_counter() - batch_started:.1f}s | "
          f"elapsed={elapsed:.1f}s | eta≈{eta:.0f}s", flush=True)


def gql(client: ShopifyClient, query: str, variables: Optional[dict] = None, retries: int = 6) -> dict:
    """Retry transient errors visibly; schema errors fail immediately."""
    payload = {"query": query, "variables": variables or {}}
    label = _gql_operation_label(query)
    last_reason = "unknown"
    attempts = max(1, int(retries))
    for i in range(attempts):
        try:
            with _request_heartbeat(f"operation={label} | attempt={i + 1}/{attempts}"):
                r = requests.post(client.graph_url, headers=client.headers,
                                  json=payload, timeout=client.timeout)
            try:
                data = r.json()
            except Exception:
                data = {}
            if r.status_code == 429 or r.status_code >= 500:
                try:
                    retry_after = float(r.headers.get("Retry-After", "0"))
                except (ValueError, TypeError):
                    retry_after = 0.0
                raise _RetryableGqlError(f"HTTP {r.status_code}", retry_after)
            if r.status_code >= 400:
                raise RuntimeError(f"Shopify operation={label} | HTTP {r.status_code} | {data.get('errors', 'request rejected')}")
            errors = data.get("errors") or []
            if errors:
                codes = {(e.get("extensions") or {}).get("code") for e in errors if isinstance(e, dict)}
                if "THROTTLED" in codes:
                    cost = (data.get("extensions") or {}).get("cost") or {}
                    throttle = cost.get("throttleStatus") or {}
                    required = float(cost.get("requestedQueryCost") or 0)
                    available = float(throttle.get("currentlyAvailable") or 0)
                    restore = float(throttle.get("restoreRate") or 0)
                    delay = max(0.0, (required - available) / restore) if restore > 0 else 0.0
                    raise _RetryableGqlError("THROTTLED（Shopify 限流）", delay)
                if isinstance(data.get("data"), dict):
                    raise _PartialGqlError(data["data"], errors)
                raise RuntimeError(f"Shopify operation={label} | {errors}")
            if data.get("data") is None:
                raise RuntimeError(f"Shopify operation={label} | response has no data (HTTP {r.status_code})")
            return data["data"]
        except (requests.Timeout, requests.ConnectionError, _RetryableGqlError) as exc:
            if isinstance(exc, requests.Timeout):
                last_reason = f"请求超时（timeout={client.timeout}s）"
            elif isinstance(exc, requests.ConnectionError):
                last_reason = "网络连接失败（ConnectionError）"
            else:
                last_reason = str(exc)
            if i >= attempts - 1:
                print(f"[Shopify failed] operation={label} | attempts={attempts} | reason={last_reason}", flush=True)
                break
            suggested = getattr(exc, "retry_after", None) or 0.0
            delay = min(60.0, max(min(2 ** i, 12) + random.random(), suggested))
            print(f"[Shopify retry] operation={label} | attempt={i + 1}/{attempts} | "
                  f"reason={last_reason} | wait={delay:.1f}s | next_attempt={i + 2}/{attempts}", flush=True)
            time.sleep(delay)
    raise RuntimeError(f"GraphQL failed after {attempts} attempts | operation={label} | reason={last_reason}")


def get_sheet_url_by_label(
    gc: gspread.Client,
    console_core_url: str,
    site_code: str,
    label: str,
    cfg_sites_tab: str = CFG_SITES_TAB_DEFAULT,
) -> str:
    sh = _with_sheets_retry(
        lambda: gc.open_by_url(console_core_url),
        action="cfg_sites.open_console",
    )
    ws = _with_sheets_retry(
        lambda: sh.worksheet(cfg_sites_tab),
        action=f"cfg_sites.worksheet:{cfg_sites_tab}",
    )
    rows = _with_sheets_retry(
        ws.get_all_records,
        action=f"cfg_sites.get_all_records:{cfg_sites_tab}",
    )
    df = pd.DataFrame(rows)

    if df.empty:
        raise ValueError(f"{cfg_sites_tab} is empty")

    for c in ["site_code", "label", "sheet_url"]:
        if c not in df.columns:
            raise ValueError(f"{cfg_sites_tab} missing required column: {c}")

    df["site_code"] = df["site_code"].astype(str).str.strip().str.upper()
    df["label"] = df["label"].astype(str).str.strip()
    df["sheet_url"] = df["sheet_url"].astype(str).str.strip()

    m = df[
        (df["site_code"] == site_code.strip().upper())
        & (df["label"] == label.strip())
        & (df["sheet_url"] != "")
    ].copy()

    if m.empty:
        raise ValueError(f"Cannot find sheet_url for site_code={site_code}, label={label} in {cfg_sites_tab}")

    return m.iloc[0]["sheet_url"]


def open_ws_by_label_and_title(
    gc: gspread.Client,
    console_core_url: str,
    site_code: str,
    label: str,
    worksheet_title: str,
    cfg_sites_tab: str = CFG_SITES_TAB_DEFAULT,
):
    sheet_url = get_sheet_url_by_label(
        gc=gc,
        console_core_url=console_core_url,
        site_code=site_code,
        label=label,
        cfg_sites_tab=cfg_sites_tab,
    )
    sh = _with_sheets_retry(
        lambda: gc.open_by_url(sheet_url),
        action=f"target.open_by_url:{label}",
    )
    ws = _with_sheets_retry(
        lambda: sh.worksheet(worksheet_title),
        action=f"target.worksheet:{label}:{worksheet_title}",
    )
    return sh, ws, sheet_url


# =========================================================
# Runlog
# =========================================================

class RunLogger:
    def __init__(
        self,
        gc: gspread.Client,
        runlog_sheet_url: str,
        runlog_tab_name: str,
        run_id: str,
        job_name: str,
        site_code: str,
        flush_every: int = 200,
    ):
        self.gc = gc
        self.runlog_sheet_url = runlog_sheet_url
        self.runlog_tab_name = runlog_tab_name
        self.run_id = run_id
        self.job_name = job_name
        self.site_code = site_code
        self.flush_every = flush_every
        self._buf: list[list[Any]] = []

        sh = _with_sheets_retry(
            lambda: gc.open_by_url(runlog_sheet_url),
            action="runlog.open_by_url",
        )
        try:
            self.ws = _with_sheets_retry(
                lambda: sh.worksheet(runlog_tab_name),
                action=f"runlog.worksheet:{runlog_tab_name}",
            )
        except gspread.WorksheetNotFound:
            # Creation is intentionally not retried after an uncertain response.
            self.ws = sh.add_worksheet(
                title=runlog_tab_name,
                rows=1000,
                cols=len(RUNLOG_HEADER),
            )

        _with_sheets_retry(
            lambda: self.ws.update(range_name="A1:R1", values=[RUNLOG_HEADER]),
            action=f"runlog.header:{runlog_tab_name}",
        )

    def log_row(
        self,
        *,
        phase: str,
        log_type: str,
        status: str,
        entity_type: str = "",
        gid: str = "",
        field_key: str = "",
        rows_loaded: int = 0,
        rows_pending: int = 0,
        rows_recognized: int = 0,
        rows_planned: int = 0,
        rows_written: int = 0,
        rows_skipped: int = 0,
        message: str = "",
        error_reason: str = "",
    ):
        self._buf.append([
            self.run_id,
            _now_cn_str(),
            self.job_name,
            phase,
            log_type,
            status,
            self.site_code,
            entity_type,
            gid,
            field_key,
            rows_loaded,
            rows_pending,
            rows_recognized,
            rows_planned,
            rows_written,
            rows_skipped,
            message,
            error_reason,
        ])

        if len(self._buf) >= self.flush_every:
            self.flush()

    def flush(self):
        if not self._buf:
            return

        pending = list(self._buf)
        _with_sheets_retry(
            lambda: self.ws.append_rows(
                pending,
                value_input_option="RAW",
                table_range="A:R",
            ),
            action=f"runlog.append_rows:{self.runlog_tab_name}",
            max_attempts=6,
            max_delay=20.0,
        )
        self._buf = []


def log_grouped_details(
    logger: RunLogger,
    *,
    phase: str,
    status: str,
    rows_loaded: int,
    rows_pending: int,
    rows_recognized: int,
    rows_planned: int,
    rows_written: int,
    rows_skipped: int,
    detail_rows: list[dict[str, Any]],
    max_per_reason: int = 2,
):
    grouped = defaultdict(list)
    for r in detail_rows:
        reason = _norm_str(r.get("error_reason")) or "unknown"
        grouped[reason].append(r)

    for reason, items in grouped.items():
        for row in items[:max_per_reason]:
            logger.log_row(
                phase=phase,
                log_type="detail",
                status=status,
                entity_type=_norm_str(row.get("entity_type")),
                gid=_norm_str(row.get("gid") or row.get("owner_id")),
                field_key=_norm_str(row.get("field_key")),
                rows_loaded=rows_loaded,
                rows_pending=rows_pending,
                rows_recognized=rows_recognized,
                rows_planned=rows_planned,
                rows_written=rows_written,
                rows_skipped=rows_skipped,
                message=_norm_str(row.get("message")),
                error_reason=reason,
            )


# =========================================================
# Load input
# =========================================================

def load_edit_core(ws_edit) -> pd.DataFrame:
    rows = _with_sheets_retry(
        # Edit__Core is a text contract. In particular, desired_value can
        # contain comma-delimited numeric IDs. gspread's default numericisation
        # removes those commas as if they were thousands separators, corrupting
        # a reference list before business parsing sees it.
        lambda: ws_edit.get_all_records(numericise_ignore=["all"]),
        action=f"input.get_all_records:{ws_edit.title}",
    )
    df = pd.DataFrame(rows)

    # Edit__Core requires the five operation columns below. The remaining
    # operational columns are optional and are created as blank when absent.
    required_cols = ["entity_type", "gid_or_handle", "field_key", "desired_value", "action"]
    optional_cols = ["mode", "append_sep", "note", "run_id"]

    missing = [c for c in required_cols if c not in df.columns]
    if missing:
        raise ValueError(f"Edit__Core missing required columns: {missing}")

    for c in optional_cols:
        if c not in df.columns:
            df[c] = ""

    all_cols = required_cols + optional_cols
    df["_sheet_row"] = range(2, 2 + len(df))

    for c in all_cols:
        df[c] = df[c].astype(str).fillna("").replace("nan", "").str.strip()

    return df


def filter_pending_rows(
    df: pd.DataFrame,
    mode_default: str,
    only_entity_types: Optional[set[str]],
    only_field_prefixes: Optional[set[str]],
) -> pd.DataFrame:
    d = df.copy()

    d = d[d["run_id"].eq("")]
    d["entity_type"] = d["entity_type"].str.upper().str.strip()
    d["action"] = d["action"].str.upper().str.strip()
    d["mode"] = d["mode"].replace("", mode_default).str.upper().str.strip()

    if only_entity_types:
        allow = {x.upper() for x in only_entity_types}
        d = d[d["entity_type"].isin(allow)]

    if only_field_prefixes:
        prefixes = tuple(only_field_prefixes)
        d = d[d["field_key"].str.startswith(prefixes)]

    d = d[~d["action"].isin(["SKIP", ""])]

    return d


# =========================================================
# Recognition
# =========================================================

def parse_metafield_key(field_key: str):
    field_key = _norm_str(field_key)
    if field_key.startswith("mf."):
        prefix = "mf."
    elif field_key.startswith("v_mf."):
        prefix = "v_mf."
    else:
        return None

    rest = field_key[len(prefix):]
    parts = rest.split(".")
    if len(parts) < 2:
        return None

    namespace = parts[0]
    key = ".".join(parts[1:])
    if not namespace or not key:
        return None

    return prefix, namespace, key


def normalize_owner_ref(entity_type: str, gid_or_handle: str) -> str:
    s = _norm_str(gid_or_handle)
    if s.startswith("gid://"):
        return s

    if re.fullmatch(r"\d+", s):
        if entity_type == "PRODUCT":
            return f"gid://shopify/Product/{s}"
        if entity_type == "VARIANT":
            return f"gid://shopify/ProductVariant/{s}"
        if entity_type == "COLLECTION":
            return f"gid://shopify/Collection/{s}"
        if entity_type == "PAGE":
            return f"gid://shopify/Page/{s}"

    return s


def validate_row(entity_type: str, field_key: str, action: str) -> tuple[bool, str]:
    et = _upper_strip(entity_type)
    fk = _norm_str(field_key)
    act = _upper_strip(action)

    if et not in SUPPORTED_ENTITY_TYPES:
        return False, "unsupported_entity_type"

    if not fk.startswith(ALLOWED_PREFIXES):
        return False, "field_key_not_recognized"

    if fk.startswith(FORBIDDEN_SHOPIFY_PREFIXES):
        return False, "forbidden_shopify_prefixed_field_key"

    if fk.startswith("mf."):
        parsed = parse_metafield_key(fk)
        if not parsed:
            return False, "field_key_not_recognized"
        if et == "VARIANT":
            return False, "prefix_entity_mismatch"
        if act not in SUPPORTED_METAFIELD_ACTIONS:
            return False, "action_not_supported"

    elif fk.startswith("v_mf."):
        parsed = parse_metafield_key(fk)
        if not parsed:
            return False, "field_key_not_recognized"
        if et != "VARIANT":
            return False, "prefix_entity_mismatch"
        if act not in SUPPORTED_METAFIELD_ACTIONS:
            return False, "action_not_supported"

    elif fk == PRODUCT_IMAGES_FIELD_KEY:
        if et != "PRODUCT":
            return False, "core_entity_mismatch"
        if act not in SUPPORTED_PRODUCT_MEDIA_ACTIONS:
            return False, "action_not_supported"

    elif fk == VARIANT_IMAGE_FIELD_KEY:
        if et != "VARIANT":
            return False, "core_entity_mismatch"
        if act not in SUPPORTED_VARIANT_MEDIA_ACTIONS:
            return False, "action_not_supported"

    elif fk == "core.tags":
        if et != "PRODUCT":
            return False, "core_entity_mismatch"
        if act not in SUPPORTED_CORE_TAG_ACTIONS:
            return False, "action_not_supported"

    elif fk == "core.status":
        if et != "PRODUCT":
            return False, "core_entity_mismatch"
        if act not in SUPPORTED_PRODUCT_STATUS_ACTIONS:
            return False, "action_not_supported"

    elif fk == "core.description":
        if et not in {"PRODUCT", "COLLECTION"}:
            return False, "core_entity_mismatch"
        if act not in SUPPORTED_CORE_SCALAR_ACTIONS:
            return False, "action_not_supported"

    elif fk in PAGE_CORE_KEYS:
        if et not in {"PRODUCT", "COLLECTION", "PAGE"}:
            return False, "core_entity_mismatch"
        if et == "PAGE" and act == "CLEAR":
            # Shopify Admin API currently has no supported way to clear Page SEO
            # title/description back to blank/default. Fail closed instead of
            # pretending that deleting or blanking the backing metafield is safe.
            return False, "page_seo_clear_not_supported_by_shopify_api"
        if act not in SUPPORTED_CORE_SCALAR_ACTIONS:
            return False, "action_not_supported"

    elif fk == "core.title":
        if et not in {"PRODUCT", "COLLECTION"}:
            return False, "core_entity_mismatch"
        if act not in SUPPORTED_CORE_SCALAR_ACTIONS:
            return False, "action_not_supported"

    elif fk in {
        "core.product_type",
        "core.description_html",
        "core.vendor",
    }:
        if et != "PRODUCT":
            return False, "core_entity_mismatch"
        if act not in SUPPORTED_CORE_SCALAR_ACTIONS:
            return False, "action_not_supported"

    elif fk in {"core.weight", "core.weight_unit"}:
        if et != "VARIANT":
            return False, "core_entity_mismatch"
        if act not in SUPPORTED_CORE_SCALAR_ACTIONS:
            return False, "action_not_supported"

    elif fk == "core.sku":
        if et != "VARIANT":
            return False, "core_entity_mismatch"
        if act not in SUPPORTED_CORE_SKU_ACTIONS:
            return False, "action_not_supported"

    elif fk == "core.cost":
        if et != "VARIANT":
            return False, "core_entity_mismatch"
        if act not in SUPPORTED_CORE_COST_ACTIONS:
            return False, "action_not_supported"

    elif fk == "core.price":
        if et != "VARIANT":
            return False, "core_entity_mismatch"
        if act not in SUPPORTED_CORE_PRICE_ACTIONS:
            return False, "action_not_supported"

    elif fk == "core.compare_at_price":
        if et != "VARIANT":
            return False, "core_entity_mismatch"
        if act not in SUPPORTED_CORE_COMPARE_AT_ACTIONS:
            return False, "action_not_supported"

    else:
        return False, "field_key_not_recognized"

    return True, ""

def recognize_rows(df_work: pd.DataFrame, mode_default: str) -> tuple[pd.DataFrame, pd.DataFrame]:
    good_rows = []
    bad_rows = []

    for idx, r in df_work.iterrows():
        entity_type = _upper_strip(r.get("entity_type"))
        field_key = _norm_str(r.get("field_key"))
        action = _upper_strip(r.get("action"))
        mode = _upper_strip(r.get("mode") or mode_default)
        desired = _norm_str(r.get("desired_value"))
        owner_raw = _norm_str(r.get("gid_or_handle"))
        owner_ref = normalize_owner_ref(entity_type, owner_raw)
        sheet_row = int(r.get("_sheet_row", -1))

        ok, reason = validate_row(entity_type, field_key, action)
        if not ok:
            bad_rows.append({
                "sheet_row": sheet_row,
                "entity_type": entity_type,
                "gid_or_handle": owner_raw,
                "field_key": field_key,
                "action": action,
                "mode": mode,
                "reason": reason,
                "desired_value": desired,
            })
            continue

        # SKU updates must be anchored to an immutable Variant identifier.
        # Do not resolve core.sku rows from the old SKU value.
        if field_key == "core.sku":
            is_variant_gid = bool(re.fullmatch(r"gid://shopify/ProductVariant/\d+", owner_raw))
            is_variant_numeric_id = bool(re.fullmatch(r"\d+", owner_raw))
            if not (is_variant_gid or is_variant_numeric_id):
                bad_rows.append({
                    "sheet_row": sheet_row,
                    "entity_type": entity_type,
                    "gid_or_handle": owner_raw,
                    "field_key": field_key,
                    "action": action,
                    "mode": mode,
                    "reason": "sku_update_requires_variant_id",
                    "desired_value": desired,
                })
                continue

            if desired == "":
                bad_rows.append({
                    "sheet_row": sheet_row,
                    "entity_type": entity_type,
                    "gid_or_handle": owner_raw,
                    "field_key": field_key,
                    "action": action,
                    "mode": mode,
                    "reason": "sku_cannot_be_empty",
                    "desired_value": desired,
                })
                continue

        if field_key in MEDIA_CORE_KEYS:
            row_type = "media"
        else:
            row_type = "core" if field_key.startswith("core.") else "metafield"

        rec = {
            "_row_index": idx,
            "sheet_row": sheet_row,
            "row_type": row_type,
            "entity_type": entity_type,
            "owner_ref": owner_ref,
            "owner_raw": owner_raw,
            "field_key": field_key,
            "action": action,
            "mode": mode,
            "desired_value": desired,
            "note": _norm_str(r.get("note")),
        }

        if row_type == "metafield":
            prefix, ns, key = parse_metafield_key(field_key)
            rec["prefix"] = prefix
            rec["namespace"] = ns
            rec["key"] = key

        good_rows.append(rec)

    return pd.DataFrame(good_rows), pd.DataFrame(bad_rows)


# =========================================================
# Owner resolution + existence preflight
# =========================================================

def normalize_gid_or_numeric(entity_type: str, ref: str) -> Optional[str]:
    s = _norm_str(ref)
    if s.startswith("gid://"):
        return s
    if re.fullmatch(r"\d+", s):
        if entity_type == "PRODUCT":
            return f"gid://shopify/Product/{s}"
        if entity_type == "VARIANT":
            return f"gid://shopify/ProductVariant/{s}"
        if entity_type == "COLLECTION":
            return f"gid://shopify/Collection/{s}"
        if entity_type == "PAGE":
            return f"gid://shopify/Page/{s}"
    return None


def resolve_product_by_handle(client: ShopifyClient, handle: str) -> Optional[str]:
    data = gql(client, Q_PRODUCT_BY_HANDLE, {"handle": handle})
    node = data.get("productByHandle")
    return node["id"] if node else None


def resolve_collection_by_handle(client: ShopifyClient, handle: str) -> Optional[str]:
    data = gql(client, Q_COLLECTION_BY_HANDLE, {"handle": handle})
    node = data.get("collectionByHandle")
    return node["id"] if node else None


def resolve_page_by_handle(client: ShopifyClient, handle: str) -> Optional[str]:
    q = f'handle:"{handle}"'
    data = gql(client, Q_PAGES_BY_QUERY, {"q": q, "first": 5})
    edges = ((data.get("pages") or {}).get("edges") or [])
    return edges[0]["node"]["id"] if edges else None


def resolve_variant_by_sku(client: ShopifyClient, sku: str) -> Optional[str]:
    q = f'sku:"{sku}"'
    data = gql(client, Q_VARIANTS_BY_QUERY, {"q": q, "first": 5})
    edges = ((data.get("productVariants") or {}).get("edges") or [])
    return edges[0]["node"]["id"] if edges else None


def nodes_exist_map(client: ShopifyClient, ids: list[str], chunk_size: int = 80) -> dict[str, bool]:
    out = {}
    ids = _dedupe_keep_order([x for x in ids if isinstance(x, str) and x.strip()])
    size = max(1, min(int(chunk_size), 250))
    started, batches = _batch_begin("owner-existence", ids, size)
    for number, (offset, part) in enumerate(_chunk_list(ids, size), 1):
        batch_started = time.perf_counter()
        print(f"[owner-existence] batch={number}/{batches} 查询中 | ids={offset + 1}..{offset + len(part)}", flush=True)
        data = gql(client, Q_NODES_EXIST, {"ids": part})
        nodes = data.get("nodes") or []
        exist_set = {n["id"] for n in nodes if n and n.get("id")}
        for x in part:
            out[x] = x in exist_set
        _batch_done("owner-existence", number, batches, offset + len(part), len(ids), started, batch_started)
    return out


def resolve_owner_ids(client: ShopifyClient, df_parsed: pd.DataFrame) -> pd.DataFrame:
    df_ready = df_parsed.copy()
    df_ready["owner_id"] = df_ready.apply(
        lambda r: normalize_gid_or_numeric(r["entity_type"], r["owner_ref"]),
        axis=1,
    )

    mask_need = df_ready["owner_id"].isna() & df_ready["owner_ref"].ne("")
    need = df_ready.loc[mask_need, ["entity_type", "owner_ref"]].drop_duplicates()

    cache_product = {}
    cache_collection = {}
    cache_page = {}
    cache_variant = {}

    def resolve_one(entity_type: str, ref: str):
        if entity_type == "PRODUCT":
            if ref in cache_product:
                return cache_product[ref]
            v = resolve_product_by_handle(client, ref)
            cache_product[ref] = v
            return v

        if entity_type == "COLLECTION":
            if ref in cache_collection:
                return cache_collection[ref]
            v = resolve_collection_by_handle(client, ref)
            cache_collection[ref] = v
            return v

        if entity_type == "PAGE":
            if ref in cache_page:
                return cache_page[ref]
            v = resolve_page_by_handle(client, ref)
            cache_page[ref] = v
            return v

        if entity_type == "VARIANT":
            if ref in cache_variant:
                return cache_variant[ref]
            v = resolve_variant_by_sku(client, ref)
            cache_variant[ref] = v
            return v

        return None

    print(f"[owner-resolution] input_rows={len(df_ready)} | direct_id_rows={int(df_ready['owner_id'].notna().sum())} | "
          f"handle_or_sku_lookups={len(need)}", flush=True)
    lookup_started = time.perf_counter()
    lookup_errors = 0
    resolved_map = {}
    for lookup_no, row in enumerate(need.itertuples(index=False), 1):
        try:
            resolved_map[(row.entity_type, row.owner_ref)] = resolve_one(row.entity_type, row.owner_ref)
        except Exception as exc:
            lookup_errors += 1
            print(f"[owner-resolution error] lookup={lookup_no}/{len(need)} | entity={row.entity_type} | "
                  f"reason={type(exc).__name__}: {str(exc)[:250]}", flush=True)
            resolved_map[(row.entity_type, row.owner_ref)] = None
        if lookup_no == 1 or lookup_no % 25 == 0 or lookup_no == len(need):
            print(f"[owner-resolution] lookups={lookup_no}/{len(need)} | errors={lookup_errors} | "
                  f"elapsed={time.perf_counter() - lookup_started:.1f}s", flush=True)

    df_ready["owner_id"] = df_ready.apply(
        lambda r: r["owner_id"] if r["owner_id"] else resolved_map.get((r["entity_type"], r["owner_ref"])),
        axis=1,
    )

    df_ready["_skip_reason"] = ""
    df_ready.loc[df_ready["owner_id"].isna() | (df_ready["owner_id"].astype(str).str.strip() == ""), "_skip_reason"] = "cannot_resolve_owner_id"

    mask_has_owner = df_ready["_skip_reason"].eq("")
    unique_owner_ids = df_ready.loc[mask_has_owner, "owner_id"].astype(str).drop_duplicates().tolist()

    exist_map = nodes_exist_map(client, unique_owner_ids, chunk_size=80)

    df_ready["_owner_exists"] = df_ready["owner_id"].apply(lambda x: bool(exist_map.get(x, False)) if x else False)
    df_ready.loc[mask_has_owner & (~df_ready["_owner_exists"]), "_skip_reason"] = "owner_not_found_in_shop"

    return df_ready




def get_variant_context_map(client: ShopifyClient, variant_ids: list[str], chunk_size: int = 80,
                            include_media: bool = True) -> dict[str, dict[str, str]]:
    """Core edits use a lightweight query; media edits retain media IDs."""
    out = {}
    ids = _dedupe_keep_order([x for x in variant_ids if isinstance(x, str) and x.strip()])
    # media(first: 50) expands query cost; keep full-media batches small.
    size = max(1, min(int(chunk_size), 10 if include_media else 80))
    query = Q_VARIANT_CONTEXT_MAP if include_media else Q_VARIANT_CONTEXT_CORE
    label = "variant-context-media" if include_media else "variant-context-core"
    started, batches = _batch_begin(label, ids, size)
    for number, (offset, part) in enumerate(_chunk_list(ids, size), 1):
        batch_started = time.perf_counter()
        print(f"[{label}] batch={number}/{batches} 查询中", flush=True)
        data = gql(client, query, {"ids": part})
        for node in data.get("nodes") or []:
            if not node:
                continue
            vid = _norm_str(node.get("id"))
            if vid:
                out[vid] = {
                    "product_id": _norm_str((node.get("product") or {}).get("id")),
                    "inventory_item_id": _norm_str((node.get("inventoryItem") or {}).get("id")),
                    "media_ids": [_norm_str(x.get("id")) for x in ((node.get("media") or {}).get("nodes") or []) if x and x.get("id")],
                }
        _batch_done(label, number, batches, offset + len(part), len(ids), started, batch_started)
    return out


def load_cfg_fields_map(ws_cfg_fields) -> dict[tuple[str, str], str]:
    rows = ws_cfg_fields.get_all_records()
    d = pd.DataFrame(rows)

    if d.empty:
        return {}

    for c in ["entity_type", "field_key", "data_type", "source_type"]:
        if c not in d.columns:
            d[c] = ""

    d["entity_type"] = d["entity_type"].astype(str).str.upper().str.strip()
    d["field_key"] = d["field_key"].astype(str).str.strip()
    d["data_type"] = d["data_type"].astype(str).str.strip().str.lower()
    d["source_type"] = d["source_type"].astype(str).str.strip().str.upper()

    d = d[
        (d["source_type"].eq("METAFIELD"))
        | (d["field_key"].str.startswith("mf."))
        | (d["field_key"].str.startswith("v_mf."))
    ].copy()

    mp = {}
    for r in d.to_dict("records"):
        et = _norm_str(r.get("entity_type"))
        fk = _norm_str(r.get("field_key"))
        dt_ = _lower_strip(r.get("data_type"))
        if et and fk and dt_:
            mp[(et, fk)] = dt_

    return mp


def build_cfg_keyonly_map(cfg_type_map: dict[tuple[str, str], str]) -> dict[str, str]:
    out = {}
    for (_, fk), dt_ in cfg_type_map.items():
        if fk and dt_ and fk not in out:
            out[fk] = dt_
    return out


def resolve_cfg_data_type(
    entity_type: str,
    field_key: str,
    cfg_type_map: dict[tuple[str, str], str],
    cfg_by_keyonly: dict[str, str],
) -> str:
    et = _upper_strip(entity_type)
    fk = _norm_str(field_key)

    v = cfg_type_map.get((et, fk))
    if v:
        return v

    if fk.startswith("v_mf."):
        v2 = cfg_type_map.get((et, "mf." + fk[len("v_mf."):]))
        if v2:
            return v2

    return cfg_by_keyonly.get(fk, "")


def _ref_scalar_default(reference_default_kind: str) -> str:
    k = _lower_strip(reference_default_kind) or "mixed"
    return "metaobject_reference" if k == "metaobject" else "mixed_reference"


def _ref_list_default(reference_default_kind: str) -> str:
    k = _lower_strip(reference_default_kind) or "mixed"
    return "list.metaobject_reference" if k == "metaobject" else "list.mixed_reference"


def map_cfg_dtype_to_shopify_type(cfg_dt: str, reference_default_kind: str) -> str:
    dt_ = _lower_strip(cfg_dt)

    explicit_scalars = {
        "boolean", "json",
        "multi_line_text_field", "number_decimal", "number_integer", "rich_text_field", "single_line_text_field",
        "product_reference", "variant_reference", "collection_reference", "metaobject_reference", "mixed_reference",
    }
    if dt_ in explicit_scalars:
        return dt_

    if dt_.startswith("list."):
        inner = dt_[5:].strip()
        explicit_list_inner = {
            "boolean", "json",
            "multi_line_text_field", "number_decimal", "number_integer", "rich_text_field", "single_line_text_field",
            "product_reference", "variant_reference", "collection_reference", "metaobject_reference", "mixed_reference",
        }
        if inner in explicit_list_inner:
            return "list." + inner
        if inner in ("reference", "ref"):
            return _ref_list_default(reference_default_kind)
        if inner == "string":
            return "list.single_line_text_field"
        if inner == "text":
            return "list.multi_line_text_field"
        if inner in ("int", "integer"):
            return "list.number_integer"
        if inner in ("float", "decimal"):
            return "list.number_decimal"
        return "list.single_line_text_field"

    if dt_ in ("reference", "ref"):
        return _ref_scalar_default(reference_default_kind)

    if dt_ == "text":
        return "multi_line_text_field"
    if dt_ in ("number", "int", "integer"):
        return "number_integer"
    if dt_ in ("decimal", "float"):
        return "number_decimal"

    return "single_line_text_field"


def mf_type_for_row(
    entity_type: str,
    field_key: str,
    cfg_type_map: dict[tuple[str, str], str],
    cfg_by_keyonly: dict[str, str],
    reference_default_kind: str,
    type_override_by_field_key: Optional[dict[str, str]] = None,
) -> str:
    fk = _norm_str(field_key)

    if isinstance(type_override_by_field_key, dict):
        ov = type_override_by_field_key.get(fk)
        if ov:
            return _norm_str(ov)

    cfg_dt = resolve_cfg_data_type(entity_type, fk, cfg_type_map, cfg_by_keyonly)
    if cfg_dt:
        return map_cfg_dtype_to_shopify_type(cfg_dt, reference_default_kind)

    return "single_line_text_field"


# =========================================================
# Metafield value normalization
# =========================================================

def to_product_gid(x: str) -> str:
    s = _norm_str(x)
    if s.startswith("gid://shopify/Product/"):
        return s
    if re.fullmatch(r"\d+", s):
        return f"gid://shopify/Product/{s}"
    raise ValueError(f"Invalid Product reference value: {s}")


def to_variant_gid(x: str) -> str:
    s = _norm_str(x)
    if s.startswith("gid://shopify/ProductVariant/"):
        return s
    if re.fullmatch(r"\d+", s):
        return f"gid://shopify/ProductVariant/{s}"
    raise ValueError(f"Invalid Variant reference value: {s}")


def to_collection_gid(x: str) -> str:
    s = _norm_str(x)
    if s.startswith("gid://shopify/Collection/"):
        return s
    if re.fullmatch(r"\d+", s):
        return f"gid://shopify/Collection/{s}"
    raise ValueError(f"Invalid Collection reference value: {s}")


def normalize_reference_items_by_type(mf_type: str, items: list[str]) -> list[str]:
    t = _lower_strip(mf_type)

    if t == "list.product_reference":
        return [to_product_gid(x) for x in items]
    if t == "product_reference":
        return [to_product_gid(items[0])] if items else []

    if t == "list.variant_reference":
        return [to_variant_gid(x) for x in items]
    if t == "variant_reference":
        return [to_variant_gid(items[0])] if items else []

    if t == "list.collection_reference":
        return [to_collection_gid(x) for x in items]
    if t == "collection_reference":
        return [to_collection_gid(items[0])] if items else []

    return items


def value_for_metafield(mf_type: str, desired: str, action: str) -> str:
    mf_type = _norm_str(mf_type)
    action = _upper_strip(action)
    desired = "" if desired is None else str(desired)

    if action == "CLEAR":
        return "[]" if mf_type.startswith("list.") else ""

    s = desired.strip()

    if mf_type.startswith("list."):
        if s == "":
            return "[]"

        if _is_json_array_string(s):
            arr = json.loads(s)
            arr = normalize_reference_items_by_type(mf_type, arr)
            return json.dumps(arr, ensure_ascii=False)

        items = _split_items(s)
        items = normalize_reference_items_by_type(mf_type, items)
        return json.dumps(items, ensure_ascii=False)

    if mf_type in {"product_reference", "variant_reference", "collection_reference"}:
        if s == "":
            return ""
        items = normalize_reference_items_by_type(mf_type, [s])
        return items[0]

    return desired


# =========================================================
# Core normalization
# =========================================================

def parse_decimal_str(value: str, field_key: str) -> str:
    """Normalize US money formatting only for monetary core fields.

    Do not strip arbitrary nonnumeric characters, convert currencies, or alter
    the sheet-wide text contract (IDs and reference lists must remain intact).
    """
    s = unicodedata.normalize("NFKC", _norm_str(value)).strip()
    if not s:
        raise ValueError(f"{field_key} requires a numeric value")
    money = field_key in {"core.cost", "core.price", "core.compare_at_price"}
    if money:
        # One currency marker, at either edge; no implicit FX conversion.
        marker = r"(?:US\$|USD|\$)"
        if re.match(r"^" + marker, s, flags=re.I):
            s = re.sub(r"^" + marker + r"\s*", "", s, count=1, flags=re.I).strip()
        elif re.search(marker + r"$", s, flags=re.I):
            s = re.sub(r"\s*" + marker + r"$", "", s, count=1, flags=re.I).strip()
    if "," in s:
        if not re.fullmatch(r"[+-]?\d{1,3}(?:,\d{3})+(?:\.\d+)?", s):
            raise ValueError(f"{field_key} has invalid thousands grouping or decimal format: {value}")
        s = s.replace(",", "")
    if not re.fullmatch(r"[+-]?(?:\d+(?:\.\d*)?|\.\d+)(?:[eE][+-]?\d+)?", s, flags=re.ASCII):
        raise ValueError(f"{field_key} must be numeric (US decimal format), got: {value}")
    try:
        n = Decimal(s)
    except InvalidOperation:
        raise ValueError(f"{field_key} must be numeric, got: {value}") from None
    if not n.is_finite() or n < 0:
        raise ValueError(f"{field_key} must be finite and >= 0, got: {value}")
    if abs(n.as_tuple().exponent) > 1000 or (n and abs(n.adjusted()) > 308):
        raise ValueError(f"{field_key} numeric magnitude is unsupported: {value}")
    result = format(n, "f")
    if "." in result:
        result = result.rstrip("0").rstrip(".")
    return "0" if n == 0 else result


def normalize_weight_unit(value: str) -> str:
    s = _upper_strip(value)
    allowed = {"GRAMS", "KILOGRAMS", "OUNCES", "POUNDS"}
    if s not in allowed:
        raise ValueError(f"core.weight_unit must be one of {sorted(allowed)}, got: {value}")
    return s


def plain_text_to_description_html(value: str) -> str:
    """
    Convert human-readable plain text into safe Shopify descriptionHtml.

    Rules:
    - Empty text -> ""
    - Single line -> escaped plain text in one <p>
    - Multiple paragraphs separated by blank lines -> multiple <p> blocks
    - Single line breaks inside a paragraph -> <br>
    """
    s = "" if value is None else str(value)
    s = s.replace("\r\n", "\n").replace("\r", "\n").strip()

    if not s:
        return ""

    paragraphs = re.split(r"\n\s*\n+", s)
    html_parts = []

    for p in paragraphs:
        p = p.strip()
        if not p:
            continue

        lines = [html.escape(line.strip()) for line in p.split("\n") if line.strip()]
        if not lines:
            continue

        html_parts.append("<p>" + "<br>".join(lines) + "</p>")

    return "\n".join(html_parts)


def normalize_tags_for_set_or_clear(action: str, desired_value: str) -> list[str]:
    act = _upper_strip(action)
    if act == "CLEAR":
        return []
    if act == "SET":
        if _is_json_array_string(desired_value):
            arr = json.loads(desired_value)
            return [_norm_str(x) for x in arr if _norm_str(x)]
        return [x for x in _split_items(desired_value) if x]
    raise ValueError(f"normalize_tags_for_set_or_clear unsupported action: {action}")


# =========================================================
# Planning
# =========================================================

def build_metafield_plan(
    df_ready: pd.DataFrame,
    cfg_type_map: dict[tuple[str, str], str],
    reference_default_kind: str,
    type_override_by_field_key: Optional[dict[str, str]],
) -> dict[str, Any]:
    df_meta = df_ready[(df_ready["_skip_reason"].eq("")) & (df_ready["row_type"] == "metafield")].copy()
    cfg_by_keyonly = build_cfg_keyonly_map(cfg_type_map)

    set_inputs = []
    meta_rows = []
    preview_rows = []
    invalid_rows = []
    missing_cfg_type = 0

    for r in df_meta.itertuples(index=False):
        et = getattr(r, "entity_type", "")
        fk = getattr(r, "field_key", "")
        action = getattr(r, "action", "")
        desired = getattr(r, "desired_value", "")

        cfg_dt = resolve_cfg_data_type(et, fk, cfg_type_map, cfg_by_keyonly)
        has_ov = isinstance(type_override_by_field_key, dict) and bool(type_override_by_field_key.get(_norm_str(fk)))
        if (not cfg_dt) and (not has_ov):
            missing_cfg_type += 1

        mf_type = mf_type_for_row(
            entity_type=et,
            field_key=fk,
            cfg_type_map=cfg_type_map,
            cfg_by_keyonly=cfg_by_keyonly,
            reference_default_kind=reference_default_kind,
            type_override_by_field_key=type_override_by_field_key,
        )

        try:
            value_to_write = value_for_metafield(mf_type, desired, action)
        except Exception as e:
            invalid_rows.append({
                "sheet_row": getattr(r, "sheet_row", None),
                "entity_type": et,
                "owner_id": getattr(r, "owner_id", ""),
                "field_key": fk,
                "error_reason": "invalid_value",
                "message": f"sheet_row={getattr(r, 'sheet_row', None)} | invalid_value={desired} | mf_type={mf_type} | {e}",
            })
            continue

        set_inputs.append({
            "ownerId": getattr(r, "owner_id"),
            "namespace": getattr(r, "namespace"),
            "key": getattr(r, "key"),
            "type": mf_type,
            "value": str(value_to_write),
        })

        meta_rows.append({
            "sheet_row": getattr(r, "sheet_row", None),
            "entity_type": et,
            "owner_id": getattr(r, "owner_id", ""),
            "field_key": fk,
        })

        preview_rows.append({
            "sheet_row": getattr(r, "sheet_row", None),
            "entity_type": et,
            "owner_id": getattr(r, "owner_id", ""),
            "field_key": fk,
            "action": action,
            "plan_type": "metafield",
            "write_type": mf_type,
            "value_preview": str(value_to_write)[:200],
        })

    return {
        "set_inputs": set_inputs,
        "meta_rows": meta_rows,
        "preview_rows": preview_rows,
        "invalid_rows": invalid_rows,
        "missing_cfg_type": missing_cfg_type,
    }



def build_core_plan(df_ready: pd.DataFrame, client: ShopifyClient) -> dict[str, Any]:
    df_core = df_ready[(df_ready["_skip_reason"].eq("")) & (df_ready["row_type"] == "core")].copy()

    product_updates = {}
    collection_updates = {}
    page_seo_inputs = []
    page_seo_meta_rows = []
    variant_updates = {}
    preview_rows = []
    invalid_rows = []
    money_normalized = 0
    money_examples = []

    def get_product_bucket(owner_id: str):
        if owner_id not in product_updates:
            product_updates[owner_id] = {
                "id": owner_id,
                "title": None,
                "productType": None,
                "status_present": False,
                "status": None,
                "vendor": None,
                "descriptionHtml": None,
                "seo_title_present": False,
                "seo_title": None,
                "seo_description_present": False,
                "seo_description": None,
                "tags_mode": None,
                "tags_value": None,
                "source_rows": [],
                "field_keys": [],
            }
        return product_updates[owner_id]

    def get_collection_bucket(owner_id: str):
        if owner_id not in collection_updates:
            collection_updates[owner_id] = {
                "id": owner_id,
                "title": None,
                "descriptionHtml": None,
                "seo_title_present": False,
                "seo_title": None,
                "seo_description_present": False,
                "seo_description": None,
                "source_rows": [],
                "field_keys": [],
            }
        return collection_updates[owner_id]

    def get_variant_bucket(owner_id: str):
        if owner_id not in variant_updates:
            variant_updates[owner_id] = {
                "id": owner_id,
                "sku_present": False,
                "sku": None,
                "cost_present": False,
                "cost": None,
                "inventory_item_source_rows": [],
                "inventory_item_field_keys": [],
                "price": None,
                "compareAtPrice_present": False,
                "compareAtPrice": None,
                "weight_value_present": False,
                "weight_value": None,
                "weight_unit_present": False,
                "weight_unit": None,
                "source_rows": [],
                "field_keys": [],
            }
        return variant_updates[owner_id]

    for r in df_core.itertuples(index=False):
        fk = getattr(r, "field_key", "")
        action = _upper_strip(getattr(r, "action", ""))
        desired = _norm_str(getattr(r, "desired_value", ""))
        owner_id = getattr(r, "owner_id", "")
        entity_type = getattr(r, "entity_type", "")
        sheet_row = getattr(r, "sheet_row", None)
        update_map = {"PRODUCT": product_updates, "COLLECTION": collection_updates,
                      "VARIANT": variant_updates}.get(entity_type)
        prior_present = update_map is not None and owner_id in update_map
        prior_bucket = copy.deepcopy(update_map[owner_id]) if prior_present else None

        try:
            if fk == "core.title":
                bucket = (
                    get_collection_bucket(owner_id)
                    if entity_type == "COLLECTION"
                    else get_product_bucket(owner_id)
                )
                bucket["title"] = "" if action == "CLEAR" else desired
                bucket["source_rows"].append(sheet_row)
                bucket["field_keys"].append(fk)
                preview_rows.append({
                    "sheet_row": sheet_row,
                    "entity_type": entity_type,
                    "owner_id": owner_id,
                    "field_key": fk,
                    "action": action,
                    "plan_type": "collection_core" if entity_type == "COLLECTION" else "product_core",
                    "value_preview": bucket["title"],
                })

            elif fk == "core.product_type":
                bucket = get_product_bucket(owner_id)
                bucket["productType"] = "" if action == "CLEAR" else desired
                bucket["source_rows"].append(sheet_row)
                bucket["field_keys"].append(fk)
                preview_rows.append({
                    "sheet_row": sheet_row,
                    "entity_type": entity_type,
                    "owner_id": owner_id,
                    "field_key": fk,
                    "action": action,
                    "plan_type": "product_core",
                    "value_preview": bucket["productType"],
                })

            elif fk == "core.status":
                status = _upper_strip(desired)
                if status not in SUPPORTED_PRODUCT_STATUS_VALUES:
                    allowed = ", ".join(sorted(SUPPORTED_PRODUCT_STATUS_VALUES))
                    raise ValueError(f"core.status must be one of: {allowed}")

                bucket = get_product_bucket(owner_id)
                bucket["status_present"] = True
                bucket["status"] = status
                bucket["source_rows"].append(sheet_row)
                bucket["field_keys"].append(fk)
                preview_rows.append({
                    "sheet_row": sheet_row,
                    "entity_type": entity_type,
                    "owner_id": owner_id,
                    "field_key": fk,
                    "action": action,
                    "plan_type": "product_core",
                    "value_preview": status,
                })

            elif fk == "core.vendor":
                bucket = get_product_bucket(owner_id)
                bucket["vendor"] = "" if action == "CLEAR" else desired
                bucket["source_rows"].append(sheet_row)
                bucket["field_keys"].append(fk)
                preview_rows.append({
                    "sheet_row": sheet_row,
                    "entity_type": entity_type,
                    "owner_id": owner_id,
                    "field_key": fk,
                    "action": action,
                    "plan_type": "product_core",
                    "value_preview": bucket["vendor"],
                })

            elif fk == "core.description_html":
                bucket = get_product_bucket(owner_id)
                bucket["descriptionHtml"] = "" if action == "CLEAR" else desired
                bucket["source_rows"].append(sheet_row)
                bucket["field_keys"].append(fk)
                preview_rows.append({
                    "sheet_row": sheet_row,
                    "entity_type": entity_type,
                    "owner_id": owner_id,
                    "field_key": fk,
                    "action": action,
                    "plan_type": "product_core",
                    "value_preview": bucket["descriptionHtml"][:200],
                })

            elif fk == "core.description":
                bucket = (
                    get_collection_bucket(owner_id)
                    if entity_type == "COLLECTION"
                    else get_product_bucket(owner_id)
                )
                bucket["descriptionHtml"] = "" if action == "CLEAR" else plain_text_to_description_html(desired)
                bucket["source_rows"].append(sheet_row)
                bucket["field_keys"].append(fk)
                preview_rows.append({
                    "sheet_row": sheet_row,
                    "entity_type": entity_type,
                    "owner_id": owner_id,
                    "field_key": fk,
                    "action": action,
                    "plan_type": "collection_core" if entity_type == "COLLECTION" else "product_core",
                    "value_preview": bucket["descriptionHtml"][:200],
                })

            elif fk == "core.seo_title":
                if entity_type == "PAGE":
                    # PageUpdateInput does not expose an SEO input. Shopify stores
                    # Page search-listing SEO in global.title_tag / description_tag.
                    page_seo_inputs.append({
                        "ownerId": owner_id,
                        "namespace": "global",
                        "key": PAGE_SEO_METAFIELD_MAP[fk],
                        "type": "single_line_text_field",
                        "value": desired,
                    })
                    page_seo_meta_rows.append({
                        "sheet_row": sheet_row,
                        "entity_type": "PAGE",
                        "owner_id": owner_id,
                        "field_key": fk,
                    })
                    preview_rows.append({
                        "sheet_row": sheet_row,
                        "entity_type": "PAGE",
                        "owner_id": owner_id,
                        "field_key": fk,
                        "action": action,
                        "plan_type": "page_seo_metafield",
                        "write_type": "single_line_text_field",
                        "backing_metafield": "global.title_tag",
                        "value_preview": desired,
                    })
                else:
                    bucket = (
                        get_collection_bucket(owner_id)
                        if entity_type == "COLLECTION"
                        else get_product_bucket(owner_id)
                    )
                    bucket["seo_title_present"] = True
                    bucket["seo_title"] = "" if action == "CLEAR" else desired
                    bucket["source_rows"].append(sheet_row)
                    bucket["field_keys"].append(fk)
                    preview_rows.append({
                        "sheet_row": sheet_row,
                        "entity_type": entity_type,
                        "owner_id": owner_id,
                        "field_key": fk,
                        "action": action,
                        "plan_type": "collection_core" if entity_type == "COLLECTION" else "product_core",
                        "value_preview": bucket["seo_title"],
                    })

            elif fk == "core.seo_description":
                if entity_type == "PAGE":
                    page_seo_inputs.append({
                        "ownerId": owner_id,
                        "namespace": "global",
                        "key": PAGE_SEO_METAFIELD_MAP[fk],
                        "type": "single_line_text_field",
                        "value": desired,
                    })
                    page_seo_meta_rows.append({
                        "sheet_row": sheet_row,
                        "entity_type": "PAGE",
                        "owner_id": owner_id,
                        "field_key": fk,
                    })
                    preview_rows.append({
                        "sheet_row": sheet_row,
                        "entity_type": "PAGE",
                        "owner_id": owner_id,
                        "field_key": fk,
                        "action": action,
                        "plan_type": "page_seo_metafield",
                        "write_type": "single_line_text_field",
                        "backing_metafield": "global.description_tag",
                        "value_preview": desired,
                    })
                else:
                    bucket = (
                        get_collection_bucket(owner_id)
                        if entity_type == "COLLECTION"
                        else get_product_bucket(owner_id)
                    )
                    bucket["seo_description_present"] = True
                    bucket["seo_description"] = "" if action == "CLEAR" else desired
                    bucket["source_rows"].append(sheet_row)
                    bucket["field_keys"].append(fk)
                    preview_rows.append({
                        "sheet_row": sheet_row,
                        "entity_type": entity_type,
                        "owner_id": owner_id,
                        "field_key": fk,
                        "action": action,
                        "plan_type": "collection_core" if entity_type == "COLLECTION" else "product_core",
                        "value_preview": bucket["seo_description"],
                    })

            elif fk == "core.tags":
                bucket = get_product_bucket(owner_id)
                if action in {"SET", "CLEAR"}:
                    bucket["tags_mode"] = action
                    bucket["tags_value"] = normalize_tags_for_set_or_clear(action, desired)
                else:
                    items = [x for x in _split_items(desired) if x]
                    if bucket["tags_mode"] not in {"ADD", "REMOVE"}:
                        bucket["tags_mode"] = action
                        bucket["tags_value"] = []
                    if bucket["tags_mode"] != action:
                        raise ValueError("Cannot mix core.tags ADD/REMOVE/SET/CLEAR for the same owner in one run")
                    bucket["tags_value"].extend(items)

                bucket["source_rows"].append(sheet_row)
                bucket["field_keys"].append(fk)
                preview_rows.append({
                    "sheet_row": sheet_row,
                    "entity_type": entity_type,
                    "owner_id": owner_id,
                    "field_key": fk,
                    "action": action,
                    "plan_type": "product_core",
                    "value_preview": json.dumps(bucket["tags_value"], ensure_ascii=False)[:200],
                })

            elif fk == "core.sku":
                if desired == "":
                    raise ValueError("core.sku cannot be empty")
                bucket = get_variant_bucket(owner_id)
                bucket["sku_present"] = True
                bucket["sku"] = desired
                bucket["source_rows"].append(sheet_row)
                bucket["field_keys"].append(fk)
                bucket["inventory_item_source_rows"].append(sheet_row)
                bucket["inventory_item_field_keys"].append(fk)
                preview_rows.append({
                    "sheet_row": sheet_row,
                    "entity_type": entity_type,
                    "owner_id": owner_id,
                    "field_key": fk,
                    "action": action,
                    "plan_type": "inventory_item",
                    "value_preview": bucket["sku"],
                })

            elif fk == "core.cost":
                bucket = get_variant_bucket(owner_id)
                bucket["cost_present"] = True
                # SET accepts 0 and other non-negative decimals.
                # CLEAR sends GraphQL null to remove the stored cost.
                bucket["cost"] = None if action == "CLEAR" else parse_decimal_str(desired, fk)
                bucket["source_rows"].append(sheet_row)
                bucket["field_keys"].append(fk)
                bucket["inventory_item_source_rows"].append(sheet_row)
                bucket["inventory_item_field_keys"].append(fk)
                preview_rows.append({
                    "sheet_row": sheet_row,
                    "entity_type": entity_type,
                    "owner_id": owner_id,
                    "field_key": fk,
                    "action": action,
                    "plan_type": "inventory_item",
                    "currency_mode": "shop_default",
                    "value_preview": "" if bucket["cost"] is None else bucket["cost"],
                })

            elif fk == "core.price":
                bucket = get_variant_bucket(owner_id)
                bucket["price"] = parse_decimal_str(desired, fk)
                bucket["source_rows"].append(sheet_row)
                bucket["field_keys"].append(fk)
                preview_rows.append({
                    "sheet_row": sheet_row,
                    "entity_type": entity_type,
                    "owner_id": owner_id,
                    "field_key": fk,
                    "action": action,
                    "plan_type": "variant_core",
                    "value_preview": bucket["price"],
                })

            elif fk == "core.compare_at_price":
                bucket = get_variant_bucket(owner_id)
                bucket["compareAtPrice_present"] = True
                bucket["compareAtPrice"] = None if action == "CLEAR" else parse_decimal_str(desired, fk)
                bucket["source_rows"].append(sheet_row)
                bucket["field_keys"].append(fk)
                preview_rows.append({
                    "sheet_row": sheet_row,
                    "entity_type": entity_type,
                    "owner_id": owner_id,
                    "field_key": fk,
                    "action": action,
                    "plan_type": "variant_core",
                    "value_preview": "" if bucket["compareAtPrice"] is None else bucket["compareAtPrice"],
                })

            elif fk == "core.weight":
                bucket = get_variant_bucket(owner_id)
                bucket["weight_value_present"] = True
                bucket["weight_value"] = None if action == "CLEAR" else parse_decimal_str(desired, fk)
                bucket["source_rows"].append(sheet_row)
                bucket["field_keys"].append(fk)
                preview_rows.append({
                    "sheet_row": sheet_row,
                    "entity_type": entity_type,
                    "owner_id": owner_id,
                    "field_key": fk,
                    "action": action,
                    "plan_type": "variant_core",
                    "value_preview": "" if bucket["weight_value"] is None else bucket["weight_value"],
                })

            elif fk == "core.weight_unit":
                bucket = get_variant_bucket(owner_id)
                bucket["weight_unit_present"] = True
                bucket["weight_unit"] = None if action == "CLEAR" else normalize_weight_unit(desired)
                bucket["source_rows"].append(sheet_row)
                bucket["field_keys"].append(fk)
                preview_rows.append({
                    "sheet_row": sheet_row,
                    "entity_type": entity_type,
                    "owner_id": owner_id,
                    "field_key": fk,
                    "action": action,
                    "plan_type": "variant_core",
                    "value_preview": "" if bucket["weight_unit"] is None else bucket["weight_unit"],
                })

            if fk in {"core.cost", "core.price", "core.compare_at_price"} and action == "SET":
                # Count formatting cleanup separately from ordinary decimal trimming.
                if re.search(r"[$,]|USD", unicodedata.normalize("NFKC", desired), re.I):
                    money_normalized += 1
                    if len(money_examples) < 5:
                        money_examples.append((sheet_row, fk, desired, parse_decimal_str(desired, fk)))

        except Exception as e:
            if update_map is not None:
                if prior_present:
                    update_map[owner_id] = prior_bucket
                else:
                    update_map.pop(owner_id, None)
            invalid_rows.append({
                "sheet_row": sheet_row,
                "entity_type": entity_type,
                "owner_id": owner_id,
                "field_key": fk,
                "error_reason": "invalid_core_value",
                "message": f"sheet_row={sheet_row} | {fk} | {e}",
            })

    product_inputs = []
    product_meta_rows = []

    for owner_id, bucket in product_updates.items():
        input_obj = {"id": owner_id}

        if bucket["title"] is not None:
            input_obj["title"] = bucket["title"]

        if bucket["productType"] is not None:
            input_obj["productType"] = bucket["productType"]

        if bucket["status_present"]:
            input_obj["status"] = bucket["status"]

        if bucket["vendor"] is not None:
            input_obj["vendor"] = bucket["vendor"]

        if bucket["descriptionHtml"] is not None:
            input_obj["descriptionHtml"] = bucket["descriptionHtml"]

        seo_obj = {}
        if bucket["seo_title_present"]:
            seo_obj["title"] = bucket["seo_title"]
        if bucket["seo_description_present"]:
            seo_obj["description"] = bucket["seo_description"]
        if seo_obj:
            input_obj["seo"] = seo_obj

        if bucket["tags_mode"] in {"SET", "CLEAR"}:
            input_obj["tags"] = bucket["tags_value"]

        if len(input_obj) == 1:
            continue

        product_inputs.append(input_obj)
        product_meta_rows.append({
            "entity_type": "PRODUCT",
            "owner_id": owner_id,
            "field_key": ",".join(sorted(set(bucket["field_keys"]))) if bucket["field_keys"] else "core.product",
            "sheet_rows": bucket["source_rows"],
            "tags_mode": bucket["tags_mode"],
            "tags_value": bucket["tags_value"],
        })

    collection_inputs = []
    collection_meta_rows = []

    for owner_id, bucket in collection_updates.items():
        input_obj = {"id": owner_id}

        if bucket["title"] is not None:
            input_obj["title"] = bucket["title"]

        if bucket["descriptionHtml"] is not None:
            input_obj["descriptionHtml"] = bucket["descriptionHtml"]

        seo_obj = {}
        if bucket["seo_title_present"]:
            seo_obj["title"] = bucket["seo_title"]
        if bucket["seo_description_present"]:
            seo_obj["description"] = bucket["seo_description"]
        if seo_obj:
            input_obj["seo"] = seo_obj

        collection_inputs.append(input_obj)
        collection_meta_rows.append({
            "entity_type": "COLLECTION",
            "owner_id": owner_id,
            "field_key": ",".join(sorted(set(bucket["field_keys"]))) if bucket["field_keys"] else "core.collection",
            "sheet_rows": bucket["source_rows"],
        })

    variant_inputs = []
    variant_meta_rows = []
    inventory_item_inputs = []
    inventory_item_meta_rows = []

    variant_owner_ids = list(variant_updates.keys())
    print(f"[plan core values] checked_rows={len(df_core)} | money_format_cleaned={money_normalized} | "
          f"invalid_rows={len(invalid_rows)} | valid_variant_owners={len(variant_owner_ids)}", flush=True)
    for sheet_row, field, raw, cleaned in money_examples:
        print(f"[money normalized] row={sheet_row} | field={field} | {raw!r} -> {cleaned}", flush=True)
    for record in invalid_rows[:5]:
        print(f"[invalid core row] row={record['sheet_row']} | field={record['field_key']} | "
              f"已排除此行，不生成写入 | {record['message'][:350]}", flush=True)
    variant_context_map = get_variant_context_map(client, variant_owner_ids, chunk_size=80, include_media=False)

    for owner_id, bucket in variant_updates.items():
        context = variant_context_map.get(owner_id) or {}
        product_id = _norm_str(context.get("product_id"))
        inventory_item_id = _norm_str(context.get("inventory_item_id"))

        has_inventory_item_fields = bucket["sku_present"] or bucket["cost_present"]
        if has_inventory_item_fields:
            inventory_field_keys = sorted(set(bucket["inventory_item_field_keys"]))
            inventory_sheet_rows = list(bucket["inventory_item_source_rows"])

            if not inventory_item_id:
                invalid_rows.append({
                    "sheet_row": inventory_sheet_rows[0] if inventory_sheet_rows else None,
                    "entity_type": "VARIANT",
                    "owner_id": owner_id,
                    "field_key": ",".join(inventory_field_keys) or "core.inventory_item",
                    "error_reason": "cannot_resolve_inventory_item_id",
                    "message": (
                        f"variant_id={owner_id} | cannot resolve inventory item id for "
                        f"fields={inventory_field_keys}"
                    ),
                })
            else:
                inventory_input = {}
                if bucket["sku_present"]:
                    inventory_input["sku"] = bucket["sku"]
                if bucket["cost_present"]:
                    # Keep the key even when the value is None: None becomes
                    # GraphQL null, which clears the InventoryItem cost.
                    inventory_input["cost"] = bucket["cost"]

                inventory_item_inputs.append({
                    "inventory_item_id": inventory_item_id,
                    "input": inventory_input,
                })
                inventory_item_meta_rows.append({
                    "entity_type": "VARIANT",
                    "owner_id": owner_id,
                    "inventory_item_id": inventory_item_id,
                    "field_key": ",".join(inventory_field_keys) or "core.inventory_item",
                    "sheet_rows": inventory_sheet_rows,
                })

        has_variant_bulk_fields = (
            bucket["price"] is not None
            or bucket["compareAtPrice_present"]
            or bucket["weight_value_present"]
            or bucket["weight_unit_present"]
        )
        if not has_variant_bulk_fields:
            continue

        if not product_id:
            invalid_rows.append({
                "sheet_row": bucket["source_rows"][0] if bucket["source_rows"] else None,
                "entity_type": "VARIANT",
                "owner_id": owner_id,
                "field_key": ",".join(
                    sorted(k for k in set(bucket["field_keys"]) if k != "core.sku")
                ) or "core.variant",
                "error_reason": "cannot_resolve_variant_product_id",
                "message": f"variant_id={owner_id} | cannot resolve parent product id",
            })
            continue

        input_obj = {"id": owner_id}

        if bucket["price"] is not None:
            input_obj["price"] = bucket["price"]

        if bucket["compareAtPrice_present"]:
            input_obj["compareAtPrice"] = bucket["compareAtPrice"]

        has_any_weight = bucket["weight_value_present"] or bucket["weight_unit_present"]
        if has_any_weight:
            weight_part = {}
            if bucket["weight_value_present"] and bucket["weight_value"] is not None:
                weight_part["value"] = float(bucket["weight_value"])
            if bucket["weight_unit_present"] and bucket["weight_unit"] is not None:
                weight_part["unit"] = bucket["weight_unit"]
            if weight_part:
                input_obj["inventoryItem"] = {"measurement": {"weight": weight_part}}

        variant_field_keys = sorted(k for k in set(bucket["field_keys"]) if k not in {"core.sku", "core.cost"})
        variant_inputs.append({
            "product_id": product_id,
            "variant_input": input_obj,
        })
        variant_meta_rows.append({
            "entity_type": "VARIANT",
            "owner_id": owner_id,
            "product_id": product_id,
            "field_key": ",".join(variant_field_keys) if variant_field_keys else "core.variant",
            "sheet_rows": bucket["source_rows"],
        })

    tag_delta_rows = []
    for owner_id, bucket in product_updates.items():
        if bucket["tags_mode"] in {"ADD", "REMOVE"}:
            tag_delta_rows.append({
                "owner_id": owner_id,
                "mode": bucket["tags_mode"],
                "tags": bucket["tags_value"] or [],
                "sheet_rows": bucket["source_rows"],
            })

    return {
        "product_inputs": product_inputs,
        "product_meta_rows": product_meta_rows,
        "collection_inputs": collection_inputs,
        "collection_meta_rows": collection_meta_rows,
        "page_seo_inputs": page_seo_inputs,
        "page_seo_meta_rows": page_seo_meta_rows,
        "variant_inputs": variant_inputs,
        "variant_meta_rows": variant_meta_rows,
        "inventory_item_inputs": inventory_item_inputs,
        "inventory_item_meta_rows": inventory_item_meta_rows,
        "tag_delta_rows": tag_delta_rows,
        "preview_rows": preview_rows,
        "invalid_rows": invalid_rows,
    }



# =========================================================
# Media planning
# =========================================================

def build_media_plan(df_ready: pd.DataFrame, client: ShopifyClient) -> dict[str, Any]:
    df_media = df_ready[
        (df_ready["_skip_reason"].eq(""))
        & (df_ready["row_type"] == "media")
    ].copy()

    product_rows = []
    variant_rows = []
    preview_rows = []
    invalid_rows = []

    if df_media.empty:
        return {
            "product_rows": product_rows,
            "variant_rows": variant_rows,
            "preview_rows": preview_rows,
            "invalid_rows": invalid_rows,
        }

    # One media instruction per owner + field in one run. Duplicate rows are
    # ambiguous and could create accidental ordering conflicts.
    dup_counts = (
        df_media.groupby(["entity_type", "owner_id", "field_key"], dropna=False)
        .size()
        .to_dict()
    )
    duplicate_keys = {k for k, n in dup_counts.items() if n > 1}

    variant_ids = (
        df_media.loc[df_media["field_key"].eq(VARIANT_IMAGE_FIELD_KEY), "owner_id"]
        .astype(str)
        .drop_duplicates()
        .tolist()
    )
    variant_context = get_variant_context_map(client, variant_ids, chunk_size=80)

    for r in df_media.itertuples(index=False):
        entity_type = _norm_str(getattr(r, "entity_type", "")).upper()
        owner_id = _norm_str(getattr(r, "owner_id", ""))
        field_key = _norm_str(getattr(r, "field_key", ""))
        action = _upper_strip(getattr(r, "action", ""))
        desired = _norm_str(getattr(r, "desired_value", ""))
        sheet_row = getattr(r, "sheet_row", None)

        if (entity_type, owner_id, field_key) in duplicate_keys:
            invalid_rows.append({
                "sheet_row": sheet_row,
                "entity_type": entity_type,
                "owner_id": owner_id,
                "field_key": field_key,
                "error_reason": "duplicate_media_instruction",
                "message": (
                    f"sheet_row={sheet_row} | duplicate owner + field_key in one run; "
                    "keep exactly one row"
                ),
            })
            continue

        if field_key == PRODUCT_IMAGES_FIELD_KEY:
            try:
                urls = _json_array_of_urls(desired)
                if not urls:
                    raise ValueError("SET requires at least one Product image URL")
            except Exception as e:
                invalid_rows.append({
                    "sheet_row": sheet_row,
                    "entity_type": entity_type,
                    "owner_id": owner_id,
                    "field_key": field_key,
                    "error_reason": "invalid_product_images_json",
                    "message": f"sheet_row={sheet_row} | {e}",
                })
                continue

            product_rows.append({
                "sheet_row": sheet_row,
                "entity_type": "PRODUCT",
                "owner_id": owner_id,
                "field_key": field_key,
                "action": action,
                "urls": urls,
            })
            preview_rows.append({
                "sheet_row": sheet_row,
                "entity_type": "PRODUCT",
                "owner_id": owner_id,
                "field_key": field_key,
                "action": action,
                "plan_type": "product_media_add_and_reorder",
                "image_count": len(urls),
                "value_preview": json.dumps(urls, ensure_ascii=False)[:500],
            })
            continue

        if field_key == VARIANT_IMAGE_FIELD_KEY:
            context = variant_context.get(owner_id) or {}
            product_id = _norm_str(context.get("product_id"))
            current_media_ids = list(context.get("media_ids") or [])

            if not product_id:
                invalid_rows.append({
                    "sheet_row": sheet_row,
                    "entity_type": entity_type,
                    "owner_id": owner_id,
                    "field_key": field_key,
                    "error_reason": "cannot_resolve_variant_product_id",
                    "message": f"sheet_row={sheet_row} | variant_id={owner_id}",
                })
                continue

            if action == "SET":
                if not _is_http_url(desired):
                    invalid_rows.append({
                        "sheet_row": sheet_row,
                        "entity_type": entity_type,
                        "owner_id": owner_id,
                        "field_key": field_key,
                        "error_reason": "invalid_variant_image_url",
                        "message": f"sheet_row={sheet_row} | invalid URL={desired}",
                    })
                    continue
                target_url = desired
            else:
                target_url = ""

            variant_rows.append({
                "sheet_row": sheet_row,
                "entity_type": "VARIANT",
                "owner_id": owner_id,
                "product_id": product_id,
                "field_key": field_key,
                "action": action,
                "url": target_url,
                "current_media_ids": current_media_ids,
            })
            preview_rows.append({
                "sheet_row": sheet_row,
                "entity_type": "VARIANT",
                "owner_id": owner_id,
                "field_key": field_key,
                "action": action,
                "plan_type": "variant_media_assign" if action == "SET" else "variant_media_clear",
                "parent_product_id": product_id,
                "value_preview": target_url,
            })

    return {
        "product_rows": product_rows,
        "variant_rows": variant_rows,
        "preview_rows": preview_rows,
        "invalid_rows": invalid_rows,
    }


# =========================================================
# Media read / match / apply helpers
# =========================================================

def _parse_product_media_connection(conn: dict[str, Any]) -> list[dict[str, Any]]:
    out = []

    for node in (conn or {}).get("nodes") or []:
        if not node:
            continue

        preview = node.get("preview") or {}
        image_obj = node.get("image") or {}
        preview_image = preview.get("image") or {}

        urls = _dedupe_keep_order([
            _norm_str(image_obj.get("url")),
            _norm_str(preview_image.get("url")),
        ])

        out.append({
            "id": _norm_str(node.get("id")),
            "alt": _norm_str(node.get("alt")),
            "media_content_type": _norm_str(node.get("mediaContentType")),
            "status": _upper_strip(preview.get("status")),
            "urls": urls,
        })

    return out


def fetch_product_media(
    client: ShopifyClient,
    product_id: str,
    page_size: int = 100,
) -> list[dict[str, Any]]:
    out = []
    after = None

    while True:
        data = gql(
            client,
            Q_PRODUCT_MEDIA_PAGE,
            {"id": product_id, "first": page_size, "after": after},
        )
        product = data.get("product")
        if not product:
            raise RuntimeError(
                f"Product not found while reading media: {product_id}"
            )

        conn = product.get("media") or {}
        out.extend(_parse_product_media_connection(conn))

        page_info = conn.get("pageInfo") or {}
        if not page_info.get("hasNextPage"):
            break

        after = page_info.get("endCursor")
        if not after:
            break

    return out


def match_requested_urls_to_media(
    requested_urls: list[str],
    media_nodes: list[dict[str, Any]],
) -> tuple[dict[str, str], list[str]]:
    """Match existing Product media by normalized URL or unique basename."""
    exact_map = defaultdict(list)
    basename_map = defaultdict(list)

    for node in media_nodes:
        media_id = _norm_str(node.get("id"))
        if not media_id:
            continue

        for url in node.get("urls") or []:
            exact_key = _normalize_media_url(url)
            base_key = _media_basename_key(url)

            if exact_key:
                exact_map[exact_key].append(media_id)
            if base_key:
                basename_map[base_key].append(media_id)

    resolved = {}
    unresolved = []
    used_ids = set()

    for url in requested_urls:
        exact_key = _normalize_media_url(url)
        candidates = [
            media_id
            for media_id in exact_map.get(exact_key, [])
            if media_id not in used_ids
        ]

        if not candidates:
            base_key = _media_basename_key(url)
            base_candidates = list(dict.fromkeys(
                media_id
                for media_id in basename_map.get(base_key, [])
                if media_id not in used_ids
            ))
            candidates = (
                base_candidates
                if len(base_candidates) == 1
                else []
            )

        if candidates:
            media_id = candidates[0]
            resolved[url] = media_id
            used_ids.add(media_id)
        else:
            unresolved.append(url)

    return resolved, unresolved


def _new_usable_image_nodes(
    media_nodes: list[dict[str, Any]],
    before_ids: set[str],
) -> list[dict[str, Any]]:
    """Return newly-created image nodes, including UPLOADED/PROCESSING media.

    A generated image URL can remain empty while Shopify processes the media.
    The MediaImage ID is the reliable identifier needed for Variant assignment.
    """
    candidates = []

    for node in media_nodes:
        media_id = _norm_str(node.get("id"))
        media_type = _upper_strip(node.get("media_content_type"))
        status = _upper_strip(node.get("status"))

        if not media_id or media_id in before_ids:
            continue
        if media_type and media_type != "IMAGE":
            continue
        if status == "FAILED":
            continue

        candidates.append(node)

    return candidates


def add_product_media_urls_resolve_ids(
    *,
    client: ShopifyClient,
    product_id: str,
    urls: list[str],
    current_nodes: list[dict[str, Any]],
    create_batch_size: int,
    poll_attempts: int,
    poll_interval: float,
) -> tuple[dict[str, str], list[dict[str, Any]], str]:
    """Attach missing URLs and resolve their new MediaImage IDs.

    Shopify product media is processed asynchronously. During that period,
    MediaImage.image.url and preview.image.url can be blank or can later differ
    from the original source URL. Therefore this function does not wait for URL
    equality. It compares Product media IDs before and after productUpdate and
    maps the newly appended MediaImage IDs to the submitted URL order.
    """
    requested = _dedupe_keep_order(urls)
    if not requested:
        return {}, list(current_nodes), ""

    working_nodes = list(current_nodes)
    resolved_new: dict[str, str] = {}

    for _, batch in _chunk_list(
        requested,
        max(1, int(create_batch_size or 1)),
    ):
        before_ids = {
            _norm_str(node.get("id"))
            for node in working_nodes
            if _norm_str(node.get("id"))
        }

        media_inputs = [
            {
                "originalSource": url,
                "mediaContentType": "IMAGE",
            }
            for url in batch
        ]

        data = gql(
            client,
            M_PRODUCT_ADD_MEDIA,
            {
                "product": {"id": product_id},
                "media": media_inputs,
            },
        )
        resp = data.get("productUpdate") or {}
        errs = resp.get("userErrors") or []

        if errs:
            return (
                resolved_new,
                working_nodes,
                json.dumps(errs, ensure_ascii=False)[:1000],
            )

        returned_product = resp.get("product") or {}
        latest_nodes = _parse_product_media_connection(
            returned_product.get("media") or {}
        )

        new_nodes = _new_usable_image_nodes(
            latest_nodes,
            before_ids,
        )

        # If the mutation response was truncated or the media connection has
        # not refreshed yet, poll only until the new IDs appear. We do not wait
        # for image URLs to become available.
        attempts = max(1, int(poll_attempts or 1))
        for attempt in range(attempts):
            if len(new_nodes) >= len(batch):
                break

            latest_nodes = fetch_product_media(
                client,
                product_id,
            )
            new_nodes = _new_usable_image_nodes(
                latest_nodes,
                before_ids,
            )

            if len(new_nodes) >= len(batch):
                break

            if attempt < attempts - 1:
                time.sleep(
                    max(0.0, float(poll_interval or 0))
                )

        if len(new_nodes) < len(batch):
            observed = [
                {
                    "id": node.get("id"),
                    "status": node.get("status"),
                    "urls": node.get("urls"),
                }
                for node in new_nodes
            ]
            return (
                resolved_new,
                latest_nodes or working_nodes,
                (
                    f"productUpdate accepted media, but only "
                    f"{len(new_nodes)}/{len(batch)} new MediaImage IDs appeared; "
                    f"observed={json.dumps(observed, ensure_ascii=False)[:800]}"
                ),
            )

        # Added product media is appended in CreateMediaInput order.
        # If an unrelated concurrent addition exists, use the last N newly
        # appended image nodes from the current Product media ordering.
        selected_nodes = new_nodes[-len(batch):]

        for source_url, node in zip(batch, selected_nodes):
            media_id = _norm_str(node.get("id"))
            if not media_id:
                return (
                    resolved_new,
                    latest_nodes or working_nodes,
                    f"New Product media has no ID for URL: {source_url}",
                )
            resolved_new[source_url] = media_id

        working_nodes = latest_nodes or working_nodes

    return resolved_new, working_nodes, ""


def wait_for_product_media_urls(
    client: ShopifyClient,
    product_id: str,
    urls: list[str],
    poll_attempts: int,
    poll_interval: float,
) -> tuple[dict[str, str], list[str], list[dict[str, Any]]]:
    """Backward-compatible helper for existing callers.

    New media creation no longer depends on this URL polling path.
    """
    last_nodes = []
    resolved = {}
    unresolved = list(urls)

    for attempt in range(max(1, int(poll_attempts or 1))):
        last_nodes = fetch_product_media(client, product_id)
        resolved, unresolved = match_requested_urls_to_media(
            urls,
            last_nodes,
        )
        if not unresolved:
            return resolved, [], last_nodes
        if attempt < max(1, int(poll_attempts or 1)) - 1:
            time.sleep(max(0.0, float(poll_interval or 0)))

    return resolved, unresolved, last_nodes


def wait_for_job(
    client: ShopifyClient,
    job_id: str,
    poll_attempts: int,
    poll_interval: float,
) -> tuple[bool, str]:
    if not job_id:
        return True, ""

    for attempt in range(max(1, int(poll_attempts or 1))):
        data = gql(client, Q_JOB_STATUS, {"id": job_id})
        node = data.get("node") or {}
        if bool(node.get("done")):
            return True, ""
        if attempt < max(1, int(poll_attempts or 1)) - 1:
            time.sleep(max(0.0, float(poll_interval or 0)))

    return False, f"Timed out waiting for media reorder job: {job_id}"


def reorder_product_media(
    client: ShopifyClient,
    product_id: str,
    ordered_media_ids: list[str],
    current_media_nodes: list[dict[str, Any]],
    job_poll_attempts: int,
    job_poll_interval: float,
    wait_for_job_completion: bool = False,
) -> tuple[bool, str]:
    if not ordered_media_ids:
        return True, ""

    current_ids = [_norm_str(x.get("id")) for x in current_media_nodes if _norm_str(x.get("id"))]
    if current_ids[:len(ordered_media_ids)] == ordered_media_ids:
        return True, ""

    moves = [
        {"id": media_id, "newPosition": str(position)}
        for position, media_id in enumerate(ordered_media_ids)
    ]

    data = gql(
        client,
        M_PRODUCT_REORDER_MEDIA,
        {"id": product_id, "moves": moves},
    )
    resp = data.get("productReorderMedia") or {}
    errs = (resp.get("mediaUserErrors") or []) + (resp.get("userErrors") or [])
    if errs:
        return False, json.dumps(errs, ensure_ascii=False)[:1000]

    job = resp.get("job") or {}
    job_id = _norm_str(job.get("id"))
    if bool(job.get("done")):
        return True, ""

    # productReorderMedia is asynchronous. For normal Edit__Core apply runs,
    # the accepted mutation is considered successful immediately so the job
    # does not sit in a long polling loop. Set wait_for_job_completion=True
    # only when a blocking confirmation is explicitly required.
    if not wait_for_job_completion:
        return True, f"reorder_job_accepted:{job_id}"

    return wait_for_job(
        client=client,
        job_id=job_id,
        poll_attempts=job_poll_attempts,
        poll_interval=job_poll_interval,
    )


def _parse_variant_media_error_indices(errors: list[dict[str, Any]]) -> tuple[set[int], list[dict[str, Any]]]:
    indexed = set()
    non_indexed = []

    for err in errors:
        field = err.get("field") or []
        idx = None
        if isinstance(field, list):
            for i, part in enumerate(field):
                if str(part) == "variantMedia" and i + 1 < len(field):
                    try:
                        idx = int(field[i + 1])
                    except Exception:
                        idx = None
                    break
        if idx is None:
            non_indexed.append(err)
        else:
            indexed.add(idx)

    return indexed, non_indexed


def apply_variant_media_mutation_batches(
    *,
    client: ShopifyClient,
    mutation: str,
    response_key: str,
    product_id: str,
    ops: list[dict[str, Any]],
    batch_size: int,
    operation_name: str,
) -> dict[str, Any]:
    """Apply append/detach variant-media inputs and return failed row keys."""
    failed_keys = set()
    detail_fail_rows = []

    if not ops:
        return {"failed_keys": failed_keys, "detail_fail_rows": detail_fail_rows}

    total_batches = (len(ops) + batch_size - 1) // batch_size
    for batch_no, (_, batch) in enumerate(_chunk_list(ops, batch_size), start=1):
        variables = {
            "productId": product_id,
            "variantMedia": [x["input"] for x in batch],
        }
        print(
            f"  {operation_name} {batch_no}/{total_batches}: "
            f"{len(batch)} variants ... ",
            end="",
            flush=True,
        )

        try:
            data = gql(client, mutation, variables)
            resp = data.get(response_key) or {}
            errs = resp.get("userErrors") or []

            if not errs:
                print("OK", flush=True)
                continue

            indexed, non_indexed = _parse_variant_media_error_indices(errs)

            if non_indexed:
                for op in batch:
                    failed_keys.add(op["row_key"])
                    detail_fail_rows.append({
                        "entity_type": "VARIANT",
                        "owner_id": op["variant_id"],
                        "field_key": VARIANT_IMAGE_FIELD_KEY,
                        "error_reason": f"{operation_name}_batch_error",
                        "message": (
                            f"sheet_row={op.get('sheet_row')} | product_id={product_id} | "
                            f"errors={json.dumps(non_indexed, ensure_ascii=False)[:500]}"
                        ),
                    })
                print(f"FAILED (fail={len(batch)})", flush=True)
                continue

            for idx in indexed:
                if 0 <= idx < len(batch):
                    op = batch[idx]
                    failed_keys.add(op["row_key"])
                    matched = [
                        e for e in errs
                        if isinstance(e.get("field"), list)
                        and "variantMedia" in [str(x) for x in e.get("field")]
                    ]
                    detail_fail_rows.append({
                        "entity_type": "VARIANT",
                        "owner_id": op["variant_id"],
                        "field_key": VARIANT_IMAGE_FIELD_KEY,
                        "error_reason": f"{operation_name}_error",
                        "message": (
                            f"sheet_row={op.get('sheet_row')} | product_id={product_id} | "
                            f"error={json.dumps((matched or errs)[:1], ensure_ascii=False)[:500]}"
                        ),
                    })

            print(f"PARTIAL_FAIL (fail={len(indexed)})", flush=True)

        except Exception as e:
            for op in batch:
                failed_keys.add(op["row_key"])
                detail_fail_rows.append({
                    "entity_type": "VARIANT",
                    "owner_id": op["variant_id"],
                    "field_key": VARIANT_IMAGE_FIELD_KEY,
                    "error_reason": f"{operation_name}_exception",
                    "message": (
                        f"sheet_row={op.get('sheet_row')} | product_id={product_id} | "
                        f"exception={e}"
                    ),
                })
            print(f"FAILED (fail={len(batch)})", flush=True)

    return {"failed_keys": failed_keys, "detail_fail_rows": detail_fail_rows}



def apply_variant_media_id_plan(
    *,
    client: ShopifyClient,
    variant_inputs: list[dict[str, Any]],
    variant_meta_rows: list[dict[str, Any]],
    batch_size: int,
    retry_attempts: int,
    retry_interval: float,
    progress_every_batches: int = 10,
) -> dict[str, Any]:
    """Batch Variant mediaId assignments with compact progress output."""
    grouped_inputs = defaultdict(list)
    grouped_meta = defaultdict(list)

    for inp, meta in zip(variant_inputs, variant_meta_rows):
        product_id = inp["product_id"]
        grouped_inputs[product_id].append(inp["variant_input"])
        grouped_meta[product_id].append(meta)

    total = len(variant_inputs)
    total_batches = (
        sum(
            (len(items) + batch_size - 1) // batch_size
            for items in grouped_inputs.values()
        )
        if total
        else 0
    )

    print(
        f"=== Applying Variant mediaId batches === "
        f"total={total}, batches={total_batches}, batch_size={batch_size}"
    )

    if total == 0:
        print(
            "=== Variant mediaId batches done === "
            "total=0, ok=0, fail=0"
        )
        return {
            "ok_count": 0,
            "fail_count": 0,
            "detail_fail_rows": [],
        }

    ok_count = 0
    fail_count = 0
    detail_fail_rows = []
    batch_no = 0
    started_at = time.perf_counter()
    progress_every_batches = max(1, int(progress_every_batches or 1))

    for product_id in grouped_inputs:
        inputs = grouped_inputs[product_id]
        metas = grouped_meta[product_id]

        for start_idx, batch_inputs in _chunk_list(
            inputs,
            max(1, int(batch_size or 1)),
        ):
            batch_no += 1
            batch_meta = metas[
                start_idx:start_idx + len(batch_inputs)
            ]

            last_errors = []
            last_exception = None
            success = False

            for attempt in range(
                max(1, int(retry_attempts or 1))
            ):
                try:
                    data = gql(
                        client,
                        M_PRODUCT_VARIANTS_BULK_UPDATE,
                        {
                            "productId": product_id,
                            "variants": batch_inputs,
                            "allowPartialUpdates": True,
                        },
                    )
                    resp = (
                        data.get("productVariantsBulkUpdate")
                        or {}
                    )
                    last_errors = resp.get("userErrors") or []
                    last_exception = None

                    if not last_errors:
                        success = True
                        break

                except Exception as exc:
                    last_exception = exc
                    last_errors = []

                if attempt < max(1, int(retry_attempts or 1)) - 1:
                    time.sleep(
                        max(0.0, float(retry_interval or 0))
                    )

            if success:
                ok_count += len(batch_inputs)
            else:
                fail_count += len(batch_inputs)

                if last_exception is not None:
                    error_text = f"exception={last_exception}"
                else:
                    error_text = (
                        "user_errors="
                        + json.dumps(
                            last_errors,
                            ensure_ascii=False,
                        )[:700]
                    )

                for meta in batch_meta:
                    detail_fail_rows.append({
                        "entity_type": "VARIANT",
                        "owner_id": meta.get("owner_id", ""),
                        "field_key": VARIANT_IMAGE_FIELD_KEY,
                        "error_reason": "variant_media_bulk_update_error",
                        "message": (
                            f"sheet_rows={meta.get('sheet_rows')} | "
                            f"product_id={product_id} | {error_text}"
                        ),
                    })

            if (
                batch_no == total_batches
                or batch_no % progress_every_batches == 0
            ):
                elapsed = max(
                    0.001,
                    time.perf_counter() - started_at,
                )
                rate = batch_no / elapsed
                remaining = max(0, total_batches - batch_no)
                eta_seconds = int(remaining / rate) if rate > 0 else 0

                print(
                    f"[variant media apply] batches="
                    f"{batch_no}/{total_batches} | "
                    f"ok={ok_count} | fail={fail_count} | "
                    f"eta={eta_seconds}s",
                    flush=True,
                )

    print(
        f"=== Variant mediaId batches done === "
        f"total={total}, ok={ok_count}, fail={fail_count}"
    )

    return {
        "ok_count": ok_count,
        "fail_count": fail_count,
        "detail_fail_rows": detail_fail_rows,
    }


def apply_media_plan(
    *,
    client: ShopifyClient,
    product_rows: list[dict[str, Any]],
    variant_rows: list[dict[str, Any]],
    create_batch_size: int,
    variant_batch_size: int,
    media_poll_attempts: int,
    media_poll_interval: float,
    reorder_poll_attempts: int,
    reorder_poll_interval: float,
    wait_for_reorder_job: bool = False,
    variant_assign_retry_attempts: int = 6,
    variant_assign_retry_interval: float = 1.5,
    progress_every_products: int = 100,
    progress_every_batches: int = 10,
) -> dict[str, Any]:
    """Apply Product and Variant image fields with compact progress output."""
    total = len(product_rows) + len(variant_rows)
    print(
        f"=== Applying media core === total={total}, "
        f"product_rows={len(product_rows)}, "
        f"variant_rows={len(variant_rows)}"
    )

    ok_count = 0
    fail_count = 0
    detail_fail_rows: list[dict[str, Any]] = []
    media_cache: dict[str, list[dict[str, Any]]] = {}

    progress_every_products = max(
        1,
        int(progress_every_products or 1),
    )

    # -----------------------------------------------------
    # Product: core.product.images_urls
    # -----------------------------------------------------
    if product_rows:
        product_started_at = time.perf_counter()
        product_attached = 0

        for row_no, row in enumerate(product_rows, start=1):
            product_id = row["owner_id"]
            urls = row["urls"]

            try:
                current_nodes = media_cache.get(product_id)
                if current_nodes is None:
                    current_nodes = fetch_product_media(
                        client,
                        product_id,
                    )

                resolved, missing_urls = match_requested_urls_to_media(
                    urls,
                    current_nodes,
                )

                if missing_urls:
                    product_attached += len(missing_urls)

                    created_map, current_nodes, create_error = (
                        add_product_media_urls_resolve_ids(
                            client=client,
                            product_id=product_id,
                            urls=missing_urls,
                            current_nodes=current_nodes,
                            create_batch_size=create_batch_size,
                            poll_attempts=media_poll_attempts,
                            poll_interval=media_poll_interval,
                        )
                    )

                    if create_error:
                        raise RuntimeError(
                            f"add/resolve media failed: {create_error}"
                        )

                    resolved.update(created_map)

                unresolved = [
                    url
                    for url in urls
                    if not _norm_str(resolved.get(url))
                ]
                if unresolved:
                    raise RuntimeError(
                        "Cannot resolve MediaImage ID(s): "
                        + json.dumps(
                            unresolved[:5],
                            ensure_ascii=False,
                        )
                    )

                ordered_ids = [resolved[url] for url in urls]

                reordered, reorder_message = reorder_product_media(
                    client=client,
                    product_id=product_id,
                    ordered_media_ids=ordered_ids,
                    current_media_nodes=current_nodes,
                    job_poll_attempts=reorder_poll_attempts,
                    job_poll_interval=reorder_poll_interval,
                    wait_for_job_completion=wait_for_reorder_job,
                )
                if not reordered:
                    raise RuntimeError(reorder_message)

                media_cache[product_id] = current_nodes
                ok_count += 1

            except Exception as exc:
                fail_count += 1
                detail_fail_rows.append({
                    "entity_type": "PRODUCT",
                    "owner_id": product_id,
                    "field_key": PRODUCT_IMAGES_FIELD_KEY,
                    "error_reason": "product_media_apply_error",
                    "message": (
                        f"sheet_row={row.get('sheet_row')} | "
                        f"exception={exc}"
                    ),
                })

            if (
                row_no == len(product_rows)
                or row_no % progress_every_products == 0
            ):
                elapsed = max(
                    0.001,
                    time.perf_counter() - product_started_at,
                )
                rate = row_no / elapsed
                remaining = max(0, len(product_rows) - row_no)
                eta_seconds = int(remaining / rate) if rate > 0 else 0

                print(
                    f"[product media] products="
                    f"{row_no}/{len(product_rows)} | "
                    f"ok={ok_count} | fail={fail_count} | "
                    f"attached={product_attached} | "
                    f"eta={eta_seconds}s",
                    flush=True,
                )

    # -----------------------------------------------------
    # Variant: core.variant.image_url
    # -----------------------------------------------------
    variant_by_product = defaultdict(list)
    for row in variant_rows:
        variant_by_product[row["product_id"]].append(row)

    variant_set_inputs: list[dict[str, Any]] = []
    variant_set_meta: list[dict[str, Any]] = []
    already_correct_count = 0

    product_groups = list(variant_by_product.items())

    if product_groups:
        prepare_started_at = time.perf_counter()
        prepare_ready_products = 0
        prepare_failed_products = 0
        prepare_variants = 0
        prepare_attached = 0

        print(
            f"=== Preparing Variant media === "
            f"products={len(product_groups)}, "
            f"variants={len(variant_rows)}"
        )

        for product_no, (product_id, rows_for_product) in enumerate(
            product_groups,
            start=1,
        ):
            set_rows = [
                row
                for row in rows_for_product
                if row["action"] == "SET"
            ]
            clear_rows = [
                row
                for row in rows_for_product
                if row["action"] == "CLEAR"
            ]

            if set_rows:
                prepare_variants += len(set_rows)

                try:
                    current_nodes = media_cache.get(product_id)
                    if current_nodes is None:
                        current_nodes = fetch_product_media(
                            client,
                            product_id,
                        )

                    requested_urls = _dedupe_keep_order([
                        row["url"]
                        for row in set_rows
                    ])
                    resolved, missing_urls = (
                        match_requested_urls_to_media(
                            requested_urls,
                            current_nodes,
                        )
                    )

                    if missing_urls:
                        prepare_attached += len(missing_urls)

                        created_map, current_nodes, create_error = (
                            add_product_media_urls_resolve_ids(
                                client=client,
                                product_id=product_id,
                                urls=missing_urls,
                                current_nodes=current_nodes,
                                create_batch_size=create_batch_size,
                                poll_attempts=media_poll_attempts,
                                poll_interval=media_poll_interval,
                            )
                        )

                        if create_error:
                            raise RuntimeError(
                                f"add/resolve media failed: {create_error}"
                            )

                        resolved.update(created_map)

                    media_cache[product_id] = current_nodes

                    for row in set_rows:
                        target_media_id = _norm_str(
                            resolved.get(row["url"])
                        )
                        if not target_media_id:
                            raise RuntimeError(
                                "Cannot resolve MediaImage ID for URL: "
                                + row["url"]
                            )

                        current_media_ids = _dedupe_keep_order(
                            row.get("current_media_ids") or []
                        )

                        if current_media_ids == [target_media_id]:
                            already_correct_count += 1
                            continue

                        variant_set_inputs.append({
                            "product_id": product_id,
                            "variant_input": {
                                "id": row["owner_id"],
                                "mediaId": target_media_id,
                            },
                        })
                        variant_set_meta.append({
                            "entity_type": "VARIANT",
                            "owner_id": row["owner_id"],
                            "product_id": product_id,
                            "field_key": VARIANT_IMAGE_FIELD_KEY,
                            "sheet_rows": [row.get("sheet_row")],
                            "media_plan": "variant_media_id",
                        })

                    prepare_ready_products += 1

                except Exception as exc:
                    prepare_failed_products += 1
                    fail_count += len(set_rows)

                    for row in set_rows:
                        detail_fail_rows.append({
                            "entity_type": "VARIANT",
                            "owner_id": row["owner_id"],
                            "field_key": VARIANT_IMAGE_FIELD_KEY,
                            "error_reason": "variant_media_prepare_error",
                            "message": (
                                f"sheet_row={row.get('sheet_row')} | "
                                f"product_id={product_id} | "
                                f"exception={exc}"
                            ),
                        })

            if clear_rows:
                detach_ops = []
                clear_without_media = 0

                for row in clear_rows:
                    current_ids = _dedupe_keep_order(
                        row.get("current_media_ids") or []
                    )
                    if not current_ids:
                        clear_without_media += 1
                        continue

                    detach_ops.append({
                        "row_key": (
                            f"{row['owner_id']}|"
                            f"{row.get('sheet_row')}|clear"
                        ),
                        "variant_id": row["owner_id"],
                        "sheet_row": row.get("sheet_row"),
                        "input": {
                            "variantId": row["owner_id"],
                            "mediaIds": current_ids,
                        },
                    })

                detach_result = apply_variant_media_mutation_batches(
                    client=client,
                    mutation=M_VARIANT_DETACH_MEDIA,
                    response_key="productVariantDetachMedia",
                    product_id=product_id,
                    ops=detach_ops,
                    batch_size=max(
                        1,
                        int(variant_batch_size or 1),
                    ),
                    operation_name="variant_media_clear",
                )

                clear_fail = len(
                    detach_result["failed_keys"]
                )
                clear_ok = (
                    len(detach_ops)
                    - clear_fail
                    + clear_without_media
                )
                ok_count += clear_ok
                fail_count += clear_fail
                detail_fail_rows.extend(
                    detach_result["detail_fail_rows"]
                )

            if (
                product_no == len(product_groups)
                or product_no % progress_every_products == 0
            ):
                elapsed = max(
                    0.001,
                    time.perf_counter() - prepare_started_at,
                )
                rate = product_no / elapsed
                remaining = max(
                    0,
                    len(product_groups) - product_no,
                )
                eta_seconds = int(remaining / rate) if rate > 0 else 0

                print(
                    f"[variant media prepare] products="
                    f"{product_no}/{len(product_groups)} | "
                    f"variants={prepare_variants} | "
                    f"ready={prepare_ready_products} | "
                    f"fail={prepare_failed_products} | "
                    f"attached={prepare_attached} | "
                    f"eta={eta_seconds}s",
                    flush=True,
                )

    if variant_set_inputs:
        variant_set_result = apply_variant_media_id_plan(
            client=client,
            variant_inputs=variant_set_inputs,
            variant_meta_rows=variant_set_meta,
            batch_size=max(
                1,
                int(variant_batch_size or 1),
            ),
            retry_attempts=variant_assign_retry_attempts,
            retry_interval=variant_assign_retry_interval,
            progress_every_batches=progress_every_batches,
        )

        ok_count += variant_set_result["ok_count"]
        fail_count += variant_set_result["fail_count"]
        detail_fail_rows.extend(
            variant_set_result["detail_fail_rows"]
        )

    ok_count += already_correct_count

    print(
        f"=== media core done === total={total}, "
        f"ok={ok_count}, fail={fail_count}, "
        f"already_correct={already_correct_count}"
    )

    return {
        "ok_count": ok_count,
        "fail_count": fail_count,
        "detail_fail_rows": detail_fail_rows,
    }


# =========================================================
# Apply helpers
# =========================================================

def parse_error_index(field_path):
    try:
        if isinstance(field_path, list) and len(field_path) >= 2 and str(field_path[0]) == "metafields":
            return int(field_path[1])
    except Exception:
        return None
    return None


def apply_metafield_plan(
    client: ShopifyClient,
    set_inputs: list[dict[str, Any]],
    meta_rows: list[dict[str, Any]],
    set_batch_size: int,
) -> dict[str, Any]:
    total = len(set_inputs)
    total_batches = (total + set_batch_size - 1) // set_batch_size if total else 0

    print(f"=== Applying metafieldsSet === total={total}, batches={total_batches}, batch_size={set_batch_size}")

    if total == 0:
        print(f"=== metafieldsSet done === total=0, ok=0, fail=0")
        return {"ok_count": 0, "fail_count": 0, "detail_fail_rows": []}

    ok_count = 0
    fail_count = 0
    detail_fail_rows = []

    for batch_no, (start_idx, batch) in enumerate(_chunk_list(set_inputs, set_batch_size), start=1):
        meta_batch = meta_rows[start_idx:start_idx + len(batch)]
        print(f"Batch {batch_no}/{total_batches}: {len(batch)} items ... ", end="", flush=True)

        try:
            data = gql(client, M_METAFIELDS_SET, {"metafields": batch})
            resp = data["metafieldsSet"]
            user_errors = resp.get("userErrors") or []

            if not user_errors:
                ok_count += len(batch)
                print("OK", flush=True)
                continue

            err_by_i = {}
            non_indexed_errors = []

            for e in user_errors:
                idx = parse_error_index(e.get("field"))
                if idx is None:
                    non_indexed_errors.append(e)
                else:
                    err_by_i.setdefault(idx, []).append(e)

            fail_items = 0
            for idx, errs in err_by_i.items():
                if not (0 <= idx < len(meta_batch)):
                    continue
                fail_items += 1
                r = meta_batch[idx]
                inp = batch[idx]
                detail_fail_rows.append({
                    "entity_type": r.get("entity_type", ""),
                    "owner_id": r.get("owner_id", ""),
                    "field_key": r.get("field_key", ""),
                    "error_reason": "shopify_user_error",
                    "message": (
                        f"sheet_row={r.get('sheet_row')} | "
                        f"msg={errs[0].get('message', '')} | "
                        f"field={errs[0].get('field')} | "
                        f"ns={inp.get('namespace')} key={inp.get('key')} type={inp.get('type')}"
                    ),
                })

            if fail_items == 0:
                fail_count += len(batch)
                detail_fail_rows.append({
                    "entity_type": "",
                    "owner_id": "",
                    "field_key": "",
                    "error_reason": "shopify_batch_error",
                    "message": (
                        f"batch_error start={start_idx} size={len(batch)} | "
                        f"user_errors={json.dumps(non_indexed_errors, ensure_ascii=False)[:500]}"
                    ),
                })
                print(f"FAILED (fail={len(batch)})", flush=True)
            else:
                batch_ok = len(batch) - fail_items
                ok_count += batch_ok
                fail_count += fail_items
                print(f"PARTIAL_FAIL (ok={batch_ok}, fail={fail_items})", flush=True)

        except Exception as e:
            fail_count += len(batch)
            for r in meta_batch:
                detail_fail_rows.append({
                    "entity_type": r.get("entity_type", ""),
                    "owner_id": r.get("owner_id", ""),
                    "field_key": r.get("field_key", ""),
                    "error_reason": "batch_exception",
                    "message": f"sheet_row={r.get('sheet_row')} | exception: {e}",
                })
            print(f"FAILED (fail={len(batch)})", flush=True)

    print(f"=== metafieldsSet done === total={total}, ok={ok_count}, fail={fail_count}")
    return {"ok_count": ok_count, "fail_count": fail_count, "detail_fail_rows": detail_fail_rows}
    

def fetch_product_tags(client: ShopifyClient, product_id: str) -> list[str]:
    q = """
    query($id: ID!) {
      node(id: $id) {
        ... on Product {
          id
          tags
        }
      }
    }
    """
    data = gql(client, q, {"id": product_id})
    node = data.get("node")
    if not node:
        raise RuntimeError(f"Product not found for tag delta: {product_id}")
    return node.get("tags") or []


def _build_tag_delta_mutation(rows: list[dict[str, Any]]) -> tuple[str, dict]:
    """Use variables for all values, and unique aliases for per-product results."""
    declarations = []
    selections = []
    variables = {}
    for i, row in enumerate(rows):
        operation = {"ADD": "tagsAdd", "REMOVE": "tagsRemove"}[row["mode"]]
        declarations.extend([f"$id{i}: ID!", f"$tags{i}: [String!]!"])
        variables[f"id{i}"] = row["owner_id"]
        variables[f"tags{i}"] = row["tags"]
        selections.append(
            f"t{i}: {operation}(id: $id{i}, tags: $tags{i}) "
            "{ node { id } userErrors { field message } }"
        )
    return (
        "mutation ProductTagDeltas(" + ", ".join(declarations) + ") {\n"
        + "\n".join(selections) + "\n}",
        variables,
    )


def apply_product_tag_delta_batches(
    client: ShopifyClient,
    tag_delta_rows: list[dict[str, Any]],
    set_batch_size: int,
) -> dict[str, Any]:
    """Write tag deltas directly; preserve successful aliases in partial responses.

    Retry of ADD/REMOVE is idempotent for this plan (one mode per product).
    The existing GraphQL transport retains visible transient/throttle retries.
    A maximum of 25 mutation aliases bounds the requested query cost.
    """
    size = max(1, min(int(set_batch_size or 1), 25))
    total = len(tag_delta_rows)
    batches = (total + size - 1) // size
    ok_count = 0
    failures = []
    started = time.perf_counter()
    print(f"=== Applying tagsAdd/tagsRemove === total={total}, batches={batches}, "
          f"batch_size={size} | one HTTP request per nonempty batch", flush=True)

    def fail(row, reason, message):
        failures.append({
            "entity_type": "PRODUCT",
            "owner_id": row.get("owner_id", ""),
            "field_key": "core.tags",
            "error_reason": reason,
            "message": f"sheet_rows={row.get('sheet_rows', [])} | {message}",
        })

    for batch_no, (offset, original_rows) in enumerate(_chunk_list(tag_delta_rows, size), 1):
        batch_started = time.perf_counter()
        before_ok, before_fail = ok_count, len(failures)
        rows = []
        for row in original_rows:
            try:
                if row.get("mode") not in {"ADD", "REMOVE"}:
                    raise ValueError("Tag delta mode must be ADD or REMOVE")
                tags = list(dict.fromkeys(_norm_str(t) for t in row.get("tags", []) if _norm_str(t)))
                if len(tags) > 250:
                    raise ValueError("A tag delta accepts at most 250 distinct tags per product")
                if not tags:
                    ok_count += 1  # Empty delta: no write required.
                    continue
                rows.append({**row, "tags": tags})
            except Exception as exc:
                fail(row, "product_tags_delta_invalid", str(exc))

        if rows:
            query, variables = _build_tag_delta_mutation(rows)
            print(f"[tags apply] batch={batch_no}/{batches} sending | products={len(rows)}", flush=True)
            try:
                errors = []
                try:
                    data = gql(client, query, variables)
                except _PartialGqlError as exc:
                    data, errors = exc.data, exc.errors
                # Errors without an alias path cannot safely be assigned to one product.
                unscoped = [e for e in errors if not e.get("path")]
                for i, row in enumerate(rows):
                    alias = f"t{i}"
                    alias_errors = unscoped + [e for e in errors if (e.get("path") or [None])[0] == alias]
                    payload = data.get(alias)
                    if alias_errors:
                        fail(row, "product_tags_delta_graphql_error", json.dumps(alias_errors, ensure_ascii=False))
                    elif not isinstance(payload, dict):
                        fail(row, "product_tags_delta_missing_result", f"Missing or null payload: {alias}")
                    elif payload.get("userErrors"):
                        fail(row, "product_tags_delta_error", json.dumps(payload["userErrors"], ensure_ascii=False))
                    elif (payload.get("node") or {}).get("id") != row["owner_id"]:
                        fail(row, "product_tags_delta_missing_node", f"Missing or mismatched product ID: {alias}")
                    else:
                        ok_count += 1
            except Exception as exc:
                for row in rows:
                    fail(row, "product_tags_delta_exception", str(exc))

        done = offset + len(original_rows)
        elapsed = time.perf_counter() - started
        eta = elapsed / done * (total - done) if done else 0
        print(f"[tags apply] batch={batch_no}/{batches} complete | products={done}/{total} | "
              f"batch_ok={ok_count - before_ok} | batch_fail={len(failures) - before_fail} | "
              f"ok={ok_count} | fail={len(failures)} | "
              f"batch_elapsed={time.perf_counter() - batch_started:.1f}s | "
              f"elapsed={elapsed:.1f}s | eta≈{eta:.0f}s", flush=True)

    print(f"=== tagsAdd/tagsRemove done === total={total}, ok={ok_count}, fail={len(failures)}", flush=True)
    return {"ok_count": ok_count, "fail_count": len(failures), "detail_fail_rows": failures}


def apply_product_core_plan(
    client: ShopifyClient,
    product_inputs: list[dict[str, Any]],
    product_meta_rows: list[dict[str, Any]],
    tag_delta_rows: list[dict[str, Any]],
    set_batch_size: int,
) -> dict[str, Any]:
    # Defensive filter also protects callers that pass older ID-only plans.
    ops = [(inp, meta) for inp, meta in zip(product_inputs, product_meta_rows) if len(inp) > 1]
    size = max(1, int(set_batch_size or 1))
    total = len(ops)
    batches = (total + size - 1) // size
    ok_count = 0
    failures = []
    print(f"=== Applying productUpdate === total={total}, batches={batches}, "
          f"progress_group_size={size} | scalar fields / tags SET/CLEAR", flush=True)
    for batch_no, (_, batch) in enumerate(_chunk_list(ops, size), 1):
        batch_ok, before_fail = 0, len(failures)
        for inp, meta in batch:
            try:
                data = gql(client, M_PRODUCT_UPDATE, {"input": inp})
                payload = data.get("productUpdate")
                if not isinstance(payload, dict):
                    raise RuntimeError("Missing productUpdate payload")
                errors = payload.get("userErrors") or []
                if errors:
                    failures.append({
                        "entity_type": meta.get("entity_type", ""),
                        "owner_id": meta.get("owner_id", ""),
                        "field_key": meta.get("field_key", ""),
                        "error_reason": "product_update_error",
                        "message": f"sheet_rows={meta.get('sheet_rows')} | errors={errors}",
                    })
                else:
                    batch_ok += 1
            except Exception as exc:
                failures.append({
                    "entity_type": meta.get("entity_type", ""),
                    "owner_id": meta.get("owner_id", ""),
                    "field_key": meta.get("field_key", ""),
                    "error_reason": "product_update_exception",
                    "message": f"sheet_rows={meta.get('sheet_rows')} | exception={exc}",
                })
        ok_count += batch_ok
        print(f"[productUpdate] group={batch_no}/{batches} | ok={batch_ok} | "
              f"fail={len(failures) - before_fail}", flush=True)
    print(f"=== productUpdate done === total={total}, ok={ok_count}, fail={len(failures)}", flush=True)

    tag_result = apply_product_tag_delta_batches(client, tag_delta_rows, set_batch_size)
    return {
        "ok_count": ok_count + tag_result["ok_count"],
        "fail_count": len(failures) + tag_result["fail_count"],
        "detail_fail_rows": failures + tag_result["detail_fail_rows"],
    }



def apply_collection_core_plan(
    client: ShopifyClient,
    collection_inputs: list[dict[str, Any]],
    collection_meta_rows: list[dict[str, Any]],
    set_batch_size: int,
) -> dict[str, Any]:
    """Apply Collection core fields supported by Edit__Core."""
    total = len(collection_inputs)
    batch_size = max(1, int(set_batch_size or 1))
    total_batches = (total + batch_size - 1) // batch_size if total else 0

    print(
        f"=== Applying collectionUpdate === total={total}, "
        f"batches={total_batches}, batch_size={batch_size}"
    )

    if total == 0:
        print("=== collectionUpdate done === total=0, ok=0, fail=0")
        return {"ok_count": 0, "fail_count": 0, "detail_fail_rows": []}

    ok_count = 0
    fail_count = 0
    detail_fail_rows = []

    for batch_no, (start_idx, batch_inputs) in enumerate(
        _chunk_list(collection_inputs, batch_size),
        start=1,
    ):
        batch_meta = collection_meta_rows[start_idx:start_idx + len(batch_inputs)]
        batch_ok = 0
        batch_fail = 0

        for inp, meta in zip(batch_inputs, batch_meta):
            try:
                data = gql(client, M_COLLECTION_UPDATE, {"input": inp})
                resp = data.get("collectionUpdate") or {}
                errs = resp.get("userErrors") or []
                collection = resp.get("collection") or {}

                if errs or not collection.get("id"):
                    batch_fail += 1
                    first_err = errs[0] if errs else {}
                    detail_fail_rows.append({
                        "entity_type": "COLLECTION",
                        "owner_id": meta.get("owner_id", ""),
                        "field_key": meta.get("field_key", "core.collection"),
                        "error_reason": "collection_update_error",
                        "message": (
                            f"sheet_rows={meta.get('sheet_rows')} | "
                            f"msg={first_err.get('message', 'No collection returned')} | "
                            f"field={first_err.get('field')}"
                        ),
                    })
                else:
                    batch_ok += 1

            except Exception as e:
                batch_fail += 1
                detail_fail_rows.append({
                    "entity_type": "COLLECTION",
                    "owner_id": meta.get("owner_id", ""),
                    "field_key": meta.get("field_key", "core.collection"),
                    "error_reason": "collection_update_exception",
                    "message": f"sheet_rows={meta.get('sheet_rows')} | exception={e}",
                })

        ok_count += batch_ok
        fail_count += batch_fail

        print(
            f"Batch {batch_no}/{total_batches}: {len(batch_inputs)} items ... ",
            end="",
            flush=True,
        )
        if batch_fail == 0:
            print("OK", flush=True)
        elif batch_ok == 0:
            print(f"FAILED (fail={batch_fail})", flush=True)
        else:
            print(f"PARTIAL_FAIL (ok={batch_ok}, fail={batch_fail})", flush=True)

    print(
        f"=== collectionUpdate done === total={total}, "
        f"ok={ok_count}, fail={fail_count}"
    )
    return {
        "ok_count": ok_count,
        "fail_count": fail_count,
        "detail_fail_rows": detail_fail_rows,
    }


def _build_inventory_item_batch_mutation(batch_size: int) -> str:
    variable_defs = []
    fields = []

    for i in range(batch_size):
        variable_defs.append(f"$id{i}: ID!")
        variable_defs.append(f"$input{i}: InventoryItemInput!")
        fields.append(
            f"""
  item{i}: inventoryItemUpdate(id: $id{i}, input: $input{i}) {{
    inventoryItem {{
      id
      sku
    }}
    userErrors {{
      field
      message
    }}
  }}
""".rstrip()
        )

    return "mutation inventoryItemBatch(" + ", ".join(variable_defs) + ") {\n" + "\n".join(fields) + "\n}"


def apply_inventory_item_plan(
    client: ShopifyClient,
    item_inputs: list[dict[str, Any]],
    item_meta_rows: list[dict[str, Any]],
    set_batch_size: int,
) -> dict[str, Any]:
    """Update InventoryItem fields such as SKU and cost, batching aliases per HTTP request.

    Cost is sent as InventoryItemInput.cost. Shopify interprets it in the
    shop's default currency; no currency field is queried or written.
    """
    total = len(item_inputs)
    batch_size = max(1, min(int(set_batch_size or 1), 25))
    total_batches = (total + batch_size - 1) // batch_size if total else 0

    print(
        f"=== Applying inventoryItemUpdate (SKU/Cost) batches === "
        f"total={total}, batches={total_batches}, batch_size={batch_size}"
    )

    if total == 0:
        print("=== inventoryItemUpdate (SKU/Cost) done === total=0, ok=0, fail=0")
        return {"ok_count": 0, "fail_count": 0, "detail_fail_rows": []}

    ok_count = 0
    fail_count = 0
    detail_fail_rows = []

    for batch_no, (start_idx, batch_inputs) in enumerate(_chunk_list(item_inputs, batch_size), start=1):
        batch_meta = item_meta_rows[start_idx:start_idx + len(batch_inputs)]
        mutation = _build_inventory_item_batch_mutation(len(batch_inputs))
        variables = {}

        for i, item in enumerate(batch_inputs):
            variables[f"id{i}"] = item["inventory_item_id"]
            variables[f"input{i}"] = dict(item.get("input") or {})

        print(f"Batch {batch_no}/{total_batches}: {len(batch_inputs)} items ... ", end="", flush=True)

        try:
            data = gql(client, mutation, variables)
            batch_ok = 0
            batch_fail = 0

            for i, meta in enumerate(batch_meta):
                payload = data.get(f"item{i}") or {}
                errs = payload.get("userErrors") or []
                inventory_item = payload.get("inventoryItem") or {}

                if errs or not inventory_item.get("id"):
                    batch_fail += 1
                    first_err = errs[0] if errs else {}
                    detail_fail_rows.append({
                        "entity_type": meta.get("entity_type", "VARIANT"),
                        "owner_id": meta.get("owner_id", ""),
                        "field_key": meta.get("field_key", "core.inventory_item"),
                        "error_reason": "inventory_item_update_error",
                        "message": (
                            f"sheet_rows={meta.get('sheet_rows')} | "
                            f"inventory_item_id={meta.get('inventory_item_id')} | "
                            f"msg={first_err.get('message', 'No inventoryItem returned')} | "
                            f"field={first_err.get('field')}"
                        ),
                    })
                else:
                    batch_ok += 1

            ok_count += batch_ok
            fail_count += batch_fail

            if batch_fail == 0:
                print("OK", flush=True)
            elif batch_ok == 0:
                print(f"FAILED (fail={batch_fail})", flush=True)
            else:
                print(f"PARTIAL_FAIL (ok={batch_ok}, fail={batch_fail})", flush=True)

        except Exception as e:
            fail_count += len(batch_inputs)
            for meta in batch_meta:
                detail_fail_rows.append({
                    "entity_type": meta.get("entity_type", "VARIANT"),
                    "owner_id": meta.get("owner_id", ""),
                    "field_key": meta.get("field_key", "core.inventory_item"),
                    "error_reason": "inventory_item_batch_exception",
                    "message": (
                        f"sheet_rows={meta.get('sheet_rows')} | "
                        f"inventory_item_id={meta.get('inventory_item_id')} | exception={e}"
                    ),
                })
            print(f"FAILED (fail={len(batch_inputs)})", flush=True)

    print(f"=== inventoryItemUpdate (SKU/Cost) done === total={total}, ok={ok_count}, fail={fail_count}")
    return {"ok_count": ok_count, "fail_count": fail_count, "detail_fail_rows": detail_fail_rows}

def apply_variant_core_plan(
    client: ShopifyClient,
    variant_inputs: list[dict[str, Any]],
    variant_meta_rows: list[dict[str, Any]],
    set_batch_size: int,
) -> dict[str, Any]:
    grouped_inputs = defaultdict(list)
    grouped_meta = defaultdict(list)

    for inp, meta in zip(variant_inputs, variant_meta_rows):
        product_id = inp["product_id"]
        grouped_inputs[product_id].append(inp["variant_input"])
        grouped_meta[product_id].append(meta)

    total = len(variant_inputs)
    total_batches = sum((len(v) + set_batch_size - 1) // set_batch_size for v in grouped_inputs.values()) if total else 0

    print(f"=== Applying productVariantsBulkUpdate === total={total}, batches={total_batches}, batch_size={set_batch_size}")

    if total == 0:
        print("=== productVariantsBulkUpdate done === total=0, ok=0, fail=0")
        return {"ok_count": 0, "fail_count": 0, "detail_fail_rows": []}

    ok_count = 0
    fail_count = 0
    detail_fail_rows = []
    batch_no = 0

    for product_id in grouped_inputs.keys():
        inputs = grouped_inputs[product_id]
        metas = grouped_meta[product_id]

        for start_idx, batch_inputs in _chunk_list(inputs, set_batch_size):
            batch_no += 1
            batch_meta = metas[start_idx:start_idx + len(batch_inputs)]

            print(f"Batch {batch_no}/{total_batches}: {len(batch_inputs)} items ... ", end="", flush=True)

            try:
                data = gql(
                    client,
                    M_PRODUCT_VARIANTS_BULK_UPDATE,
                    {
                        "productId": product_id,
                        "variants": batch_inputs,
                        "allowPartialUpdates": True,
                    },
                )
                resp = (data.get("productVariantsBulkUpdate") or {})
                errs = resp.get("userErrors") or []

                if not errs:
                    ok_count += len(batch_inputs)
                    print("OK", flush=True)
                    continue

                err_map = defaultdict(list)
                non_indexed = []

                for e in errs:
                    field = e.get("field") or []
                    idx = None
                    if isinstance(field, list):
                        for i, part in enumerate(field):
                            if str(part) == "variants" and i + 1 < len(field):
                                try:
                                    idx = int(field[i + 1])
                                    break
                                except Exception:
                                    pass
                    if idx is None:
                        non_indexed.append(e)
                    else:
                        err_map[idx].append(e)

                if not err_map:
                    fail_count += len(batch_inputs)
                    for meta in batch_meta:
                        detail_fail_rows.append({
                            "entity_type": meta.get("entity_type", ""),
                            "owner_id": meta.get("owner_id", ""),
                            "field_key": meta.get("field_key", ""),
                            "error_reason": "variant_bulk_update_error",
                            "message": f"sheet_rows={meta.get('sheet_rows')} | product_id={product_id} | user_errors={json.dumps(non_indexed, ensure_ascii=False)[:500]}",
                        })
                    print(f"FAILED (fail={len(batch_inputs)})", flush=True)
                    continue

                batch_fail = 0
                for idx, item_errs in err_map.items():
                    if 0 <= idx < len(batch_meta):
                        meta = batch_meta[idx]
                        batch_fail += 1
                        detail_fail_rows.append({
                            "entity_type": meta.get("entity_type", ""),
                            "owner_id": meta.get("owner_id", ""),
                            "field_key": meta.get("field_key", ""),
                            "error_reason": "variant_bulk_update_error",
                            "message": f"sheet_rows={meta.get('sheet_rows')} | product_id={product_id} | msg={item_errs[0].get('message', '')} | field={item_errs[0].get('field')}",
                        })

                batch_ok = len(batch_inputs) - batch_fail
                ok_count += batch_ok
                fail_count += batch_fail

                if batch_fail == 0:
                    print("OK", flush=True)
                elif batch_ok == 0:
                    print(f"FAILED (fail={batch_fail})", flush=True)
                else:
                    print(f"PARTIAL_FAIL (ok={batch_ok}, fail={batch_fail})", flush=True)

            except Exception as e:
                fail_count += len(batch_inputs)
                for meta in batch_meta:
                    detail_fail_rows.append({
                        "entity_type": meta.get("entity_type", ""),
                        "owner_id": meta.get("owner_id", ""),
                        "field_key": meta.get("field_key", ""),
                        "error_reason": "variant_bulk_update_exception",
                        "message": f"sheet_rows={meta.get('sheet_rows')} | product_id={product_id} | exception={e}",
                    })
                print(f"FAILED (fail={len(batch_inputs)})", flush=True)

    print(f"=== productVariantsBulkUpdate done === total={total}, ok={ok_count}, fail={fail_count}")
    return {"ok_count": ok_count, "fail_count": fail_count, "detail_fail_rows": detail_fail_rows}


# =========================================================
# Main entry
# =========================================================

def run(
    *,
    site_code: str,
    job_name: str = DEFAULT_JOB_NAME,

    gsheet_sa_value: str,
    shopify_access_token: str,
    shop_domain: str,
    api_version: str,

    console_core_url: str,
    gsheet_sa_secret_name: str = "",
    shopify_token_secret_name: str = "",

    input_sheet_label: str = "edit",
    worksheet_title: str = "Edit__Core",
    cfg_sheet_label: str = "config",
    cfg_tab_fields: str = CFG_FIELDS_TAB_DEFAULT,
    runlog_sheet_label: str = "runlog_sheet",
    runlog_tab_name: str = "Ops__RunLog",
    cfg_sites_tab: str = CFG_SITES_TAB_DEFAULT,
    run_id: Optional[str] = None,
    dry_run: bool = True,
    confirmed: bool = False,
    preview_limit: int = 50,
    mode_default: str = "STRICT",
    write_mode: str = "UPSERT",
    delete_empty: bool = False,
    only_entity_types: Optional[set[str]] = None,
    only_field_prefixes: Optional[set[str]] = None,
    reference_default_kind: str = "mixed",
    type_override_by_field_key: Optional[dict[str, str]] = None,
    set_batch_size: int = 25,
    http_timeout: int = 60,
    media_create_batch_size: int = 20,
    media_variant_batch_size: int = 25,
    media_poll_attempts: int = 30,
    media_poll_interval: float = 2.0,
    media_reorder_poll_attempts: int = 30,
    media_reorder_poll_interval: float = 1.0,
    media_wait_for_reorder_job: bool = False,
    media_variant_assign_retry_attempts: int = 6,
    media_variant_assign_retry_interval: float = 1.5,
    media_progress_every_products: int = 100,
    media_progress_every_batches: int = 10,
    abort_if_fieldkey_contains: str = ".shopify.",
    detail_max_per_reason: int = 2,
) -> dict[str, Any]:
    if write_mode.upper() != "UPSERT":
        raise ValueError(f"Currently only WRITE_MODE='UPSERT' is supported, got: {write_mode}")

    run_id = run_id or _utc_run_id("edit")

    resolved_shop_domain = _norm_str(shop_domain)
    resolved_api_version = _norm_str(api_version)
    if not resolved_shop_domain:
        raise ValueError("Resolved SHOP_DOMAIN is empty.")
    if not resolved_api_version:
        raise ValueError("Resolved SHOPIFY_API_VERSION is empty.")

    gc = build_gsheet_client(gsheet_sa_value)
    shopify = build_shopify_client(
        shopify_access_token=shopify_access_token,
        shop_domain=resolved_shop_domain,
        api_version=resolved_api_version,
        http_timeout=http_timeout,
    )

    _, ws_edit, edit_sheet_url = open_ws_by_label_and_title(
        gc=gc,
        console_core_url=console_core_url,
        site_code=site_code,
        label=input_sheet_label,
        worksheet_title=worksheet_title,
        cfg_sites_tab=cfg_sites_tab,
    )

    _, ws_cfg_fields, cfg_sheet_url = open_ws_by_label_and_title(
        gc=gc,
        console_core_url=console_core_url,
        site_code=site_code,
        label=cfg_sheet_label,
        worksheet_title=cfg_tab_fields,
        cfg_sites_tab=cfg_sites_tab,
    )

    runlog_sheet_url = get_sheet_url_by_label(
        gc=gc,
        console_core_url=console_core_url,
        site_code=site_code,
        label=runlog_sheet_label,
        cfg_sites_tab=cfg_sites_tab,
    )

    logger = RunLogger(
        gc=gc,
        runlog_sheet_url=runlog_sheet_url,
        runlog_tab_name=runlog_tab_name,
        run_id=run_id,
        job_name=job_name,
        site_code=site_code,
    )

    phase_started_at = time.perf_counter()
    print("\n====================================")
    print("EDIT__CORE PREPARE START")
    print("====================================")
    print("run_id:", run_id)
    print("input:", f"{input_sheet_label} / {worksheet_title}")

    df = load_edit_core(ws_edit)
    print(
        f"[prepare 1/5] sheet loaded | rows={len(df)} | "
        f"elapsed={time.perf_counter() - phase_started_at:.1f}s",
        flush=True,
    )

    scope_prefixes = (
        {"mf.", "v_mf.", "core."}
        if only_field_prefixes is None
        else only_field_prefixes
    )

    df_work = filter_pending_rows(
        df=df,
        mode_default=mode_default,
        only_entity_types=only_entity_types,
        only_field_prefixes=scope_prefixes,
    )

    rows_loaded = int(len(df))
    rows_pending = int(len(df_work))
    print(
        f"[prepare 2/5] pending filtered | pending={rows_pending} | "
        f"scope={sorted(scope_prefixes)} | "
        f"elapsed={time.perf_counter() - phase_started_at:.1f}s",
        flush=True,
    )

    if df_work.empty:
        logger.log_row(
            phase="preview",
            log_type="summary",
            status="SUCCESS",
            rows_loaded=rows_loaded,
            rows_pending=0,
            rows_recognized=0,
            rows_planned=0,
            rows_written=0,
            rows_skipped=0,
            message="No pending rows in scope",
            error_reason="",
        )
        logger.flush()
        return {
            "status": "no_pending_rows",
            "summary": {"rows_loaded": rows_loaded, "rows_pending": 0, "rows_recognized": 0, "rows_planned": 0, "rows_skipped": 0},
            "preview": [],
            "warnings": [],
            "meta": {"site_code": site_code, "job_name": job_name, "run_id": run_id, "edit_sheet_url": edit_sheet_url, "cfg_sheet_url": cfg_sheet_url, "runlog_sheet_url": runlog_sheet_url},
        }

    df_parsed, df_bad = recognize_rows(df_work, mode_default=mode_default)
    rows_recognized = int(len(df_parsed))
    print(
        f"[prepare 3/5] rows recognized | recognized={rows_recognized} | "
        f"rejected={len(df_bad)} | "
        f"elapsed={time.perf_counter() - phase_started_at:.1f}s",
        flush=True,
    )

    if df_parsed.empty:
        rows_skipped = int(len(df_bad))
        logger.log_row(
            phase="preview",
            log_type="summary",
            status="ERROR",
            rows_loaded=rows_loaded,
            rows_pending=rows_pending,
            rows_recognized=0,
            rows_planned=0,
            rows_written=0,
            rows_skipped=rows_skipped,
            message=f"No recognized rows. bad_rows={len(df_bad)}",
            error_reason="no_recognized_rows",
        )
        bad_detail_rows = [{
            "entity_type": _norm_str(r.get("entity_type")),
            "owner_id": "",
            "field_key": _norm_str(r.get("field_key")),
            "error_reason": _norm_str(r.get("reason")),
            "message": f"sheet_row={r.get('sheet_row')} | gid_or_handle={r.get('gid_or_handle')} | action={r.get('action')} | reason={r.get('reason')}",
        } for r in df_bad.to_dict("records")]
        log_grouped_details(
            logger,
            phase="preview",
            status="SKIP",
            rows_loaded=rows_loaded,
            rows_pending=rows_pending,
            rows_recognized=0,
            rows_planned=0,
            rows_written=0,
            rows_skipped=rows_skipped,
            detail_rows=bad_detail_rows,
            max_per_reason=detail_max_per_reason,
        )
        logger.flush()
        return {
            "status": "no_recognized_rows",
            "summary": {"rows_loaded": rows_loaded, "rows_pending": rows_pending, "rows_recognized": 0, "rows_planned": 0, "rows_skipped": rows_skipped},
            "preview": [],
            "warnings": [{"type": "unrecognized_rows", "count": int(len(df_bad)), "examples": df_bad.head(preview_limit).to_dict("records")}],
            "meta": {"site_code": site_code, "job_name": job_name, "run_id": run_id},
        }

    print("[prepare 4/5] resolving Shopify owners ...", flush=True)
    df_ready = resolve_owner_ids(shopify, df_parsed)
    print(
        f"[prepare 4/5] owners resolved | unresolved="
        f"{int((df_ready['_skip_reason'] != '').sum())} | "
        f"elapsed={time.perf_counter() - phase_started_at:.1f}s",
        flush=True,
    )

    print("[prepare config] 正在读取 Cfg__Fields ...", flush=True)
    cfg_type_map = load_cfg_fields_map(ws_cfg_fields)
    print(f"[prepare config] 已读取 | typed_fields={len(cfg_type_map)}", flush=True)

    print("[prepare 5/5] building apply plans ...", flush=True)
    print("[plan metafields] 校验字段类型并生成计划 ...", flush=True)
    meta_plan = build_metafield_plan(
        df_ready=df_ready,
        cfg_type_map=cfg_type_map,
        reference_default_kind=reference_default_kind,
        type_override_by_field_key=type_override_by_field_key,
    )

    print(f"[plan metafields] 完成 | set={len(meta_plan['set_inputs'])} | invalid={len(meta_plan['invalid_rows'])}", flush=True)
    print("[plan core] 校验数值并查询 Variant 所属 Product / InventoryItem ...", flush=True)
    core_plan = build_core_plan(df_ready, shopify)
    print(f"[plan core] 完成 | inventory_items={len(core_plan['inventory_item_inputs'])} | "
          f"variants={len(core_plan['variant_inputs'])} | invalid={len(core_plan['invalid_rows'])}", flush=True)
    print("[plan media] 生成图片计划 ...", flush=True)
    media_plan = build_media_plan(df_ready, shopify)
    print(f"[plan media] 完成 | invalid={len(media_plan['invalid_rows'])}", flush=True)
    print(
        f"[prepare 5/5] plans built | metafield={len(meta_plan['set_inputs'])} | "
        f"product_core={len(core_plan['product_inputs'])} | "
        f"tag_delta={len(core_plan['tag_delta_rows'])} | "
        f"collection_core={len(core_plan['collection_inputs'])} | "
        f"page_seo={len(core_plan['page_seo_inputs'])} | "
        f"variant_core={len(core_plan['variant_inputs'])} | "
        f"inventory_items={len(core_plan['inventory_item_inputs'])} | "
        f"media={len(media_plan['product_rows']) + len(media_plan['variant_rows'])} | "
        f"elapsed={time.perf_counter() - phase_started_at:.1f}s",
        flush=True,
    )

    # ---------------------------------------------------------
    # Plan summary
    # ---------------------------------------------------------
    full_preview = meta_plan["preview_rows"] + core_plan["preview_rows"] + media_plan["preview_rows"]

    # rows_planned_ops = Shopify API write operation count.
    # rows_planned_rows = human input rows planned for write.
    # Example: one variant row for core.price + one row for core.compare_at_price
    # may collapse into one Shopify productVariantsBulkUpdate input.
    rows_planned_ops = (
        len(meta_plan["set_inputs"])
        + len(core_plan["product_inputs"])
        + len(core_plan["collection_inputs"])
        + len(core_plan["page_seo_inputs"])
        + len(core_plan["tag_delta_rows"])
        + len(core_plan["variant_inputs"])
        + len(core_plan["inventory_item_inputs"])
        + len(media_plan["product_rows"])
        + len(media_plan["variant_rows"])
    )
    rows_planned_rows = len(full_preview)

    # Keep old key compatible, but make rows_planned mean sheet/input rows,
    # not collapsed Shopify API operations.
    rows_planned = rows_planned_rows

    df_unresolvable = df_ready[df_ready["_skip_reason"] != ""].copy()

    bad_detail_rows = [{
        "entity_type": _norm_str(r.get("entity_type")),
        "owner_id": "",
        "field_key": _norm_str(r.get("field_key")),
        "error_reason": _norm_str(r.get("reason")),
        "message": (
            f"sheet_row={r.get('sheet_row')} | gid_or_handle={r.get('gid_or_handle')} | "
            f"action={r.get('action')} | desired_value={r.get('desired_value')} | reason={r.get('reason')}"
        ),
    } for r in df_bad.to_dict("records")]

    unresolvable_detail_rows = [{
        "entity_type": _norm_str(r.get("entity_type")),
        "owner_id": _norm_str(r.get("owner_id")),
        "field_key": _norm_str(r.get("field_key")),
        "error_reason": _norm_str(r.get("_skip_reason")),
        "message": (
            f"sheet_row={r.get('sheet_row')} | owner_ref={r.get('owner_ref')} | "
            f"action={r.get('action')} | desired_value={r.get('desired_value')} | "
            f"reason={r.get('_skip_reason')}"
        ),
    } for r in df_unresolvable.to_dict("records")]

    invalid_detail_rows = meta_plan["invalid_rows"] + core_plan["invalid_rows"] + media_plan["invalid_rows"]
    rows_skipped = len(df_bad) + len(df_unresolvable) + len(invalid_detail_rows)

    # preview_limit <= 0 means show all preview rows.
    if preview_limit and preview_limit > 0:
        preview = full_preview[:preview_limit]
    else:
        preview = full_preview

    warnings = []

    _warn_limit = preview_limit if preview_limit and preview_limit > 0 else 50

    if not df_bad.empty:
        warnings.append({
            "type": "unrecognized_rows",
            "count": int(len(df_bad)),
            "examples": df_bad.head(_warn_limit).to_dict("records"),
        })

    if not df_unresolvable.empty:
        warnings.append({
            "type": "unresolvable_rows",
            "count": int(len(df_unresolvable)),
            "examples": df_unresolvable.head(_warn_limit)[
                ["sheet_row", "entity_type", "owner_ref", "field_key", "action", "desired_value", "_skip_reason"]
            ].to_dict("records"),
        })

    if invalid_detail_rows:
        warnings.append({
            "type": "invalid_rows",
            "count": int(len(invalid_detail_rows)),
            "examples": invalid_detail_rows[:_warn_limit],
        })

    if rows_planned_ops != rows_planned_rows:
        warnings.append({
            "type": "planned_rows_collapsed_to_shopify_ops",
            "count": int(rows_planned_rows - rows_planned_ops),
            "message": (
                f"Input planned rows={rows_planned_rows}, Shopify write ops={rows_planned_ops}. "
                "This is expected when multiple core fields for the same owner are merged into one Shopify update."
            ),
        })

    print(f"[prepare summary] input_rows={rows_loaded} | pending={rows_pending} | "
          f"planned_rows={rows_planned_rows} | write_operations={rows_planned_ops} | "
          f"skipped={rows_skipped} | dry_run={dry_run} | confirmed={confirmed}", flush=True)
    for label, records in (("unrecognized", bad_detail_rows), ("owner", unresolvable_detail_rows),
                           ("invalid", invalid_detail_rows)):
        if records:
            print(f"[prepare {label}] count={len(records)} | 以下为前 5 条；返回 warnings 和运行日志按现有上限保留示例", flush=True)
            for record in records[:5]:
                print(f"  row={record.get('sheet_row', '?')} | field={record.get('field_key', '')} | "
                      f"reason={record.get('error_reason', '')} | {str(record.get('message', ''))[:350]}", flush=True)
    print("[prepare next] " + ("仅预览，不写 Shopify" if not confirmed or dry_run else
          "开始写入有效计划；无效行已排除，不会作为 CLEAR 执行"), flush=True)

    if not confirmed:
        logger.log_row(
            phase="preview",
            log_type="summary",
            status="NEEDS_CONFIRMATION",
            rows_loaded=rows_loaded,
            rows_pending=rows_pending,
            rows_recognized=rows_recognized,
            rows_planned=rows_planned,
            rows_written=0,
            rows_skipped=rows_skipped,
            message=(
                f"Preview generated | rows_loaded={rows_loaded} | rows_pending={rows_pending} | "
                f"rows_recognized={rows_recognized} | rows_planned_rows={rows_planned_rows} | "
                f"shopify_write_ops={rows_planned_ops} | rows_skipped={rows_skipped} | "
                f"runlog_url={runlog_sheet_url}"
            ),
            error_reason="",
        )
        log_grouped_details(
            logger,
            phase="preview",
            status="SKIP",
            rows_loaded=rows_loaded,
            rows_pending=rows_pending,
            rows_recognized=rows_recognized,
            rows_planned=rows_planned,
            rows_written=0,
            rows_skipped=rows_skipped,
            detail_rows=bad_detail_rows + unresolvable_detail_rows + invalid_detail_rows,
            max_per_reason=detail_max_per_reason,
        )
        logger.flush()
        return {
            "status": "needs_confirmation",
            "summary": {
                "rows_loaded": rows_loaded,
                "rows_pending": rows_pending,
                "rows_recognized": rows_recognized,
                "rows_planned": rows_planned,
                "rows_planned_rows": rows_planned_rows,
                "shopify_write_ops": rows_planned_ops,
                "rows_skipped": rows_skipped,
            },
            "preview": preview,
            "warnings": warnings,
            "meta": {
                "site_code": site_code,
                "job_name": job_name,
                "run_id": run_id,
                "edit_sheet_url": edit_sheet_url,
                "cfg_sheet_url": cfg_sheet_url,
                "runlog_sheet_url": runlog_sheet_url,
            },
        }

    if dry_run:
        logger.log_row(
            phase="apply",
            log_type="summary",
            status="SUCCESS",
            rows_loaded=rows_loaded,
            rows_pending=rows_pending,
            rows_recognized=rows_recognized,
            rows_planned=rows_planned,
            rows_written=0,
            rows_skipped=rows_skipped,
            message=(
                f"Confirmed but DRY_RUN=True. No Shopify write executed. | "
                f"rows_planned_rows={rows_planned_rows} | shopify_write_ops={rows_planned_ops} | "
                f"runlog_url={runlog_sheet_url}"
            ),
            error_reason="",
        )
        logger.flush()
        return {
            "status": "dry_run_confirmed_no_apply",
            "summary": {
                "rows_loaded": rows_loaded,
                "rows_pending": rows_pending,
                "rows_recognized": rows_recognized,
                "rows_planned": rows_planned,
                "rows_planned_rows": rows_planned_rows,
                "shopify_write_ops": rows_planned_ops,
                "rows_written": 0,
                "rows_skipped": rows_skipped,
            },
            "preview": preview,
            "warnings": warnings,
            "meta": {
                "site_code": site_code,
                "job_name": job_name,
                "run_id": run_id,
                "edit_sheet_url": edit_sheet_url,
                "cfg_sheet_url": cfg_sheet_url,
                "runlog_sheet_url": runlog_sheet_url,
            },
        }

    print("\n====================================")
    print("APPLY START")
    print("====================================")

    metafield_apply = apply_metafield_plan(
        client=shopify,
        set_inputs=meta_plan["set_inputs"],
        meta_rows=meta_plan["meta_rows"],
        set_batch_size=set_batch_size,
    )

    product_apply = apply_product_core_plan(
        client=shopify,
        product_inputs=core_plan["product_inputs"],
        product_meta_rows=core_plan["product_meta_rows"],
        tag_delta_rows=core_plan["tag_delta_rows"],
        set_batch_size=set_batch_size,
    )

    collection_apply = apply_collection_core_plan(
        client=shopify,
        collection_inputs=core_plan["collection_inputs"],
        collection_meta_rows=core_plan["collection_meta_rows"],
        set_batch_size=set_batch_size,
    )

    page_seo_apply = apply_metafield_plan(
        client=shopify,
        set_inputs=core_plan["page_seo_inputs"],
        meta_rows=core_plan["page_seo_meta_rows"],
        set_batch_size=set_batch_size,
    )

    inventory_item_apply = apply_inventory_item_plan(
        client=shopify,
        item_inputs=core_plan["inventory_item_inputs"],
        item_meta_rows=core_plan["inventory_item_meta_rows"],
        set_batch_size=set_batch_size,
    )

    variant_apply = apply_variant_core_plan(
        client=shopify,
        variant_inputs=core_plan["variant_inputs"],
        variant_meta_rows=core_plan["variant_meta_rows"],
        set_batch_size=set_batch_size,
    )

    media_apply = apply_media_plan(
        client=shopify,
        product_rows=media_plan["product_rows"],
        variant_rows=media_plan["variant_rows"],
        create_batch_size=media_create_batch_size,
        variant_batch_size=media_variant_batch_size,
        media_poll_attempts=media_poll_attempts,
        media_poll_interval=media_poll_interval,
        reorder_poll_attempts=media_reorder_poll_attempts,
        reorder_poll_interval=media_reorder_poll_interval,
        wait_for_reorder_job=media_wait_for_reorder_job,
        variant_assign_retry_attempts=media_variant_assign_retry_attempts,
        variant_assign_retry_interval=media_variant_assign_retry_interval,
        progress_every_products=media_progress_every_products,
        progress_every_batches=media_progress_every_batches,
    )

    print("====================================")
    print("APPLY END")
    print("====================================")
    
    rows_written = (
        metafield_apply["ok_count"]
        + product_apply["ok_count"]
        + collection_apply["ok_count"]
        + page_seo_apply["ok_count"]
        + inventory_item_apply["ok_count"]
        + variant_apply["ok_count"]
        + media_apply["ok_count"]
    )
    apply_fail_count = (
        metafield_apply["fail_count"]
        + product_apply["fail_count"]
        + collection_apply["fail_count"]
        + page_seo_apply["fail_count"]
        + inventory_item_apply["fail_count"]
        + variant_apply["fail_count"]
        + media_apply["fail_count"]
    )

    final_status = "SUCCESS"
    if (apply_fail_count > 0 or rows_skipped > 0) and rows_written > 0:
        final_status = "PARTIAL_SUCCESS"
    elif (apply_fail_count > 0 or rows_skipped > 0) and rows_written == 0:
        final_status = "ERROR"

    logger.log_row(
        phase="apply",
        log_type="summary",
        status=final_status,
        rows_loaded=rows_loaded,
        rows_pending=rows_pending,
        rows_recognized=rows_recognized,
        rows_planned=rows_planned,
        rows_written=rows_written,
        rows_skipped=rows_skipped,
        message=(
            f"Apply completed | rows_planned_rows={rows_planned_rows} | shopify_write_ops={rows_planned_ops} | "
            f"rows_written={rows_written} | rows_skipped={rows_skipped} | "
            f"apply_fail_count={apply_fail_count} | runlog_url={runlog_sheet_url}"
        ),
        error_reason="",
    )
    log_grouped_details(
        logger,
        phase="apply",
        status="FAIL",
        rows_loaded=rows_loaded,
        rows_pending=rows_pending,
        rows_recognized=rows_recognized,
        rows_planned=rows_planned,
        rows_written=rows_written,
        rows_skipped=rows_skipped,
        detail_rows=(
            bad_detail_rows
            + unresolvable_detail_rows
            + invalid_detail_rows
            + metafield_apply["detail_fail_rows"]
            + product_apply["detail_fail_rows"]
            + collection_apply["detail_fail_rows"]
            + page_seo_apply["detail_fail_rows"]
            + inventory_item_apply["detail_fail_rows"]
            + variant_apply["detail_fail_rows"]
            + media_apply["detail_fail_rows"]
        ),
        max_per_reason=detail_max_per_reason,
    )
    logger.flush()

    return {
        "status": (
            "applied"
            if final_status == "SUCCESS"
            else "partial_success"
            if final_status == "PARTIAL_SUCCESS"
            else "error"
        ),
        "summary": {
            "rows_loaded": rows_loaded,
            "rows_pending": rows_pending,
            "rows_recognized": rows_recognized,
            "rows_planned": rows_planned,
            "rows_planned_rows": rows_planned_rows,
            "shopify_write_ops": rows_planned_ops,
            "rows_written": rows_written,
            "rows_skipped": rows_skipped,
            "apply_fail_count": apply_fail_count,
        },
        "preview": preview,
        "warnings": warnings,
        "meta": {
            "site_code": site_code,
            "job_name": job_name,
            "run_id": run_id,
            "runlog_sheet_url": runlog_sheet_url,
            "runlog_tab_name": runlog_tab_name,
            "final_status": final_status,
        },
    }
