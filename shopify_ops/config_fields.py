# -*- coding: utf-8 -*-
"""
job_name: config_fields
module_path: shopify_ops/config_fields.py
module_import: shopify_ops.config_fields

Multi-site Console Core version.
Gold standard: PBS Cfg__Fields notebook logic.
Collection-view support: dynamic Collection core/derived field registry.
"""

from __future__ import annotations

import base64
import json
import random
import re
import sys
import time
import uuid
from dataclasses import dataclass
from datetime import datetime
from typing import Any, Dict, List, Optional, Tuple

import requests
import gspread
from google.oauth2.service_account import Credentials
from gspread.utils import rowcol_to_a1


EXPECTED_HEADERS = [
    "field_handle", "field_id", "display_name", "entity_type", "field_key",
    "expr", "field_type", "data_type", "source_type", "namespace", "key",
    "purpose_1", "purpose_2", "seq", "lookup_key", "join_key", "unit",
    "suffix_role", "concept_id", "group", "applies_big_type", "applies_sub_type", "notes",
]

BASE_MANAGED_COLS = [
    "display_name", "entity_type", "field_key", "expr", "field_type",
    "data_type", "source_type", "namespace", "key",
]

# These columns are managed only for fixed rows that explicitly provide them.
# This lets Media/File rows carry useful metadata without clearing manual
# metadata on unrelated existing rows.
OPTIONAL_MANAGED_COLS = ["unit", "group", "notes"]

# Backward-compatible name used by the sync logic and comments below.
ALLOWED_COLS = BASE_MANAGED_COLS + OPTIONAL_MANAGED_COLS

DEFAULT_MF_OWNER_TYPES = ["PRODUCT", "PRODUCTVARIANT", "COLLECTION", "PAGE", "ORDER", "CUSTOMER"]
DEFAULT_PAGE_SIZE = 250

MODULE_PATH = "shopify_ops.config_fields"
MODULE_VERSION = "2026-11-19-product-page-template-v1"
DEFAULT_JOB_NAME = "config_fields"
SCOPES = [
    "https://www.googleapis.com/auth/spreadsheets",
    "https://www.googleapis.com/auth/drive",
]

CORE_FIXED = [{'display_name': 'Collection GID',
  'entity_type': 'COLLECTION',
  'field_key': 'core.gid',
  'expr': 'collection.id',
  'field_type': 'RAW',
  'data_type': 'string',
  'source_type': 'CORE',
  'namespace': '',
  'key': ''},
 {'display_name': 'Collection Handle',
  'entity_type': 'COLLECTION',
  'field_key': 'core.handle',
  'expr': 'collection.handle',
  'field_type': 'RAW',
  'data_type': 'string',
  'source_type': 'CORE',
  'namespace': '',
  'key': ''},
 {'display_name': 'Collection Image',
  'entity_type': 'COLLECTION',
  'field_key': 'core.image_url',
  'expr': 'collection.image.url',
  'field_type': 'RAW',
  'data_type': 'string',
  'source_type': 'CORE',
  'namespace': '',
  'key': ''},
 {'display_name': 'Product Count',
  'entity_type': 'COLLECTION',
  'field_key': 'core.product_count',
  'expr': 'collection.productsCount.count',
  'field_type': 'RAW',
  'data_type': 'number',
  'source_type': 'CORE',
  'namespace': '',
  'key': ''},
 {'display_name': 'Collection ID (numeric)',
  'entity_type': 'COLLECTION',
  'field_key': 'core.legacy_id',
  'expr': 'collection.legacyResourceId',
  'field_type': 'RAW',
  'data_type': 'string',
  'source_type': 'CORE',
  'namespace': '',
  'key': ''},
 {'display_name': 'Collection Name',
  'entity_type': 'COLLECTION',
  'field_key': 'core.title',
  'expr': 'collection.title',
  'field_type': 'RAW',
  'data_type': 'string',
  'source_type': 'CORE',
  'namespace': '',
  'key': ''},
 {'display_name': 'Collection Description (HTML)',
  'entity_type': 'COLLECTION',
  'field_key': 'core.description_html',
  'expr': 'collection.descriptionHtml',
  'field_type': 'RAW',
  'data_type': 'string',
  'source_type': 'CORE',
  'namespace': '',
  'key': ''},
 {'display_name': 'Collection Description (text)',
  'entity_type': 'COLLECTION',
  'field_key': 'core.description',
  'expr': 'collection.description',
  'field_type': 'RAW',
  'data_type': 'string',
  'source_type': 'CORE',
  'namespace': '',
  'key': ''},
 {'display_name': 'Collection SEO Title',
  'entity_type': 'COLLECTION',
  'field_key': 'core.seo_title',
  'expr': 'collection.seo.title',
  'field_type': 'RAW',
  'data_type': 'string',
  'source_type': 'CORE',
  'namespace': '',
  'key': ''},
 {'display_name': 'Collection SEO Description',
  'entity_type': 'COLLECTION',
  'field_key': 'core.seo_description',
  'expr': 'collection.seo.description',
  'field_type': 'RAW',
  'data_type': 'string',
  'source_type': 'CORE',
  'namespace': '',
  'key': ''},
 {'display_name': 'Collection Theme Template',
  'entity_type': 'COLLECTION',
  'field_key': 'core.template_suffix',
  'expr': 'collection.templateSuffix',
  'field_type': 'RAW',
  'data_type': 'string',
  'source_type': 'CORE',
  'namespace': '',
  'key': ''},
 {'display_name': 'Collection Updated At',
  'entity_type': 'COLLECTION',
  'field_key': 'core.updated_at',
  'expr': 'collection.updatedAt',
  'field_type': 'RAW',
  'data_type': 'string',
  'source_type': 'CORE',
  'namespace': '',
  'key': ''},
 {'display_name': 'Collection Storefront URL',
  'entity_type': 'COLLECTION',
  'field_key': 'derived.storefront_url',
  'expr': '=IF(LEN({COLLECTION|core.handle}&"")=0,"","{STOREFRONT_COLLECTION_BASE_URL}"&{COLLECTION|core.handle})',
  'field_type': 'CALC',
  'data_type': 'string',
  'source_type': 'DERIVED',
  'namespace': '',
  'key': ''},
 {'display_name': 'Collection Admin URL',
  'entity_type': 'COLLECTION',
  'field_key': 'derived.admin_url',
  'expr': '=IF(LEN({COLLECTION|core.legacy_id}&"")=0,"","{ADMIN_COLLECTION_BASE_URL}"&{COLLECTION|core.legacy_id})',
  'field_type': 'CALC',
  'data_type': 'string',
  'source_type': 'DERIVED',
  'namespace': '',
  'key': ''},
 {'display_name': 'Collection Type',
  'entity_type': 'COLLECTION',
  'field_key': 'derived.collection_type',
  'expr': 'IF_NOT_NULL(collection.ruleSet,"SMART","MANUAL")',
  'field_type': 'CALC',
  'data_type': 'string',
  'source_type': 'DERIVED',
  'namespace': '',
  'key': ''},
 {'display_name': 'Collection Rule Logic',
  'entity_type': 'COLLECTION',
  'field_key': 'derived.rule_logic',
  'expr': 'IF(collection.ruleSet.appliedDisjunctively,"any","all")',
  'field_type': 'CALC',
  'data_type': 'string',
  'source_type': 'DERIVED',
  'namespace': '',
  'key': ''},
 {'display_name': 'Collection Rule 1',
  'entity_type': 'COLLECTION',
  'field_key': 'derived.rule_1',
  'expr': 'COLLECTION_RULE_TEXT(collection.ruleSet.rules[0])',
  'field_type': 'CALC',
  'data_type': 'string',
  'source_type': 'DERIVED',
  'namespace': '',
  'key': ''},
 {'display_name': 'Collection Rule 2',
  'entity_type': 'COLLECTION',
  'field_key': 'derived.rule_2',
  'expr': 'COLLECTION_RULE_TEXT(collection.ruleSet.rules[1])',
  'field_type': 'CALC',
  'data_type': 'string',
  'source_type': 'DERIVED',
  'namespace': '',
  'key': ''},
 {'display_name': 'Collection Rule 3',
  'entity_type': 'COLLECTION',
  'field_key': 'derived.rule_3',
  'expr': 'COLLECTION_RULE_TEXT(collection.ruleSet.rules[2])',
  'field_type': 'CALC',
  'data_type': 'string',
  'source_type': 'DERIVED',
  'namespace': '',
  'key': ''},
 {'display_name': 'Collection Rule 4',
  'entity_type': 'COLLECTION',
  'field_key': 'derived.rule_4',
  'expr': 'COLLECTION_RULE_TEXT(collection.ruleSet.rules[3])',
  'field_type': 'CALC',
  'data_type': 'string',
  'source_type': 'DERIVED',
  'namespace': '',
  'key': ''},
 {'display_name': 'Collection Rule 5',
  'entity_type': 'COLLECTION',
  'field_key': 'derived.rule_5',
  'expr': 'COLLECTION_RULE_TEXT(collection.ruleSet.rules[4])',
  'field_type': 'CALC',
  'data_type': 'string',
  'source_type': 'DERIVED',
  'namespace': '',
  'key': ''},
 {'display_name': 'Online Store Published',
  'entity_type': 'COLLECTION',
  'field_key': 'derived.online_store_published',
  'expr': 'collection.publishedOnPublication',
  'field_type': 'CALC',
  'data_type': 'boolean',
  'source_type': 'DERIVED',
  'namespace': '',
  'key': ''},
 {'display_name': 'Metaobject Entry Name',
  'entity_type': 'METAOBJECT_ENTRY',
  'field_key': 'core.display_name',
  'expr': 'metaobject.displayName',
  'field_type': 'RAW',
  'data_type': 'string',
  'source_type': 'CORE',
  'namespace': '',
  'key': ''},
 {'display_name': 'Metaobject Entry GID',
  'entity_type': 'METAOBJECT_ENTRY',
  'field_key': 'core.gid',
  'expr': 'metaobject.id',
  'field_type': 'RAW',
  'data_type': 'string',
  'source_type': 'CORE',
  'namespace': '',
  'key': ''},
 {'display_name': 'Metaobject Entry Handle',
  'entity_type': 'METAOBJECT_ENTRY',
  'field_key': 'core.handle',
  'expr': 'metaobject.handle',
  'field_type': 'RAW',
  'data_type': 'string',
  'source_type': 'CORE',
  'namespace': '',
  'key': ''},
 {'display_name': 'Metaobject Entry ID (numeric)',
  'entity_type': 'METAOBJECT_ENTRY',
  'field_key': 'core.metaobject.id_numeric',
  'expr': 'GID_NUM({METAOBJECT_ENTRY|core.gid})',
  'field_type': 'CALC',
  'data_type': 'number',
  'source_type': 'CORE',
  'namespace': '',
  'key': ''},
 {'display_name': 'Metaobject Type',
  'entity_type': 'METAOBJECT_ENTRY',
  'field_key': 'core.type',
  'expr': 'metaobject.type',
  'field_type': 'RAW',
  'data_type': 'string',
  'source_type': 'CORE',
  'namespace': '',
  'key': ''},
 {'display_name': 'Page GID',
  'entity_type': 'PAGE',
  'field_key': 'core.gid',
  'expr': 'page.id',
  'field_type': 'RAW',
  'data_type': 'string',
  'source_type': 'CORE',
  'namespace': '',
  'key': ''},
 {'display_name': 'Page Handle',
  'entity_type': 'PAGE',
  'field_key': 'core.handle',
  'expr': 'page.handle',
  'field_type': 'RAW',
  'data_type': 'string',
  'source_type': 'CORE',
  'namespace': '',
  'key': ''},
 {'display_name': 'Page ID (numeric)',
  'entity_type': 'PAGE',
  'field_key': 'core.page.id_numeric',
  'expr': 'GID_NUM({PAGE|core.gid})',
  'field_type': 'CALC',
  'data_type': 'number',
  'source_type': 'CORE',
  'namespace': '',
  'key': ''},
 {'display_name': 'Page Theme Template', 'entity_type': 'PAGE', 'field_key': 'core.template_suffix', 'expr': 'page.templateSuffix', 'field_type': 'RAW', 'data_type': 'string', 'source_type': 'CORE', 'namespace': '', 'key': ''},
 {'display_name': 'Page Name',
  'entity_type': 'PAGE',
  'field_key': 'core.title',
  'expr': 'page.title',
  'field_type': 'RAW',
  'data_type': 'string',
  'source_type': 'CORE',
  'namespace': '',
  'key': ''},
 {'display_name': 'Page Body (HTML)',
  'entity_type': 'PAGE',
  'field_key': 'core.body_html',
  'expr': 'page.body',
  'field_type': 'RAW',
  'data_type': 'string',
  'source_type': 'CORE',
  'namespace': '',
  'key': ''},
 {'display_name': 'Page SEO Title',
  'entity_type': 'PAGE',
  'field_key': 'core.seo_title',
  'expr': 'MF_VALUE("global","title_tag")',
  'field_type': 'RAW',
  'data_type': 'string',
  'source_type': 'CORE',
  'namespace': '',
  'key': ''},
 {'display_name': 'Page SEO Description',
  'entity_type': 'PAGE',
  'field_key': 'core.seo_description',
  'expr': 'MF_VALUE("global","description_tag")',
  'field_type': 'RAW',
  'data_type': 'string',
  'source_type': 'CORE',
  'namespace': '',
  'key': ''},
 {'display_name': 'Created At',
  'entity_type': 'PRODUCT',
  'field_key': 'core.created_at',
  'expr': 'product.createdAt',
  'field_type': 'RAW',
  'data_type': 'string',
  'source_type': 'CORE',
  'namespace': '',
  'key': ''},
 {'display_name': 'Product GID',
  'entity_type': 'PRODUCT',
  'field_key': 'core.gid',
  'expr': 'product.id',
  'field_type': 'RAW',
  'data_type': 'string',
  'source_type': 'CORE',
  'namespace': '',
  'key': ''},
 {'display_name': 'Product Handle',
  'entity_type': 'PRODUCT',
  'field_key': 'core.handle',
  'expr': 'product.handle',
  'field_type': 'RAW',
  'data_type': 'string',
  'source_type': 'CORE',
  'namespace': '',
  'key': ''},
 {'display_name': 'Product ID (numeric)',
  'entity_type': 'PRODUCT',
  'field_key': 'core.legacy_id',
  'expr': 'product.legacyResourceId',
  'field_type': 'RAW',
  'data_type': 'string',
  'source_type': 'CORE',
  'namespace': '',
  'key': ''},
 {'display_name': 'Product Type',
  'entity_type': 'PRODUCT',
  'field_key': 'core.product_type',
  'expr': 'product.productType',
  'field_type': 'RAW',
  'data_type': 'string',
  'source_type': 'CORE',
  'namespace': '',
  'key': ''},
 {'display_name': 'Product Vendor',
  'entity_type': 'PRODUCT',
  'field_key': 'core.vendor',
  'expr': 'product.vendor',
  'field_type': 'RAW',
  'data_type': 'string',
  'source_type': 'CORE',
  'namespace': '',
  'key': ''},
 {'display_name': 'Product Description (HTML)',
  'entity_type': 'PRODUCT',
  'field_key': 'core.description_html',
  'expr': 'product.descriptionHtml',
  'field_type': 'RAW',
  'data_type': 'string',
  'source_type': 'CORE',
  'namespace': '',
  'key': ''},
 {'display_name': 'Product Description (text)',
  'entity_type': 'PRODUCT',
  'field_key': 'core.description',
  'expr': 'product.description',
  'field_type': 'RAW',
  'data_type': 'string',
  'source_type': 'CORE',
  'namespace': '',
  'key': ''},
 {'display_name': 'Product SEO Title',
  'entity_type': 'PRODUCT',
  'field_key': 'core.seo_title',
  'expr': 'product.seo.title',
  'field_type': 'RAW',
  'data_type': 'string',
  'source_type': 'CORE',
  'namespace': '',
  'key': ''},
 {'display_name': 'Product SEO Description',
  'entity_type': 'PRODUCT',
  'field_key': 'core.seo_description',
  'expr': 'product.seo.description',
  'field_type': 'RAW',
  'data_type': 'string',
  'source_type': 'CORE',
  'namespace': '',
  'key': ''},
 {'display_name': 'Weight',
  'entity_type': 'VARIANT',
  'field_key': 'core.weight',
  'expr': 'variant.weight',
  'field_type': 'RAW',
  'data_type': 'number',
  'source_type': 'CORE',
  'namespace': '',
  'key': ''},
 {'display_name': 'Weight Unit',
  'entity_type': 'VARIANT',
  'field_key': 'core.weight_unit',
  'expr': 'variant.weightUnit',
  'field_type': 'RAW',
  'data_type': 'string',
  'source_type': 'CORE',
  'namespace': '',
  'key': ''},
 {'display_name': 'P_Admin URL',
  'entity_type': 'PRODUCT',
  'field_key': 'core.product.admin_url',
  'expr': '=IF(LEN({PRODUCT|core.legacy_id}&"")=0,"","{ADMIN_PRODUCT_BASE_URL}"&{PRODUCT|core.legacy_id})',
  'field_type': 'CALC',
  'data_type': 'string',
  'source_type': 'CORE',
  'namespace': '',
  'key': ''},
 {'display_name': 'Image',
  'entity_type': 'PRODUCT',
  'field_key': 'core.product.image_preview',
  'expr': '=IF(LEN({Product Image}&"")=0,"",IMAGE({Product Image}))',
  'field_type': 'CALC',
  'data_type': 'string',
  'source_type': 'CORE',
  'namespace': '',
  'key': ''},
 {'display_name': 'Product Image',
  'entity_type': 'PRODUCT',
  'field_key': 'core.product.image_url',
  'expr': 'product.media[0].preview.image.url',
  'field_type': 'RAW',
  'data_type': 'string',
  'source_type': 'CORE',
  'namespace': '',
  'key': ''},
               {'display_name': 'Product Images URLs',
  'entity_type': 'PRODUCT',
  'field_key': 'core.product.images_urls',
  'expr': 'product.media.nodes[].preview.image.url',
  'field_type': 'RAW',
  'data_type': 'list.string',
  'source_type': 'CORE',
  'namespace': '',
  'key': ''},
 {'display_name': 'Product Images JSON',
  'entity_type': 'PRODUCT',
  'field_key': 'core.product.images_json',
  'expr': 'product.media.nodes[].preview.image.url',
  'field_type': 'RAW',
  'data_type': 'list.json',
  'source_type': 'CORE',
  'namespace': '',
  'key': ''},
 {'display_name': 'Variant Product Images URLs',
  'entity_type': 'VARIANT',
  'field_key': 'core.variant.product_images_urls',
  'expr': 'variant.product.media.nodes[].preview.image.url',
  'field_type': 'RAW',
  'data_type': 'list.string',
  'source_type': 'CORE',
  'namespace': '',
  'key': ''},
 {'display_name': 'Variant Product Images JSON',
  'entity_type': 'VARIANT',
  'field_key': 'core.variant.product_images_json',
  'expr': 'variant.product.media.nodes[].preview.image.url',
  'field_type': 'RAW',
  'data_type': 'list.json',
  'source_type': 'CORE',
  'namespace': '',
  'key': ''},
 {'display_name': 'Product Options (JSON)',
  'entity_type': 'PRODUCT',
  'field_key': 'core.product.options_json',
  'expr': 'JSON({PRODUCT|raw.product.options})',
  'field_type': 'CALC',
  'data_type': 'string',
  'source_type': 'CORE',
  'namespace': '',
  'key': ''},
 {'display_name': 'Storefront URL',
  'entity_type': 'PRODUCT',
  'field_key': 'core.product.storefront_url',
  'expr': '=IF(LEN({PRODUCT|core.handle}&"")=0,"","{STOREFRONT_PRODUCT_BASE_URL}"&{PRODUCT|core.handle})',
  'field_type': 'CALC',
  'data_type': 'string',
  'source_type': 'CORE',
  'namespace': '',
  'key': ''},
 {'display_name': 'Product Status',
  'entity_type': 'PRODUCT',
  'field_key': 'core.status',
  'expr': 'product.status',
  'field_type': 'RAW',
  'data_type': 'string',
  'source_type': 'CORE',
  'namespace': '',
  'key': ''},
 {'display_name': 'Synced At',
  'entity_type': 'PRODUCT',
  'field_key': 'core.synced_at',
  'expr': '',
  'field_type': 'CALC',
  'data_type': 'string',
  'source_type': 'CORE',
  'namespace': '',
  'key': ''},
 {'display_name': 'Tags',
  'entity_type': 'PRODUCT',
  'field_key': 'core.tags',
  'expr': 'product.tags',
  'field_type': 'RAW',
  'data_type': 'list.string',
  'source_type': 'CORE',
  'namespace': '',
  'key': ''},
 {'display_name': 'Product Theme Template', 'entity_type': 'PRODUCT', 'field_key': 'core.template_suffix', 'expr': 'product.templateSuffix', 'field_type': 'RAW', 'data_type': 'string', 'source_type': 'CORE', 'namespace': '', 'key': ''},
 {'display_name': 'Product Title',
  'entity_type': 'PRODUCT',
  'field_key': 'core.title',
  'expr': 'product.title',
  'field_type': 'RAW',
  'data_type': 'string',
  'source_type': 'CORE',
  'namespace': '',
  'key': ''},
 {'display_name': 'Updated At',
  'entity_type': 'PRODUCT',
  'field_key': 'core.updated_at',
  'expr': 'product.updatedAt',
  'field_type': 'RAW',
  'data_type': 'string',
  'source_type': 'CORE',
  'namespace': '',
  'key': ''},
 {'display_name': '(raw) Product featured image url',
  'entity_type': 'PRODUCT',
  'field_key': 'raw.product.featured_image_url',
  'expr': 'product.featuredImage.url',
  'field_type': 'RAW',
  'data_type': 'string',
  'source_type': 'CORE',
  'namespace': '',
  'key': ''},
 {'display_name': '(raw) Product media(0) preview url',
  'entity_type': 'PRODUCT',
  'field_key': 'raw.product.media0_preview_url',
  'expr': 'product.media.nodes[0].preview.image.url',
  'field_type': 'RAW',
  'data_type': 'string',
  'source_type': 'CORE',
  'namespace': '',
  'key': ''},
 {'display_name': '(raw) Product.options',
  'entity_type': 'PRODUCT',
  'field_key': 'raw.product.options',
  'expr': 'product.options',
  'field_type': 'RAW',
  'data_type': 'string',
  'source_type': 'CORE',
  'namespace': '',
  'key': ''},
 {'display_name': 'Compare At Price',
  'entity_type': 'VARIANT',
  'field_key': 'core.compare_at_price',
  'expr': 'variant.compareAtPrice',
  'field_type': 'RAW',
  'data_type': 'number',
  'source_type': 'CORE',
  'namespace': '',
  'key': ''},
 {'display_name': 'Variant Title',
  'entity_type': 'VARIANT',
  'field_key': 'core.title',
  'expr': 'variant.title',
  'field_type': 'RAW',
  'data_type': 'string',
  'source_type': 'CORE',
  'namespace': '',
  'key': ''},
 {'display_name': 'Barcode',
  'entity_type': 'VARIANT',
  'field_key': 'core.barcode',
  'expr': 'variant.barcode',
  'field_type': 'RAW',
  'data_type': 'string',
  'source_type': 'CORE',
  'namespace': '',
  'key': ''},
 {'display_name': 'Available For Sale',
  'entity_type': 'VARIANT',
  'field_key': 'core.available_for_sale',
  'expr': 'variant.availableForSale',
  'field_type': 'RAW',
  'data_type': 'boolean',
  'source_type': 'CORE',
  'namespace': '',
  'key': ''},
 {'display_name': 'Inventory Policy',
  'entity_type': 'VARIANT',
  'field_key': 'core.inventory_policy',
  'expr': 'variant.inventoryPolicy',
  'field_type': 'RAW',
  'data_type': 'string',
  'source_type': 'CORE',
  'namespace': '',
  'key': ''},
 {'display_name': 'Inventory Quantity',
  'entity_type': 'VARIANT',
  'field_key': 'core.inventory_quantity',
  'expr': 'variant.inventoryQuantity',
  'field_type': 'RAW',
  'data_type': 'number',
  'source_type': 'CORE',
  'namespace': '',
  'key': ''},
 {'display_name': 'Sellable Online Quantity',
  'entity_type': 'VARIANT',
  'field_key': 'core.sellable_online_quantity',
  'expr': 'variant.sellableOnlineQuantity',
  'field_type': 'RAW',
  'data_type': 'number',
  'source_type': 'CORE',
  'namespace': '',
  'key': ''},
 {'display_name': 'Variant Name',
  'entity_type': 'VARIANT',
  'field_key': 'core.display_name',
  'expr': 'variant.displayName',
  'field_type': 'RAW',
  'data_type': 'string',
  'source_type': 'CORE',
  'namespace': '',
  'key': ''},
 {'display_name': 'Variant GID',
  'entity_type': 'VARIANT',
  'field_key': 'core.gid',
  'expr': 'variant.id',
  'field_type': 'RAW',
  'data_type': 'string',
  'source_type': 'CORE',
  'namespace': '',
  'key': ''},
 {'display_name': 'Variant ID (numeric)',
  'entity_type': 'VARIANT',
  'field_key': 'core.legacy_id',
  'expr': 'variant.legacyResourceId',
  'field_type': 'RAW',
  'data_type': 'string',
  'source_type': 'CORE',
  'namespace': '',
  'key': ''},
 {'display_name': 'Item_ID',
  'entity_type': 'VARIANT',
  'field_key': 'core.item_id',
  'expr': '="shopify_us_"&{PRODUCT|core.legacy_id}&"_"&{VARIANT|core.legacy_id}',
  'field_type': 'CALC',
  'data_type': 'string',
  'source_type': 'CORE',
  'namespace': '',
  'key': ''},
 {'display_name': 'Price',
  'entity_type': 'VARIANT',
  'field_key': 'core.price',
  'expr': 'variant.price',
  'field_type': 'RAW',
  'data_type': 'number',
  'source_type': 'CORE',
  'namespace': '',
  'key': ''},
 {'display_name': 'Product GID (parent)',
  'entity_type': 'VARIANT',
  'field_key': 'core.product_gid',
  'expr': 'variant.product.id',
  'field_type': 'RAW',
  'data_type': 'string',
  'source_type': 'CORE',
  'namespace': '',
  'key': ''},
 {'display_name': 'Product Handle (parent)',
  'entity_type': 'VARIANT',
  'field_key': 'core.product_handle',
  'expr': 'variant.product.handle',
  'field_type': 'RAW',
  'data_type': 'string',
  'source_type': 'CORE',
  'namespace': '',
  'key': ''},
 {'display_name': 'SKU',
  'entity_type': 'VARIANT',
  'field_key': 'core.sku',
  'expr': 'variant.sku',
  'field_type': 'RAW',
  'data_type': 'string',
  'source_type': 'CORE',
  'namespace': '',
  'key': ''},
 {'display_name': 'V_Admin URL',
  'entity_type': 'VARIANT',
  'field_key': 'core.variant.admin_url',
  'expr': '=IF(LEN({VARIANT|core.legacy_id}&"")=0,"","{ADMIN_PRODUCT_BASE_URL}"&{PRODUCT|core.legacy_id}&"/variants/"&{VARIANT|core.legacy_id})',
  'field_type': 'CALC',
  'data_type': 'string',
  'source_type': 'CORE',
  'namespace': '',
  'key': ''},
 {'display_name': 'Variant Image',
  'entity_type': 'VARIANT',
  'field_key': 'core.variant.image_url',
  'expr': 'COALESCE({VARIANT|raw.variant.image_url},{PRODUCT|core.product.image_url})',
  'field_type': 'CALC',
  'data_type': 'string',
  'source_type': 'CORE',
  'namespace': '',
  'key': ''},
 {'display_name': 'Option1 Name',
  'entity_type': 'VARIANT',
  'field_key': 'core.variant.option1_name',
  'expr': 'GET({VARIANT|raw.variant.selected_options},1).name',
  'field_type': 'CALC',
  'data_type': 'string',
  'source_type': 'CORE',
  'namespace': '',
  'key': ''},
 {'display_name': 'Option1 Value',
  'entity_type': 'VARIANT',
  'field_key': 'core.variant.option1_value',
  'expr': 'GET({VARIANT|raw.variant.selected_options},1).value',
  'field_type': 'CALC',
  'data_type': 'string',
  'source_type': 'CORE',
  'namespace': '',
  'key': ''},
 {'display_name': 'Option2 Name',
  'entity_type': 'VARIANT',
  'field_key': 'core.variant.option2_name',
  'expr': 'GET({VARIANT|raw.variant.selected_options},2).name',
  'field_type': 'CALC',
  'data_type': 'string',
  'source_type': 'CORE',
  'namespace': '',
  'key': ''},
 {'display_name': 'Option2 Value',
  'entity_type': 'VARIANT',
  'field_key': 'core.variant.option2_value',
  'expr': 'GET({VARIANT|raw.variant.selected_options},2).value',
  'field_type': 'CALC',
  'data_type': 'string',
  'source_type': 'CORE',
  'namespace': '',
  'key': ''},
 {'display_name': 'Option3 Name',
  'entity_type': 'VARIANT',
  'field_key': 'core.variant.option3_name',
  'expr': 'GET({VARIANT|raw.variant.selected_options},3).name',
  'field_type': 'CALC',
  'data_type': 'string',
  'source_type': 'CORE',
  'namespace': '',
  'key': ''},
 {'display_name': 'Option3 Value',
  'entity_type': 'VARIANT',
  'field_key': 'core.variant.option3_value',
  'expr': 'GET({VARIANT|raw.variant.selected_options},3).value',
  'field_type': 'CALC',
  'data_type': 'string',
  'source_type': 'CORE',
  'namespace': '',
  'key': ''},
 {'display_name': 'Selected Options (JSON)',
  'entity_type': 'VARIANT',
  'field_key': 'core.variant.selected_options_json',
  'expr': 'JSON({VARIANT|raw.variant.selected_options})',
  'field_type': 'CALC',
  'data_type': 'string',
  'source_type': 'CORE',
  'namespace': '',
  'key': ''},
 {'display_name': 'Storefront URL',
  'entity_type': 'VARIANT',
  'field_key': 'core.variant.storefront_url',
  'expr': '=IF(LEN({PRODUCT|core.handle}&"")=0,"","{STOREFRONT_PRODUCT_BASE_URL}"&{PRODUCT|core.handle})',
  'field_type': 'CALC',
  'data_type': 'string',
  'source_type': 'CORE',
  'namespace': '',
  'key': ''},
 {'display_name': '(raw) Variant image url',
  'entity_type': 'VARIANT',
  'field_key': 'raw.variant.image_url',
  'expr': 'variant.image.url',
  'field_type': 'RAW',
  'data_type': 'string',
  'source_type': 'CORE',
  'namespace': '',
  'key': ''},
 {'display_name': '(raw) Variant media(0) preview url',
  'entity_type': 'VARIANT',
  'field_key': 'raw.variant.media0_preview_url',
  'expr': 'variant.media.nodes[0].preview.image.url',
  'field_type': 'RAW',
  'data_type': 'string',
  'source_type': 'CORE',
  'namespace': '',
  'key': ''},
 {'display_name': '(raw) SelectedOptions',
  'entity_type': 'VARIANT',
  'field_key': 'raw.variant.selected_options',
  'expr': 'variant.selectedOptions',
  'field_type': 'RAW',
  'data_type': 'list.json',
  'source_type': 'CORE',
  'namespace': '',
  'key': ''},
 {'display_name': 'Final Price-V',
  'entity_type': 'VARIANT',
  'field_key': 'core.final_price',
  'expr': '=IF(LEN({VARIANT|v_mf.custom.sku_unit_price_v}&"")=0,"",IFERROR(ROUND(VALUE({VARIANT|v_mf.custom.sku_unit_price_v})*IF(LEN({VARIANT|v_mf.custom.settlement_quantity}&"")=0,1,VALUE({VARIANT|v_mf.custom.settlement_quantity}))*IF(LEN({VARIANT|v_mf.custom.multiplier}&"")=0,1,VALUE({VARIANT|v_mf.custom.multiplier})),2),""))',
  'field_type': 'CALC',
  'data_type': 'string',
  'source_type': 'CORE',
  'namespace': '',
  'key': ''},
 {'display_name': 'Customer GID',
  'entity_type': 'CUSTOMER',
  'field_key': 'core.gid',
  'expr': 'customer.id',
  'field_type': 'RAW',
  'data_type': 'string',
  'source_type': 'CORE',
  'namespace': '',
  'key': ''},
 {'display_name': 'Customer ID (numeric)',
  'entity_type': 'CUSTOMER',
  'field_key': 'core.legacy_id',
  'expr': 'customer.legacyResourceId',
  'field_type': 'RAW',
  'data_type': 'string',
  'source_type': 'CORE',
  'namespace': '',
  'key': ''},
 {'display_name': 'Customer Display Name',
  'entity_type': 'CUSTOMER',
  'field_key': 'core.display_name',
  'expr': 'customer.displayName',
  'field_type': 'RAW',
  'data_type': 'string',
  'source_type': 'CORE',
  'namespace': '',
  'key': ''},
 {'display_name': 'Customer First Name',
  'entity_type': 'CUSTOMER',
  'field_key': 'core.first_name',
  'expr': 'customer.firstName',
  'field_type': 'RAW',
  'data_type': 'string',
  'source_type': 'CORE',
  'namespace': '',
  'key': ''},
 {'display_name': 'Customer Last Name',
  'entity_type': 'CUSTOMER',
  'field_key': 'core.last_name',
  'expr': 'customer.lastName',
  'field_type': 'RAW',
  'data_type': 'string',
  'source_type': 'CORE',
  'namespace': '',
  'key': ''},
 {'display_name': 'Customer Email',
  'entity_type': 'CUSTOMER',
  'field_key': 'core.email',
  'expr': 'customer.defaultEmailAddress.emailAddress',
  'field_type': 'RAW',
  'data_type': 'string',
  'source_type': 'CORE',
  'namespace': '',
  'key': ''},
 {'display_name': 'Customer Phone',
  'entity_type': 'CUSTOMER',
  'field_key': 'core.phone',
  'expr': 'customer.defaultPhoneNumber.phoneNumber',
  'field_type': 'RAW',
  'data_type': 'string',
  'source_type': 'CORE',
  'namespace': '',
  'key': ''},
 {'display_name': 'Customer Tags',
  'entity_type': 'CUSTOMER',
  'field_key': 'core.tags',
  'expr': 'customer.tags',
  'field_type': 'RAW',
  'data_type': 'list.string',
  'source_type': 'CORE',
  'namespace': '',
  'key': ''},
 {'display_name': 'Customer Note',
  'entity_type': 'CUSTOMER',
  'field_key': 'core.note',
  'expr': 'customer.note',
  'field_type': 'RAW',
  'data_type': 'string',
  'source_type': 'CORE',
  'namespace': '',
  'key': ''},
 {'display_name': 'Amount Spent',
  'entity_type': 'CUSTOMER',
  'field_key': 'core.amount_spent',
  'expr': 'customer.amountSpent.amount',
  'field_type': 'RAW',
  'data_type': 'number',
  'source_type': 'CORE',
  'namespace': '',
  'key': ''},
 {'display_name': 'Amount Spent Currency',
  'entity_type': 'CUSTOMER',
  'field_key': 'core.amount_spent_currency',
  'expr': 'customer.amountSpent.currencyCode',
  'field_type': 'RAW',
  'data_type': 'string',
  'source_type': 'CORE',
  'namespace': '',
  'key': ''},
 {'display_name': 'Orders Count',
  'entity_type': 'CUSTOMER',
  'field_key': 'core.orders_count',
  'expr': 'customer.numberOfOrders',
  'field_type': 'RAW',
  'data_type': 'number',
  'source_type': 'CORE',
  'namespace': '',
  'key': ''},
 {'display_name': 'Customer Since',
  'entity_type': 'CUSTOMER',
  'field_key': 'core.lifetime_duration',
  'expr': 'customer.lifetimeDuration',
  'field_type': 'RAW',
  'data_type': 'string',
  'source_type': 'CORE',
  'namespace': '',
  'key': ''},
 {'display_name': 'Customer Created At',
  'entity_type': 'CUSTOMER',
  'field_key': 'core.created_at',
  'expr': 'customer.createdAt',
  'field_type': 'RAW',
  'data_type': 'string',
  'source_type': 'CORE',
  'namespace': '',
  'key': ''},
 {'display_name': 'Customer Updated At',
  'entity_type': 'CUSTOMER',
  'field_key': 'core.updated_at',
  'expr': 'customer.updatedAt',
  'field_type': 'RAW',
  'data_type': 'string',
  'source_type': 'CORE',
  'namespace': '',
  'key': ''},
 {'display_name': 'Customer State',
  'entity_type': 'CUSTOMER',
  'field_key': 'core.state',
  'expr': 'customer.state',
  'field_type': 'RAW',
  'data_type': 'string',
  'source_type': 'CORE',
  'namespace': '',
  'key': ''},
 {'display_name': 'Verified Email',
  'entity_type': 'CUSTOMER',
  'field_key': 'core.verified_email',
  'expr': 'customer.verifiedEmail',
  'field_type': 'RAW',
  'data_type': 'boolean',
  'source_type': 'CORE',
  'namespace': '',
  'key': ''},
 {'display_name': 'Email Marketing State',
  'entity_type': 'CUSTOMER',
  'field_key': 'core.email_marketing_state',
  'expr': 'customer.defaultEmailAddress.marketingState',
  'field_type': 'RAW',
  'data_type': 'string',
  'source_type': 'CORE',
  'namespace': '',
  'key': ''},
 {'display_name': 'SMS Marketing State',
  'entity_type': 'CUSTOMER',
  'field_key': 'core.sms_marketing_state',
  'expr': 'customer.defaultPhoneNumber.marketingState',
  'field_type': 'RAW',
  'data_type': 'string',
  'source_type': 'CORE',
  'namespace': '',
  'key': ''},
 {'display_name': 'Default Address GID',
  'entity_type': 'CUSTOMER',
  'field_key': 'core.default_address_gid',
  'expr': 'customer.defaultAddress.id',
  'field_type': 'RAW',
  'data_type': 'string',
  'source_type': 'CORE',
  'namespace': '',
  'key': ''},
 {'display_name': 'Default Address Name',
  'entity_type': 'CUSTOMER',
  'field_key': 'core.default_address_name',
  'expr': 'customer.defaultAddress.name',
  'field_type': 'RAW',
  'data_type': 'string',
  'source_type': 'CORE',
  'namespace': '',
  'key': ''},
 {'display_name': 'Default Address First Name',
  'entity_type': 'CUSTOMER',
  'field_key': 'core.default_address_first_name',
  'expr': 'customer.defaultAddress.firstName',
  'field_type': 'RAW',
  'data_type': 'string',
  'source_type': 'CORE',
  'namespace': '',
  'key': ''},
 {'display_name': 'Default Address Last Name',
  'entity_type': 'CUSTOMER',
  'field_key': 'core.default_address_last_name',
  'expr': 'customer.defaultAddress.lastName',
  'field_type': 'RAW',
  'data_type': 'string',
  'source_type': 'CORE',
  'namespace': '',
  'key': ''},
 {'display_name': 'Default Address Company',
  'entity_type': 'CUSTOMER',
  'field_key': 'core.default_address_company',
  'expr': 'customer.defaultAddress.company',
  'field_type': 'RAW',
  'data_type': 'string',
  'source_type': 'CORE',
  'namespace': '',
  'key': ''},
 {'display_name': 'Default Address Line 1',
  'entity_type': 'CUSTOMER',
  'field_key': 'core.default_address_line1',
  'expr': 'customer.defaultAddress.address1',
  'field_type': 'RAW',
  'data_type': 'string',
  'source_type': 'CORE',
  'namespace': '',
  'key': ''},
 {'display_name': 'Default Address Line 2',
  'entity_type': 'CUSTOMER',
  'field_key': 'core.default_address_line2',
  'expr': 'customer.defaultAddress.address2',
  'field_type': 'RAW',
  'data_type': 'string',
  'source_type': 'CORE',
  'namespace': '',
  'key': ''},
 {'display_name': 'Default Address City',
  'entity_type': 'CUSTOMER',
  'field_key': 'core.default_address_city',
  'expr': 'customer.defaultAddress.city',
  'field_type': 'RAW',
  'data_type': 'string',
  'source_type': 'CORE',
  'namespace': '',
  'key': ''},
 {'display_name': 'Default Address Province',
  'entity_type': 'CUSTOMER',
  'field_key': 'core.default_address_province',
  'expr': 'customer.defaultAddress.province',
  'field_type': 'RAW',
  'data_type': 'string',
  'source_type': 'CORE',
  'namespace': '',
  'key': ''},
 {'display_name': 'Default Address Province Code',
  'entity_type': 'CUSTOMER',
  'field_key': 'core.default_address_province_code',
  'expr': 'customer.defaultAddress.provinceCode',
  'field_type': 'RAW',
  'data_type': 'string',
  'source_type': 'CORE',
  'namespace': '',
  'key': ''},
 {'display_name': 'Default Address ZIP',
  'entity_type': 'CUSTOMER',
  'field_key': 'core.default_address_zip',
  'expr': 'customer.defaultAddress.zip',
  'field_type': 'RAW',
  'data_type': 'string',
  'source_type': 'CORE',
  'namespace': '',
  'key': ''},
 {'display_name': 'Default Address Country',
  'entity_type': 'CUSTOMER',
  'field_key': 'core.default_address_country',
  'expr': 'customer.defaultAddress.country',
  'field_type': 'RAW',
  'data_type': 'string',
  'source_type': 'CORE',
  'namespace': '',
  'key': ''},
 {'display_name': 'Default Address Country Code',
  'entity_type': 'CUSTOMER',
  'field_key': 'core.default_address_country_code',
  'expr': 'customer.defaultAddress.countryCodeV2',
  'field_type': 'RAW',
  'data_type': 'string',
  'source_type': 'CORE',
  'namespace': '',
  'key': ''},
 {'display_name': 'Default Address Phone',
  'entity_type': 'CUSTOMER',
  'field_key': 'core.default_address_phone',
  'expr': 'customer.defaultAddress.phone',
  'field_type': 'RAW',
  'data_type': 'string',
  'source_type': 'CORE',
  'namespace': '',
  'key': ''},
 {'display_name': 'Order GID',
  'entity_type': 'ORDER',
  'field_key': 'core.gid',
  'expr': 'order.id',
  'field_type': 'RAW',
  'data_type': 'string',
  'source_type': 'CORE',
  'namespace': '',
  'key': ''},
 {'display_name': 'Order ID (numeric)',
  'entity_type': 'ORDER',
  'field_key': 'core.legacy_id',
  'expr': 'order.legacyResourceId',
  'field_type': 'RAW',
  'data_type': 'string',
  'source_type': 'CORE',
  'namespace': '',
  'key': ''},
 {'display_name': 'Order Name',
  'entity_type': 'ORDER',
  'field_key': 'core.name',
  'expr': 'order.name',
  'field_type': 'RAW',
  'data_type': 'string',
  'source_type': 'CORE',
  'namespace': '',
  'key': ''},
 {'display_name': 'Created At',
  'entity_type': 'ORDER',
  'field_key': 'core.created_at',
  'expr': 'order.createdAt',
  'field_type': 'RAW',
  'data_type': 'string',
  'source_type': 'CORE',
  'namespace': '',
  'key': ''},
 {'display_name': 'Updated At',
  'entity_type': 'ORDER',
  'field_key': 'core.updated_at',
  'expr': 'order.updatedAt',
  'field_type': 'RAW',
  'data_type': 'string',
  'source_type': 'CORE',
  'namespace': '',
  'key': ''},
 {'display_name': 'Financial Status',
  'entity_type': 'ORDER',
  'field_key': 'core.display_financial_status',
  'expr': 'order.displayFinancialStatus',
  'field_type': 'RAW',
  'data_type': 'string',
  'source_type': 'CORE',
  'namespace': '',
  'key': ''},
 {'display_name': 'Fulfillment Status',
  'entity_type': 'ORDER',
  'field_key': 'core.display_fulfillment_status',
  'expr': 'order.displayFulfillmentStatus',
  'field_type': 'RAW',
  'data_type': 'string',
  'source_type': 'CORE',
  'namespace': '',
  'key': ''},
 {'display_name': 'Currency Code',
  'entity_type': 'ORDER',
  'field_key': 'core.currency_code',
  'expr': 'order.currencyCode',
  'field_type': 'RAW',
  'data_type': 'string',
  'source_type': 'CORE',
  'namespace': '',
  'key': ''},
 {'display_name': 'Total Price',
  'entity_type': 'ORDER',
  'field_key': 'core.total_price_amount',
  'expr': 'order.totalPriceSet.shopMoney.amount',
  'field_type': 'RAW',
  'data_type': 'number',
  'source_type': 'CORE',
  'namespace': '',
  'key': ''},
 {'display_name': 'Subtotal Price',
  'entity_type': 'ORDER',
  'field_key': 'core.subtotal_price_amount',
  'expr': 'order.subtotalPriceSet.shopMoney.amount',
  'field_type': 'RAW',
  'data_type': 'number',
  'source_type': 'CORE',
  'namespace': '',
  'key': ''},
 {'display_name': 'Total Tax',
  'entity_type': 'ORDER',
  'field_key': 'core.total_tax_amount',
  'expr': 'order.totalTaxSet.shopMoney.amount',
  'field_type': 'RAW',
  'data_type': 'number',
  'source_type': 'CORE',
  'namespace': '',
  'key': ''},
 {'display_name': 'Total Discounts',
  'entity_type': 'ORDER',
  'field_key': 'core.total_discounts_amount',
  'expr': 'order.totalDiscountsSet.shopMoney.amount',
  'field_type': 'RAW',
  'data_type': 'number',
  'source_type': 'CORE',
  'namespace': '',
  'key': ''},
 {'display_name': 'Total Shipping',
  'entity_type': 'ORDER',
  'field_key': 'core.total_shipping_amount',
  'expr': 'order.totalShippingPriceSet.shopMoney.amount',
  'field_type': 'RAW',
  'data_type': 'number',
  'source_type': 'CORE',
  'namespace': '',
  'key': ''},
 {'display_name': 'Email',
  'entity_type': 'ORDER',
  'field_key': 'core.email',
  'expr': 'order.email',
  'field_type': 'RAW',
  'data_type': 'string',
  'source_type': 'CORE',
  'namespace': '',
  'key': ''},
 {'display_name': 'Client IP',
  'entity_type': 'ORDER',
  'field_key': 'core.client_ip',
  'expr': 'order.clientIp',
  'field_type': 'RAW',
  'data_type': 'string',
  'source_type': 'CORE',
  'namespace': '',
  'key': ''},
 {'display_name': 'Customer Display Name',
  'entity_type': 'ORDER',
  'field_key': 'core.customer_display_name',
  'expr': 'order.customer.displayName',
  'field_type': 'RAW',
  'data_type': 'string',
  'source_type': 'CORE',
  'namespace': '',
  'key': ''},
 {'display_name': 'Tags',
  'entity_type': 'ORDER',
  'field_key': 'core.tags',
  'expr': 'order.tags',
  'field_type': 'RAW',
  'data_type': 'list.string',
  'source_type': 'CORE',
  'namespace': '',
  'key': ''},
 {'display_name': 'Tax Lines (JSON)',
  'entity_type': 'ORDER',
  'field_key': 'core.tax_lines_json',
  'expr': 'order.taxLines',
  'field_type': 'RAW',
  'data_type': 'list.json',
  'source_type': 'CORE',
  'namespace': '',
  'key': ''},
 {'display_name': 'Discount Applications (JSON)',
  'entity_type': 'ORDER',
  'field_key': 'core.discount_applications_json',
  'expr': 'order.discountApplications',
  'field_type': 'RAW',
  'data_type': 'list.json',
  'source_type': 'CORE',
  'namespace': '',
  'key': ''},
 {'display_name': 'Shipping Lines (JSON)',
  'entity_type': 'ORDER',
  'field_key': 'core.shipping_lines_json',
  'expr': 'order.shippingLines',
  'field_type': 'RAW',
  'data_type': 'list.json',
  'source_type': 'CORE',
  'namespace': '',
  'key': ''},
 {'display_name': 'Refunds (JSON)',
  'entity_type': 'ORDER',
  'field_key': 'core.refunds_json',
  'expr': 'order.refunds',
  'field_type': 'RAW',
  'data_type': 'list.json',
  'source_type': 'CORE',
  'namespace': '',
  'key': ''},
 {'display_name': 'LineItem Discount Allocations (JSON)',
  'entity_type': 'ORDER',
  'field_key': 'core.lineitem_discount_allocations_json',
  'expr': 'order.lineItems[].discountAllocations',
  'field_type': 'RAW',
  'data_type': 'list.json',
  'source_type': 'CORE',
  'namespace': '',
  'key': ''},
 {'display_name': 'LineItem Discounted Total Amount',
  'entity_type': 'ORDER',
  'field_key': 'core.lineitem_discounted_total_amount',
  'expr': 'order.lineItems[].discountedTotalSet.shopMoney.amount',
  'field_type': 'RAW',
  'data_type': 'number',
  'source_type': 'CORE',
  'namespace': '',
  'key': ''},
 {'display_name': 'Refund RefundLineItems (JSON)',
  'entity_type': 'ORDER',
  'field_key': 'core.refund_refundlineitems_json',
  'expr': 'order.refunds[].refundLineItems',
  'field_type': 'RAW',
  'data_type': 'list.json',
  'source_type': 'CORE',
  'namespace': '',
  'key': ''},
 {'display_name': 'Shipping Address Name',
  'entity_type': 'ORDER',
  'field_key': 'core.shipping_address_name',
  'expr': 'order.shippingAddress.name',
  'field_type': 'RAW',
  'data_type': 'string',
  'source_type': 'CORE',
  'namespace': '',
  'key': ''},
 {'display_name': 'Shipping Address First Name',
  'entity_type': 'ORDER',
  'field_key': 'core.shipping_address_first_name',
  'expr': 'order.shippingAddress.firstName',
  'field_type': 'RAW',
  'data_type': 'string',
  'source_type': 'CORE',
  'namespace': '',
  'key': ''},
 {'display_name': 'Shipping Address Last Name',
  'entity_type': 'ORDER',
  'field_key': 'core.shipping_address_last_name',
  'expr': 'order.shippingAddress.lastName',
  'field_type': 'RAW',
  'data_type': 'string',
  'source_type': 'CORE',
  'namespace': '',
  'key': ''},
 {'display_name': 'Shipping Address Company',
  'entity_type': 'ORDER',
  'field_key': 'core.shipping_address_company',
  'expr': 'order.shippingAddress.company',
  'field_type': 'RAW',
  'data_type': 'string',
  'source_type': 'CORE',
  'namespace': '',
  'key': ''},
 {'display_name': 'Shipping Address Line 1',
  'entity_type': 'ORDER',
  'field_key': 'core.shipping_address_line1',
  'expr': 'order.shippingAddress.address1',
  'field_type': 'RAW',
  'data_type': 'string',
  'source_type': 'CORE',
  'namespace': '',
  'key': ''},
 {'display_name': 'Shipping Address Line 2',
  'entity_type': 'ORDER',
  'field_key': 'core.shipping_address_line2',
  'expr': 'order.shippingAddress.address2',
  'field_type': 'RAW',
  'data_type': 'string',
  'source_type': 'CORE',
  'namespace': '',
  'key': ''},
 {'display_name': 'Shipping Address City',
  'entity_type': 'ORDER',
  'field_key': 'core.shipping_address_city',
  'expr': 'order.shippingAddress.city',
  'field_type': 'RAW',
  'data_type': 'string',
  'source_type': 'CORE',
  'namespace': '',
  'key': ''},
 {'display_name': 'Shipping Address Province',
  'entity_type': 'ORDER',
  'field_key': 'core.shipping_address_province',
  'expr': 'order.shippingAddress.province',
  'field_type': 'RAW',
  'data_type': 'string',
  'source_type': 'CORE',
  'namespace': '',
  'key': ''},
 {'display_name': 'Shipping Address Province Code',
  'entity_type': 'ORDER',
  'field_key': 'core.shipping_address_province_code',
  'expr': 'order.shippingAddress.provinceCode',
  'field_type': 'RAW',
  'data_type': 'string',
  'source_type': 'CORE',
  'namespace': '',
  'key': ''},
 {'display_name': 'Shipping Address ZIP',
  'entity_type': 'ORDER',
  'field_key': 'core.shipping_address_zip',
  'expr': 'order.shippingAddress.zip',
  'field_type': 'RAW',
  'data_type': 'string',
  'source_type': 'CORE',
  'namespace': '',
  'key': ''},
 {'display_name': 'Shipping Address Country',
  'entity_type': 'ORDER',
  'field_key': 'core.shipping_address_country',
  'expr': 'order.shippingAddress.country',
  'field_type': 'RAW',
  'data_type': 'string',
  'source_type': 'CORE',
  'namespace': '',
  'key': ''},
 {'display_name': 'Shipping Address Country Code',
  'entity_type': 'ORDER',
  'field_key': 'core.shipping_address_country_code',
  'expr': 'order.shippingAddress.countryCodeV2',
  'field_type': 'RAW',
  'data_type': 'string',
  'source_type': 'CORE',
  'namespace': '',
  'key': ''},
 {'display_name': 'Shipping Address Phone',
  'entity_type': 'ORDER',
  'field_key': 'core.shipping_address_phone',
  'expr': 'order.shippingAddress.phone',
  'field_type': 'RAW',
  'data_type': 'string',
  'source_type': 'CORE',
  'namespace': '',
  'key': ''},
 {'display_name': 'Shipping Status',
  'entity_type': 'ORDER',
  'field_key': 'core.shipping_status',
  'expr': 'order.displayFulfillmentStatus',
  'field_type': 'RAW',
  'data_type': 'string',
  'source_type': 'CORE',
  'namespace': '',
  'key': ''},
 {'display_name': 'Fulfillments Count',
  'entity_type': 'ORDER',
  'field_key': 'core.fulfillments_count',
  'expr': 'order.fulfillmentsCount.count',
  'field_type': 'RAW',
  'data_type': 'number',
  'source_type': 'CORE',
  'namespace': '',
  'key': ''},
 {'display_name': 'Fulfillments (JSON)',
  'entity_type': 'ORDER',
  'field_key': 'core.fulfillments_json',
  'expr': 'order.fulfillments',
  'field_type': 'RAW',
  'data_type': 'list.json',
  'source_type': 'CORE',
  'namespace': '',
  'key': ''},
 {'display_name': 'Shipping Status List (Fulfillment Display Status)',
  'entity_type': 'ORDER',
  'field_key': 'core.shipping_status_list',
  'expr': 'order.fulfillments[].displayStatus',
  'field_type': 'RAW',
  'data_type': 'list.string',
  'source_type': 'CORE',
  'namespace': '',
  'key': ''},
 {'display_name': 'Shipping Status Raw List',
  'entity_type': 'ORDER',
  'field_key': 'core.shipping_status_raw_list',
  'expr': 'order.fulfillments[].status',
  'field_type': 'RAW',
  'data_type': 'list.string',
  'source_type': 'CORE',
  'namespace': '',
  'key': ''},
 {'display_name': 'Tracking Companies (JSON)',
  'entity_type': 'ORDER',
  'field_key': 'core.tracking_companies_json',
  'expr': 'order.fulfillments[].trackingInfo[].company',
  'field_type': 'RAW',
  'data_type': 'list.string',
  'source_type': 'CORE',
  'namespace': '',
  'key': ''},
 {'display_name': 'Tracking Numbers (JSON)',
  'entity_type': 'ORDER',
  'field_key': 'core.tracking_numbers_json',
  'expr': 'order.fulfillments[].trackingInfo[].number',
  'field_type': 'RAW',
  'data_type': 'list.string',
  'source_type': 'CORE',
  'namespace': '',
  'key': ''},
 {'display_name': 'Tracking URLs (JSON)',
  'entity_type': 'ORDER',
  'field_key': 'core.tracking_urls_json',
  'expr': 'order.fulfillments[].trackingInfo[].url',
  'field_type': 'RAW',
  'data_type': 'list.string',
  'source_type': 'CORE',
  'namespace': '',
  'key': ''},
 {'display_name': 'Shipping Events (JSON)',
  'entity_type': 'ORDER',
  'field_key': 'core.shipping_events_json',
  'expr': 'order.fulfillments[].events',
  'field_type': 'RAW',
  'data_type': 'list.json',
  'source_type': 'CORE',
  'namespace': '',
  'key': ''},
 {'display_name': 'Shipping Event Status List',
  'entity_type': 'ORDER',
  'field_key': 'core.shipping_event_status_list',
  'expr': 'order.fulfillments[].events[].status',
  'field_type': 'RAW',
  'data_type': 'list.string',
  'source_type': 'CORE',
  'namespace': '',
  'key': ''},
 {'display_name': 'Shipping Event Happened At List',
  'entity_type': 'ORDER',
  'field_key': 'core.shipping_event_happened_at_list',
  'expr': 'order.fulfillments[].events[].happenedAt',
  'field_type': 'RAW',
  'data_type': 'list.string',
  'source_type': 'CORE',
  'namespace': '',
  'key': ''},
 {'display_name': 'Cost',
  'entity_type': 'VARIANT',
  'field_key': 'core.cost',
  'expr': 'variant.inventoryItem.unitCost.amount',
  'field_type': 'RAW',
  'data_type': 'number',
  'source_type': 'CORE',
  'namespace': '',
  'key': ''},
 {'display_name': 'Cost Currency',
  'entity_type': 'VARIANT',
  'field_key': 'core.cost_currency',
  'expr': 'variant.inventoryItem.unitCost.currencyCode',
  'field_type': 'RAW',
  'data_type': 'string',
  'source_type': 'CORE',
  'namespace': '',
  'key': ''}]


# =========================================================
# Media / File fixed registry overlay
# =========================================================
#
# This overlay is merged into CORE_FIXED by entity_type + field_key.
# Existing fixed rows keep their position, while the values below take
# precedence for overlapping Media fields. New FILE rows are appended.
#
# Wide_Media columns such as Product Image URL-1/-2/-3 are intentionally
# not separate Cfg__Fields rows. wide_to_media_edits.py converts those
# human-friendly columns into one ordered JSON value for:
#   PRODUCT | core.product.images_urls
#
MEDIA_FILE_FIXED = [{'field_handle': 'PRODUCT|Product Image',
  'field_id': 'PRODUCT|core.product.image_url',
  'display_name': 'Product Image',
  'entity_type': 'PRODUCT',
  'field_key': 'core.product.image_url',
  'expr': 'product.media.nodes[0].preview.image.url',
  'field_type': 'RAW',
  'data_type': 'string',
  'source_type': 'CORE',
  'group': 'Media',
  'notes': 'First product image URL. Read value; the first item of core.product.images_urls becomes the leading image '
           'after media ordering.'},
 {'field_handle': 'PRODUCT|Product Images URLs',
  'field_id': 'PRODUCT|core.product.images_urls',
  'display_name': 'Product Images URLs',
  'entity_type': 'PRODUCT',
  'field_key': 'core.product.images_urls',
  'expr': 'product.media.nodes[].preview.image.url',
  'field_type': 'RAW',
  'data_type': 'list.string',
  'source_type': 'CORE',
  'group': 'Media',
  'notes': 'Writable ordered product image URL list. Wide_Media columns Product Image URL-1/-2/-3 define the final '
           'image order; no separate position field is required.'},
 {'field_handle': 'PRODUCT|Product Images JSON',
  'field_id': 'PRODUCT|core.product.images_json',
  'display_name': 'Product Images JSON',
  'entity_type': 'PRODUCT',
  'field_key': 'core.product.images_json',
  'expr': 'product.media.nodes[].preview.image.url',
  'field_type': 'RAW',
  'data_type': 'list.json',
  'source_type': 'CORE',
  'group': 'Media',
  'notes': 'Read/export compatibility field. wide_to_media_edits generates the ordered JSON value automatically; '
           'humans do not fill JSON manually.'},
 {'field_handle': 'VARIANT|Variant Image',
  'field_id': 'VARIANT|core.variant.image_url',
  'display_name': 'Variant Image',
  'entity_type': 'VARIANT',
  'field_key': 'core.variant.image_url',
  'expr': 'variant.media.nodes[0].preview.image.url',
  'field_type': 'RAW',
  'data_type': 'string',
  'source_type': 'CORE',
  'group': 'Media',
  'notes': 'Writable variant image URL. The media edit job resolves or attaches the product media and assigns it to '
           'the target Variant ID.'},
 {'field_handle': 'VARIANT|(raw) Variant image url',
  'field_id': 'VARIANT|raw.variant.image_url',
  'display_name': '(raw) Variant image url',
  'entity_type': 'VARIANT',
  'field_key': 'raw.variant.image_url',
  'expr': 'variant.media.nodes[0].preview.image.url',
  'field_type': 'RAW',
  'data_type': 'string',
  'source_type': 'CORE',
  'group': 'Media',
  'notes': 'Raw export field for the current variant image URL.'},
 {'field_handle': 'VARIANT|(raw) Variant media(0) preview url',
  'field_id': 'VARIANT|raw.variant.media0_preview_url',
  'display_name': '(raw) Variant media(0) preview url',
  'entity_type': 'VARIANT',
  'field_key': 'raw.variant.media0_preview_url',
  'expr': 'variant.media.nodes[0].preview.image.url',
  'field_type': 'RAW',
  'data_type': 'string',
  'source_type': 'CORE',
  'group': 'Media',
  'notes': 'Raw compatibility field used when exporting the current first variant media preview URL.'},
 {'field_handle': 'FILE|File GID',
  'field_id': 'FILE|core.gid',
  'display_name': 'File GID',
  'entity_type': 'FILE',
  'field_key': 'core.gid',
  'expr': 'file.id',
  'field_type': 'RAW',
  'data_type': 'string',
  'source_type': 'CORE',
  'group': 'File',
  'notes': 'Shopify File global ID.'},
 {'field_handle': 'FILE|File Type',
  'field_id': 'FILE|core.file_type',
  'display_name': 'File Type',
  'entity_type': 'FILE',
  'field_key': 'core.file_type',
  'expr': 'file.__typename',
  'field_type': 'RAW',
  'data_type': 'string',
  'source_type': 'CORE',
  'group': 'File',
  'notes': 'Concrete Shopify File type, for example MediaImage or GenericFile.'},
 {'field_handle': 'FILE|File URL',
  'field_id': 'FILE|core.file_url',
  'display_name': 'File URL',
  'entity_type': 'FILE',
  'field_key': 'core.file_url',
  'expr': 'FILE_PRIMARY_URL(file)',
  'field_type': 'CALC',
  'data_type': 'string',
  'source_type': 'CORE',
  'group': 'File',
  'notes': 'Stable exported URL selected by file type: MediaImage.image.url, GenericFile.url, or the applicable '
           'primary source URL for other supported file types.'},
 {'field_handle': 'FILE|Preview Image URL',
  'field_id': 'FILE|core.preview_image_url',
  'display_name': 'Preview Image URL',
  'entity_type': 'FILE',
  'field_key': 'core.preview_image_url',
  'expr': 'file.preview.image.url',
  'field_type': 'RAW',
  'data_type': 'string',
  'source_type': 'CORE',
  'group': 'File',
  'notes': 'Preview image URL when Shopify provides one.'},
 {'field_handle': 'FILE|Original Source URL',
  'field_id': 'FILE|core.original_source_url',
  'display_name': 'Original Source URL',
  'entity_type': 'FILE',
  'field_key': 'core.original_source_url',
  'expr': 'FILE_ORIGINAL_SOURCE_URL(file)',
  'field_type': 'CALC',
  'data_type': 'string',
  'source_type': 'CORE',
  'group': 'File',
  'notes': 'Type-specific original source URL when available. Some original-source URLs can be temporary; '
           'core.file_url is the main reusable export URL.'},
 {'field_handle': 'FILE|Alt',
  'field_id': 'FILE|core.alt',
  'display_name': 'Alt',
  'entity_type': 'FILE',
  'field_key': 'core.alt',
  'expr': 'file.alt',
  'field_type': 'RAW',
  'data_type': 'string',
  'source_type': 'CORE',
  'group': 'File',
  'notes': 'File alt text when available.'},
 {'field_handle': 'FILE|Created At',
  'field_id': 'FILE|core.created_at',
  'display_name': 'Created At',
  'entity_type': 'FILE',
  'field_key': 'core.created_at',
  'expr': 'file.createdAt',
  'field_type': 'RAW',
  'data_type': 'string',
  'source_type': 'CORE',
  'group': 'File',
  'notes': 'File creation timestamp in ISO 8601 format.'},
 {'field_handle': 'FILE|Updated At',
  'field_id': 'FILE|core.updated_at',
  'display_name': 'Updated At',
  'entity_type': 'FILE',
  'field_key': 'core.updated_at',
  'expr': 'file.updatedAt',
  'field_type': 'RAW',
  'data_type': 'string',
  'source_type': 'CORE',
  'group': 'File',
  'notes': 'File last-updated timestamp. The Files export Colab uses updated_at from/to filters against this Shopify '
           'value.'},
 {'field_handle': 'FILE|File Status',
  'field_id': 'FILE|core.file_status',
  'display_name': 'File Status',
  'entity_type': 'FILE',
  'field_key': 'core.file_status',
  'expr': 'file.fileStatus',
  'field_type': 'RAW',
  'data_type': 'string',
  'source_type': 'CORE',
  'group': 'File',
  'notes': 'Shopify file processing status.'},
 {'field_handle': 'FILE|MIME Type',
  'field_id': 'FILE|core.mime_type',
  'display_name': 'MIME Type',
  'entity_type': 'FILE',
  'field_key': 'core.mime_type',
  'expr': 'FILE_MIME_TYPE(file)',
  'field_type': 'CALC',
  'data_type': 'string',
  'source_type': 'CORE',
  'group': 'File',
  'notes': 'Type-specific MIME type when Shopify exposes it.'},
 {'field_handle': 'FILE|File Size',
  'field_id': 'FILE|core.file_size',
  'display_name': 'File Size',
  'entity_type': 'FILE',
  'field_key': 'core.file_size',
  'expr': 'FILE_SIZE(file)',
  'field_type': 'CALC',
  'data_type': 'number_integer',
  'source_type': 'CORE',
  'unit': 'bytes',
  'group': 'File',
  'notes': 'Type-specific original file size in bytes when Shopify exposes it.'},
 {'field_handle': 'FILE|Filename',
  'field_id': 'FILE|derived.filename',
  'display_name': 'Filename',
  'entity_type': 'FILE',
  'field_key': 'derived.filename',
  'expr': 'URL_BASENAME({FILE|core.file_url})',
  'field_type': 'CALC',
  'data_type': 'string',
  'source_type': 'CORE',
  'group': 'File',
  'notes': 'Filename derived from the exported file URL.'}]


def _merge_fixed_rows_by_pk(
    base_rows: List[Dict[str, Any]],
    overlay_rows: List[Dict[str, Any]],
) -> List[Dict[str, Any]]:
    """Merge fixed config rows by (entity_type, field_key).

    - Existing base rows retain their original order.
    - Overlay values replace the matching base row values.
    - New overlay rows are appended in overlay order.
    - Duplicate PKs inside either registry are rejected immediately.
    """
    out: List[Dict[str, Any]] = [dict(row) for row in base_rows]
    index_by_pk: Dict[Tuple[str, str], int] = {}

    for idx, row in enumerate(out):
        pk = (
            str(row.get("entity_type", "") or "").strip().upper(),
            str(row.get("field_key", "") or "").strip(),
        )
        if not all(pk):
            raise RuntimeError(f"Invalid CORE_FIXED row without PK: {row}")
        if pk in index_by_pk:
            raise RuntimeError(f"Duplicate CORE_FIXED PK: {pk}")
        index_by_pk[pk] = idx

    overlay_seen: set[Tuple[str, str]] = set()
    for raw in overlay_rows:
        row = dict(raw)
        pk = (
            str(row.get("entity_type", "") or "").strip().upper(),
            str(row.get("field_key", "") or "").strip(),
        )
        if not all(pk):
            raise RuntimeError(f"Invalid MEDIA_FILE_FIXED row without PK: {row}")
        if pk in overlay_seen:
            raise RuntimeError(f"Duplicate MEDIA_FILE_FIXED PK: {pk}")
        overlay_seen.add(pk)

        if pk in index_by_pk:
            merged = dict(out[index_by_pk[pk]])
            merged.update(row)
            out[index_by_pk[pk]] = merged
        else:
            index_by_pk[pk] = len(out)
            out.append(row)

    return out


# =========================================================
# Generic Tags split fixed registry overlay
# =========================================================
#
# These rows register one reusable EXPAND field per entity.
# Export modules that support EXPAND_LIST can turn one configured field into:
#   Tag-1, Tag-2, ... Tag-10
#
# The original core.tags rows remain the source fields.
TAGS_SPLIT_FIXED = [
    {
        "field_handle": "CUSTOMER|Customer Tags Split",
        "field_id": "CUSTOMER|derived.tags_split",
        "display_name": "Customer Tags Split",
        "entity_type": "CUSTOMER",
        "field_key": "derived.tags_split",
        "expr": "EXPAND_LIST({CUSTOMER|core.tags},10)",
        "field_type": "EXPAND",
        "data_type": "list.string",
        "source_type": "DERIVED",
        "namespace": "",
        "key": "",
        "group": "Tags",
        "notes": "Expand Customer Tags into Tag-1 through Tag-10.",
    },
    {
        "field_handle": "PRODUCT|Tags Split",
        "field_id": "PRODUCT|derived.tags_split",
        "display_name": "Tags Split",
        "entity_type": "PRODUCT",
        "field_key": "derived.tags_split",
        "expr": "EXPAND_LIST({PRODUCT|core.tags},10)",
        "field_type": "EXPAND",
        "data_type": "list.string",
        "source_type": "DERIVED",
        "namespace": "",
        "key": "",
        "group": "Tags",
        "notes": "Expand Product Tags into Tag-1 through Tag-10.",
    },
    {
        "field_handle": "ORDER|Tags Split",
        "field_id": "ORDER|derived.tags_split",
        "display_name": "Tags Split",
        "entity_type": "ORDER",
        "field_key": "derived.tags_split",
        "expr": "EXPAND_LIST({ORDER|core.tags},10)",
        "field_type": "EXPAND",
        "data_type": "list.string",
        "source_type": "DERIVED",
        "namespace": "",
        "key": "",
        "group": "Tags",
        "notes": "Expand Order Tags into Tag-1 through Tag-10.",
    },
]


CORE_FIXED = _merge_fixed_rows_by_pk(CORE_FIXED, MEDIA_FILE_FIXED)
CORE_FIXED = _merge_fixed_rows_by_pk(CORE_FIXED, TAGS_SPLIT_FIXED)


class ConfigFieldsError(RuntimeError):
    pass


def namespace_blocked(namespace: str) -> bool:
    """
    Confirmed rule:
    If namespace contains "shopify" anywhere, case-insensitive, skip it.
    """
    return "shopify" in str(namespace or "").strip().lower()


def _now_cn_like() -> str:
    return datetime.utcnow().strftime("%Y-%m-%d %H:%M:%S UTC")


def _clean_str(value: Any) -> str:
    return "" if value is None else str(value).strip()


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
    return _clean_str(value).upper()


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
    """Resolve one Secret without exposing its value."""
    secret_name = _clean_str(name)
    resolved_project_code = _normalize_project_code(project_code)
    if not secret_name:
        raise ConfigFieldsError("Secret name is empty.")
    if not resolved_project_code:
        raise ConfigFieldsError("PROJECT_CODE is required for Secret resolution.")

    if explicit_value is not None and _clean_str(explicit_value):
        return SecretValue(_clean_str(explicit_value), "EXPLICIT_VALUE", "caller")

    if _runtime_mode() == "COLAB":
        try:
            from google.colab import userdata  # type: ignore
        except Exception as exc:
            raise ConfigFieldsError("Colab Secret adapter is unavailable.") from exc
        value = userdata.get(secret_name)
        if value is None or not str(value).strip():
            raise ConfigFieldsError(
                f"Colab Secret {secret_name!r} is missing or not enabled for this notebook."
            )
        return SecretValue(str(value).strip(), "COLAB_SECRETS", secret_name)

    try:
        from workspace_secret_resolver import WorkspaceSecretResolver
    except Exception as exc:
        raise ConfigFieldsError(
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
    raw = _clean_str(raw_value)
    if not raw:
        raise ConfigFieldsError("Google service-account Secret is empty.")

    try:
        info = json.loads(raw)
        secret_format = "RAW_JSON"
    except Exception:
        try:
            padded = raw + "=" * ((4 - len(raw) % 4) % 4)
            info = json.loads(base64.b64decode(padded).decode("utf-8"))
            secret_format = "BASE64_JSON"
        except Exception as exc:
            raise ConfigFieldsError(
                "Google service-account Secret is neither valid raw JSON nor Base64 JSON."
            ) from exc

    required = {"type", "project_id", "private_key", "client_email", "token_uri"}
    missing = sorted(key for key in required if not info.get(key))
    if missing or info.get("type") != "service_account":
        raise ConfigFieldsError(
            "Google Secret is not a complete service-account credential; "
            f"missing={missing}."
        )
    return info, secret_format


def _build_gspread_client_from_secret(
    secret: SecretValue,
) -> Tuple[gspread.Client, Dict[str, str]]:
    info, secret_format = _parse_service_account_text(secret.value)
    creds = Credentials.from_service_account_info(info, scopes=SCOPES)
    return gspread.authorize(creds), {
        "source_type": secret.source_type,
        "source_detail": secret.source_detail,
        "secret_format": secret_format,
        "service_account_email": _clean_str(info.get("client_email")),
    }


def _build_gspread_client_from_value(raw_value: str) -> gspread.Client:
    info, _secret_format = _parse_service_account_text(raw_value)
    creds = Credentials.from_service_account_info(info, scopes=SCOPES)
    return gspread.authorize(creds)


def _normalize_registry_header(value: Any) -> str:
    return re.sub(r"[\s_]+", " ", _clean_str(value).lower()).strip()


def _extract_spreadsheet_id(value: Any) -> str:
    raw = _clean_str(value)
    if not raw:
        raise ConfigFieldsError("Workspace Project Registry ID/URL is empty.")

    match = re.search(r"/spreadsheets/d/([A-Za-z0-9_-]+)", raw)
    if match:
        return match.group(1)
    if re.fullmatch(r"[A-Za-z0-9_-]+", raw):
        return raw
    raise ConfigFieldsError(
        "Workspace Project Registry must be a Google Sheets ID or URL."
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
    """Resolve exactly one active project from the Workspace Project Registry."""
    resolved_project_code = _normalize_project_code(project_code)
    if not resolved_project_code:
        raise ConfigFieldsError("project_code is required.")
    registry_tab = _clean_str(workspace_registry_tab)
    if not registry_tab:
        raise ConfigFieldsError("workspace_registry_tab is required.")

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
    registry_book = workspace_gc.open_by_key(registry_file_id)
    try:
        worksheet = registry_book.worksheet(registry_tab)
    except gspread.WorksheetNotFound as exc:
        raise ConfigFieldsError(
            f"Workspace Project Registry tab {registry_tab!r} does not exist "
            f"in {registry_book.title!r}."
        ) from exc

    values = worksheet.get_all_values()
    if not values:
        raise ConfigFieldsError(
            f"Workspace Project Registry tab {registry_tab!r} is empty."
        )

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
        raise ConfigFieldsError(
            "Workspace Project Registry has duplicate normalized headers: "
            + ", ".join(sorted(set(duplicate_headers)))
        )

    def require_column(*aliases: str) -> int:
        for alias in aliases:
            normalized = _normalize_registry_header(alias)
            if normalized in header_map:
                return header_map[normalized]
        raise ConfigFieldsError(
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
    notes_col = header_map.get(_normalize_registry_header("notes"))

    matches: List[Tuple[int, List[Any]]] = []
    width = len(values[0])
    for row_number, raw_row in enumerate(values[1:], start=2):
        row = list(raw_row) + [""] * max(0, width - len(raw_row))
        if _normalize_project_code(row[project_col]) == resolved_project_code:
            matches.append((row_number, row))

    if not matches:
        raise ConfigFieldsError(
            "Workspace Project Registry has no row for "
            f"project_code={resolved_project_code}."
        )
    if len(matches) > 1:
        raise ConfigFieldsError(
            "Workspace Project Registry has duplicate rows for "
            f"project_code={resolved_project_code}; "
            f"rows={[row_number for row_number, _ in matches]}."
        )

    source_row, row = matches[0]
    active_text = _clean_str(row[active_col]).lower()
    if active_text not in {"true", "1", "yes", "y", "是"}:
        raise ConfigFieldsError(
            "Workspace Project Registry project is inactive: "
            f"project_code={resolved_project_code}, row={source_row}."
        )

    route = {
        "project_code": resolved_project_code,
        "project_name": (
            _clean_str(row[project_name_col]) if project_name_col is not None else ""
        ),
        "console_core_url": _clean_str(row[console_url_col]),
        "gsheet_secret_name": _clean_str(row[gsheet_secret_col]),
        "account_config_tab": _clean_str(row[account_tab_col]),
        "timezone": _clean_str(row[timezone_col]),
        "notes": _clean_str(row[notes_col]) if notes_col is not None else "",
        "registry_id": registry_file_id,
        "registry_tab": registry_tab,
        "registry_source_row": str(source_row),
        "workspace_gsheet_secret_name": _clean_str(workspace_gsheet_secret_name),
        "workspace_auth_source_type": _clean_str(auth_meta.get("source_type")),
        "workspace_service_account_email": _clean_str(
            auth_meta.get("service_account_email")
        ),
    }
    empty_required = [
        key
        for key in (
            "console_core_url",
            "gsheet_secret_name",
            "account_config_tab",
            "timezone",
        )
        if not route[key]
    ]
    if empty_required:
        raise ConfigFieldsError(
            "Workspace Project Registry route has empty required values: "
            f"project_code={resolved_project_code}; "
            f"fields={empty_required}; row={source_row}."
        )

    if print_progress:
        print(
            "[Workspace Registry] resolved | "
            f"project={route['project_code']} | row={source_row} | "
            f"secret={route['gsheet_secret_name']} | "
            f"account_tab={route['account_config_tab']} | "
            f"timezone={route['timezone']}"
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
    """Resolve project route, account config, and required credential values."""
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
    console_sh = gc.open_by_url(route["console_core_url"])
    account_cfg = _read_account_config(
        console_sh,
        route["account_config_tab"],
        route["project_code"],
    )
    if account_cfg["GSHEET_SA_B64_SECRET"] != route["gsheet_secret_name"]:
        raise ConfigFieldsError(
            "Workspace Registry Google Secret does not match Cfg__account_id. "
            f"registry={route['gsheet_secret_name']}; "
            f"cfg={account_cfg['GSHEET_SA_B64_SECRET']}"
        )

    shopify_secret = read_secret(
        account_cfg["SHOPIFY_TOKEN_SECRET"],
        project_code=route["project_code"],
        secret_home=secret_home,
    )

    if print_progress:
        print(
            "[Runtime Auth] ready | "
            f"project={route['project_code']} | "
            f"google_source={google_auth_meta['source_type']} | "
            f"shopify_source={shopify_secret.source_type} | "
            f"shop={account_cfg['SHOP_DOMAIN']} | "
            f"api={account_cfg['SHOPIFY_API_VERSION']}"
        )

    return {
        "project_route": route,
        "account": {
            "shop_domain": account_cfg["SHOP_DOMAIN"],
            "api_version": account_cfg["SHOPIFY_API_VERSION"],
            "gsheet_secret_name": account_cfg["GSHEET_SA_B64_SECRET"],
            "shopify_token_secret_name": account_cfg["SHOPIFY_TOKEN_SECRET"],
        },
        "credentials": {
            "gsheet_sa_value": project_google_secret.value,
            "shopify_access_token": shopify_secret.value,
        },
        "auth": {
            "runtime_mode": _runtime_mode(),
            "workspace_secret_source_type": route["workspace_auth_source_type"],
            "project_google_secret_source_type": google_auth_meta["source_type"],
            "project_google_secret_format": google_auth_meta["secret_format"],
            "shopify_secret_source_type": shopify_secret.source_type,
            "service_account_email": google_auth_meta["service_account_email"],
        },
    }


def _sheets_error_status(exc: BaseException) -> Optional[int]:
    response = getattr(exc, "response", None)
    status = getattr(response, "status_code", None)
    if status is None:
        status = getattr(response, "status", None)
    try:
        return int(status) if status is not None else None
    except Exception:
        return None


def _is_retryable_sheets_error(
    exc: BaseException,
    *,
    retry_5xx: bool = True,
) -> bool:
    status = _sheets_error_status(exc)
    if status == 429:
        return True
    if status in {500, 502, 503, 504}:
        return retry_5xx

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
    retry_5xx: bool = True,
):
    attempts = max(1, int(max_attempts))
    for attempt in range(1, attempts + 1):
        try:
            return operation()
        except Exception as exc:
            if (
                not _is_retryable_sheets_error(exc, retry_5xx=retry_5xx)
                or attempt >= attempts
            ):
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
    raise ConfigFieldsError(f"Sheets operation exhausted retries: {action}")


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
    explicit_sa_value: Optional[str] = None,
    print_progress: bool = True,
) -> Dict[str, Any]:
    """Check or update exactly one existing registry row; never append."""
    mode = _clean_str(registry_mode).upper() or "OFF"
    allowed = {"OFF", "CHECK", "UPDATE_URL", "UPDATE_URL_AND_NAME"}
    if mode not in allowed:
        raise ConfigFieldsError(f"registry_mode must be one of {sorted(allowed)}.")
    if mode == "OFF":
        if print_progress:
            print(
                "[Registry] mode=OFF | "
                f"job_name={job_name} | sheet_label={sheet_label} | "
                f"tab_name={tab_name}"
            )
        return {"status": "OFF", "changed_fields": [], "target_row": None}

    if mode in {"UPDATE_URL", "UPDATE_URL_AND_NAME"} and not _clean_str(
        current_colab_url
    ):
        raise ConfigFieldsError(f"registry_mode={mode} requires current_colab_url.")
    if mode == "UPDATE_URL_AND_NAME" and not _clean_str(current_colab_name):
        raise ConfigFieldsError(
            "UPDATE_URL_AND_NAME requires current_colab_name."
        )

    sa_secret = read_secret(
        bootstrap_gsheet_secret_name,
        project_code=project_code,
        explicit_value=explicit_sa_value,
        secret_home=secret_home,
    )
    gc, auth_meta = _build_gspread_client_from_secret(sa_secret)
    worksheet = gc.open_by_url(console_core_url).worksheet(registry_tab)
    values = worksheet.get_all_values()
    if not values:
        raise ConfigFieldsError(f"Registry tab {registry_tab!r} is empty.")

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
        raise ConfigFieldsError(
            "Registry tab has duplicate normalized headers: "
            + ", ".join(sorted(set(duplicate_headers)))
        )

    def require_column(*aliases: str) -> int:
        for alias in aliases:
            key = _normalize_registry_header(alias)
            if key in header_map:
                return header_map[key]
        raise ConfigFieldsError(
            f"Registry tab is missing required column; accepted aliases={aliases}."
        )

    job_col = require_column("job_name", "job name")
    label_col = require_column("sheet_label", "sheet label")
    tab_col = require_column("Tab name", "sheet name", "sheet_name")
    url_col = require_column("colab_url", "colab url")
    name_col = require_column("colab_name", "colab name")

    wanted = (
        _clean_str(job_name).lower(),
        _clean_str(sheet_label).lower(),
        _clean_str(tab_name).lower(),
    )
    matches: List[int] = []
    for row_index, row in enumerate(values[1:], start=2):
        padded = list(row) + [""] * max(0, len(values[0]) - len(row))
        logical_key = (
            _clean_str(padded[job_col]).lower(),
            _clean_str(padded[label_col]).lower(),
            _clean_str(padded[tab_col]).lower(),
        )
        if logical_key == wanted:
            matches.append(row_index)

    if not matches:
        raise ConfigFieldsError(
            "Registry target row was not found. This function never appends. "
            f"logical_key={wanted}"
        )
    if len(matches) > 1:
        raise ConfigFieldsError(
            f"Registry logical key is duplicated at rows={matches}; "
            "no row was changed."
        )

    row_number = matches[0]
    current_row = values[row_number - 1] + [""] * max(
        0, len(values[0]) - len(values[row_number - 1])
    )
    changes: List[Tuple[str, int, str, str]] = []
    provided_url = _clean_str(current_colab_url)
    provided_name = _clean_str(current_colab_name)

    if provided_url and _clean_str(current_row[url_col]) != provided_url:
        changes.append(
            (
                "colab_url",
                url_col + 1,
                _clean_str(current_row[url_col]),
                provided_url,
            )
        )
    if provided_name and _clean_str(current_row[name_col]) != provided_name:
        changes.append(
            (
                "colab_name",
                name_col + 1,
                _clean_str(current_row[name_col]),
                provided_name,
            )
        )

    if mode == "CHECK":
        status = "CHANGE_DETECTED" if changes else "NO_CHANGE"
    else:
        permitted = (
            {"colab_url"}
            if mode == "UPDATE_URL"
            else {"colab_url", "colab_name"}
        )
        applied = [change for change in changes if change[0] in permitted]
        for field_name, column_number, _old_value, new_value in applied:
            _with_sheets_retry(
                lambda rn=row_number, cn=column_number, nv=new_value: (
                    worksheet.update_cell(rn, cn, nv)
                ),
                action=f"registry.update_cell:{field_name}",
                retry_5xx=True,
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

def _require_worksheet(sh: gspread.Spreadsheet, tab_name: str):
    try:
        return sh.worksheet(tab_name)
    except Exception as e:
        raise ConfigFieldsError(f"Worksheet not found: {tab_name} in spreadsheet: {getattr(sh, 'url', '')}") from e


def _rows_as_dicts(ws) -> List[Dict[str, str]]:
    values = ws.get_all_values()
    if not values:
        return []
    header = [str(h or "").strip() for h in values[0]]
    rows: List[Dict[str, str]] = []
    for raw in values[1:]:
        row = {}
        for i, h in enumerate(header):
            if not h:
                continue
            row[h] = str(raw[i] if i < len(raw) else "").strip()
        if any(v for v in row.values()):
            rows.append(row)
    return rows


def _read_account_config(console_sh, tab_name: str, site_code: str) -> Dict[str, str]:
    """
    Read Cfg__account_id.

    Supported Console Core shapes:
    1) Header table: key | value
    2) Header table: site_code | key | value
    3) No-header two-column table: A=key, B=value

    Current PBS Console Core uses shape #3.
    """
    ws = _require_worksheet(console_sh, tab_name)
    values = ws.get_all_values()
    if not values:
        raise ConfigFieldsError(f"{tab_name} is empty.")

    cfg: Dict[str, str] = {}
    header = [str(x or "").strip() for x in values[0]]
    header_lc = [x.lower() for x in header]

    # Shape 1 / 2: header-based table
    if "key" in header_lc and "value" in header_lc:
        key_idx = header_lc.index("key")
        value_idx = header_lc.index("value")
        site_idx = header_lc.index("site_code") if "site_code" in header_lc else None

        for raw in values[1:]:
            if not any(str(x or "").strip() for x in raw):
                continue
            row = raw + [""] * max(0, len(header) - len(raw))

            if site_idx is not None:
                row_site = str(row[site_idx] or "").strip()
                if row_site and row_site.upper() != site_code.upper():
                    continue

            k = str(row[key_idx] or "").strip()
            v = str(row[value_idx] or "").strip()
            if k:
                cfg[k] = v

    # Shape 3: no-header A=key, B=value
    else:
        for raw in values:
            if len(raw) < 2:
                continue
            k = str(raw[0] or "").strip()
            v = str(raw[1] or "").strip()
            if not k:
                continue
            if k.lower() in {"key", "site_code"}:
                continue
            cfg[k] = v

    required = [
        "SHOP_DOMAIN",
        "SHOPIFY_API_VERSION",
        "GSHEET_SA_B64_SECRET",
        "SHOPIFY_TOKEN_SECRET",
        "STOREFRONT_BASE_URL",
        "ADMIN_BASE_URL",
        "STOREFRONT_PRODUCT_BASE_URL",
        "ADMIN_PRODUCT_BASE_URL",
    ]
    missing = [k for k in required if not cfg.get(k)]
    if missing:
        raise ConfigFieldsError(f"{tab_name} missing required account config keys: {missing}")
    return cfg

def _read_site_route(console_sh, tab_name: str, site_code: str, label: str) -> Dict[str, str]:
    ws = _require_worksheet(console_sh, tab_name)
    rows = _rows_as_dicts(ws)
    if not rows:
        raise ConfigFieldsError(f"{tab_name} is empty.")

    required_cols = ["site_code", "sheet_url", "label"]
    available = set(rows[0].keys())
    missing_cols = [c for c in required_cols if c not in available]
    if missing_cols:
        raise ConfigFieldsError(f"{tab_name} missing required columns: {missing_cols}")

    matches = [
        r for r in rows
        if (r.get("site_code") or "").strip().upper() == site_code.upper()
        and (r.get("label") or "").strip() == label
    ]
    if not matches:
        raise ConfigFieldsError(f"{tab_name} cannot find route: site_code={site_code}, label={label}")
    if len(matches) > 1:
        raise ConfigFieldsError(f"{tab_name} has duplicate routes: site_code={site_code}, label={label}")

    route = matches[0]
    if not route.get("sheet_url"):
        raise ConfigFieldsError(f"{tab_name} route has empty sheet_url: site_code={site_code}, label={label}")
    return route


def _build_shopify_client(
    shop_domain: str,
    api_version: str,
    access_token: str,
):
    token = _clean_str(access_token)
    if not token:
        raise ConfigFieldsError("SHOPIFY_ACCESS_TOKEN is required.")
    graphql_url = f"https://{shop_domain}/admin/api/{api_version}/graphql.json"
    headers = {"X-Shopify-Access-Token": token, "Content-Type": "application/json"}

    def gql(query: str, variables: Optional[Dict[str, Any]] = None) -> Dict[str, Any]:
        resp = requests.post(
            graphql_url,
            headers=headers,
            json={"query": query, "variables": variables or {}},
            timeout=60,
        )
        try:
            data = resp.json()
        except Exception as e:
            raise ConfigFieldsError(f"Shopify GraphQL returned non-JSON response: HTTP {resp.status_code}") from e

        if resp.status_code >= 400:
            raise ConfigFieldsError(f"Shopify GraphQL HTTP {resp.status_code}: {data}")
        if data.get("errors"):
            raise ConfigFieldsError(f"Shopify GraphQL errors: {data['errors']}")
        if "data" not in data:
            raise ConfigFieldsError(f"Shopify GraphQL response missing data: {data}")
        return data["data"]

    return gql


Q_METAFIELD_DEFS = """
query MetafieldDefinitions($ownerType: MetafieldOwnerType!, $first: Int!, $after: String) {
  metafieldDefinitions(ownerType: $ownerType, first: $first, after: $after) {
    pageInfo { hasNextPage endCursor }
    nodes {
      id
      name
      namespace
      key
      type { name }
      ownerType
    }
  }
}
"""

Q_METAOBJECT_DEFS = """
query MetaobjectDefinitions($first: Int!, $after: String) {
  metaobjectDefinitions(first: $first, after: $after) {
    pageInfo { hasNextPage endCursor }
    nodes {
      id
      name
      type
      fieldDefinitions {
        name
        key
        required
        type { name }
      }
    }
  }
}
"""


def _fetch_all_metafield_definitions(gql, owner_type: str, page_size: int) -> List[Dict[str, Any]]:
    out: List[Dict[str, Any]] = []
    after = None
    while True:
        d = gql(Q_METAFIELD_DEFS, {"ownerType": owner_type, "first": page_size, "after": after})
        conn = d["metafieldDefinitions"]
        out.extend(conn["nodes"])
        if not conn["pageInfo"]["hasNextPage"]:
            break
        after = conn["pageInfo"]["endCursor"]
    return out


def _fetch_all_metaobject_definitions(gql, page_size: int) -> List[Dict[str, Any]]:
    out: List[Dict[str, Any]] = []
    after = None
    while True:
        d = gql(Q_METAOBJECT_DEFS, {"first": page_size, "after": after})
        conn = d["metaobjectDefinitions"]
        out.extend(conn["nodes"])
        if not conn["pageInfo"]["hasNextPage"]:
            break
        after = conn["pageInfo"]["endCursor"]
    return out


def _ensure_header(ws) -> List[str]:
    vals = ws.get_all_values()
    if not vals or len(vals[0]) == 0:
        _with_sheets_retry(
            lambda: ws.append_row(EXPECTED_HEADERS, value_input_option="RAW"),
            action="cfg_fields.append_header",
            retry_5xx=False,
        )
        return EXPECTED_HEADERS[:]

    header = [str(h or "").strip() for h in vals[0]]
    missing = [h for h in EXPECTED_HEADERS if h not in header]
    if missing:
        raise ConfigFieldsError(f"Cfg__Fields header missing columns: {missing}. Please fix header first.")
    return header


def _cfg_data_type_from_shopify_type_name(shopify_type_name: str) -> str:
    t = (shopify_type_name or "").strip()
    return t if t else "string"


def _make_append_row(payload: Dict[str, Any], header: List[str], col_idx: Dict[str, int]) -> List[str]:
    row = [""] * len(header)
    for k, v in payload.items():
        if k in col_idx:
            row[col_idx[k]] = "" if v is None else str(v)
    return row


def _col_letter(col_num_1_based: int) -> str:
    return rowcol_to_a1(1, col_num_1_based).replace("1", "")


def _normalize_product_base_url(value: str, key_name: str) -> str:
    """
    Normalize product base URLs read from Cfg__account_id.

    Expected examples:
    - ADMIN_PRODUCT_BASE_URL: https://admin.shopify.com/store/apollolift-us/products/
    - STOREFRONT_PRODUCT_BASE_URL: https://www.apolloliftus.com/products/
    """
    v = str(value or "").strip()
    if not v:
        raise ConfigFieldsError(f"Cfg__account_id missing required account config key: {key_name}")
    return v.rstrip("/") + "/"


def _normalize_site_root_url(value: str, key_name: str) -> str:
    """
    Normalize a site/admin root URL without a trailing slash.

    Expected examples:
    - STOREFRONT_BASE_URL: https://www.apolloliftus.com
    - ADMIN_BASE_URL: https://admin.shopify.com/store/apollolift-us
    """
    v = str(value or "").strip()
    if not v:
        raise ConfigFieldsError(f"Cfg__account_id missing required account config key: {key_name}")
    return v.rstrip("/")


def _build_core_fixed_rows(account_cfg: Dict[str, str]) -> List[Dict[str, Any]]:
    """
    Build CORE_FIXED rows with site-specific URLs from Cfg__account_id.

    No storefront/admin product or Collection URL is hardcoded here.
    """
    admin_product_base_url = _normalize_product_base_url(
        account_cfg.get("ADMIN_PRODUCT_BASE_URL", ""),
        "ADMIN_PRODUCT_BASE_URL",
    )
    storefront_product_base_url = _normalize_product_base_url(
        account_cfg.get("STOREFRONT_PRODUCT_BASE_URL", ""),
        "STOREFRONT_PRODUCT_BASE_URL",
    )
    admin_collection_base_url = (
        _normalize_site_root_url(account_cfg.get("ADMIN_BASE_URL", ""), "ADMIN_BASE_URL")
        + "/collections/"
    )
    storefront_collection_base_url = (
        _normalize_site_root_url(account_cfg.get("STOREFRONT_BASE_URL", ""), "STOREFRONT_BASE_URL")
        + "/collections/"
    )

    replacements = {
        "{ADMIN_PRODUCT_BASE_URL}": admin_product_base_url,
        "{STOREFRONT_PRODUCT_BASE_URL}": storefront_product_base_url,
        "{ADMIN_COLLECTION_BASE_URL}": admin_collection_base_url,
        "{STOREFRONT_COLLECTION_BASE_URL}": storefront_collection_base_url,
    }

    out: List[Dict[str, Any]] = []
    for row in CORE_FIXED:
        new_row = dict(row)
        expr = str(new_row.get("expr", "") or "")
        for token, value in replacements.items():
            expr = expr.replace(token, value)
        new_row["expr"] = expr
        out.append(new_row)
    return out


def _sync_cfg_fields(ws, mf_defs: List[Dict[str, Any]], mo_defs: List[Dict[str, Any]], account_cfg: Dict[str, str]) -> Dict[str, Any]:
    """
    Sync Cfg__Fields against the PBS gold standard.

    Gold-standard behavior kept:
    - CORE / METAFIELD / METAOBJECT_REF row shape follows PBS notebook.
    - Metafield expr is MF_VALUE("namespace","key").
    - Metafield field_type is RAW.
    - Metafield source_type is METAFIELD.
    - PK remains entity_type + field_key.
    - Missing rows are appended.
    - A/B formulas are rewritten.

    Stability restore added:
    - Existing generated rows whose ALLOWED_COLS differ from PBS gold standard are corrected in place.
    - Existing generated metafield rows whose namespace contains "shopify" are deleted.
    - Manual columns outside the per-row managed payload are not touched.
    """
    header = _ensure_header(ws)
    col_idx = {h: i for i, h in enumerate(header)}

    def get_cell(row_list: List[str], col_name: str) -> str:
        i = col_idx.get(col_name)
        if i is None or i >= len(row_list):
            return ""
        return str(row_list[i] or "").strip()

    all_vals = ws.get_all_values()
    existing_pks = set()
    existing_row_by_pk: Dict[str, int] = {}
    rows_to_delete: List[int] = []

    if len(all_vals) >= 2:
        for row_num, r in enumerate(all_vals[1:], start=2):
            et = get_cell(r, "entity_type")
            fk = get_cell(r, "field_key")
            ns = get_cell(r, "namespace")
            source_type = get_cell(r, "source_type")

            # Rows generated from Shopify metafield definitions with blocked namespace
            # must not remain in Cfg__Fields under the confirmed rule.
            if (
                ns
                and namespace_blocked(ns)
                and (fk.startswith("mf.") or fk.startswith("v_mf."))
                and source_type in {"METAFIELD", "SHOPIFY_METAFIELD_DEFINITION", ""}
            ):
                rows_to_delete.append(row_num)
                continue

            if et and fk:
                pk = f"{et}||{fk}"
                existing_pks.add(pk)
                # Keep the first occurrence as the canonical row; duplicate PKs are not created by this job.
                existing_row_by_pk.setdefault(pk, row_num)

    desired_by_pk: Dict[str, Dict[str, Any]] = {}
    desired_order: List[str] = []

    def add_desired(payload: Dict[str, Any]) -> None:
        et = str(payload.get("entity_type", "") or "").strip()
        fk = str(payload.get("field_key", "") or "").strip()
        if not et or not fk:
            return
        pk = f"{et}||{fk}"
        if pk in desired_by_pk:
            return
        slim = {k: payload.get(k, "") for k in BASE_MANAGED_COLS}
        for optional_col in OPTIONAL_MANAGED_COLS:
            if optional_col in payload:
                slim[optional_col] = payload.get(optional_col, "")
        desired_by_pk[pk] = slim
        desired_order.append(pk)

    # CORE_FIXED — PBS gold standard plus Media/File and Tags Split overlays,
    # with site-specific URLs from Cfg__account_id.
    for x in _build_core_fixed_rows(account_cfg):
        payload = {
            "display_name": x["display_name"],
            "entity_type": x["entity_type"],
            "field_key": x["field_key"],
            "expr": x.get("expr", ""),
            "field_type": x.get("field_type", "RAW"),
            "data_type": x.get("data_type", "string"),
            "source_type": x.get("source_type", "CORE"),
            "namespace": x.get("namespace", ""),
            "key": x.get("key", ""),
        }
        for optional_col in OPTIONAL_MANAGED_COLS:
            if optional_col in x:
                payload[optional_col] = x.get(optional_col, "")
        add_desired(payload)

    owner_to_entity = {
        "PRODUCT": "PRODUCT",
        "PRODUCTVARIANT": "VARIANT",
        "COLLECTION": "COLLECTION",
        "PAGE": "PAGE",
        "ORDER": "ORDER",
        "CUSTOMER": "CUSTOMER",
    }

    skipped_shopify_ns = 0
    for m in mf_defs:
        entity = owner_to_entity.get(m.get("ownerType", ""), m.get("ownerType", ""))
        ns = (m.get("namespace") or "").strip()
        k = (m.get("key") or "").strip()

        if namespace_blocked(ns):
            skipped_shopify_ns += 1
            continue

        shopify_t = ((m.get("type") or {}).get("name") or "").strip()
        internal = f"v_mf.{ns}.{k}" if entity == "VARIANT" else f"mf.{ns}.{k}"

        add_desired({
            "display_name": m.get("name") or internal,
            "entity_type": entity,
            "field_key": internal,
            "expr": f'MF_VALUE("{ns}","{k}")',
            "field_type": "RAW",
            "data_type": _cfg_data_type_from_shopify_type_name(shopify_t),
            "source_type": "METAFIELD",
            "namespace": ns,
            "key": k,
        })

    skipped_shopify_mo_type = 0
    for d in mo_defs:
        mo_type = (d.get("type") or "").strip()
        mo_name = (d.get("name") or mo_type).strip()

        if namespace_blocked(mo_type):
            skipped_shopify_mo_type += 1
            continue

        for f in (d.get("fieldDefinitions") or []):
            f_key = (f.get("key") or "").strip()
            f_name = (f.get("name") or f_key).strip()
            shopify_t = ((f.get("type") or {}).get("name") or "").strip()
            internal = f"mo.{mo_type}.{f_key}"

            add_desired({
                "display_name": f"{mo_name} · {f_name}",
                "entity_type": "METAOBJECT_ENTRY",
                "field_key": internal,
                "expr": f'MO_FIELD("{f_key}")',
                "field_type": shopify_t,
                "data_type": _cfg_data_type_from_shopify_type_name(shopify_t),
                "source_type": "METAOBJECT_REF",
                "namespace": mo_type,
                "key": f_key,
            })

    # Delete blocked Shopify namespace rows first, bottom-up.
    rows_deleted_blocked_namespace = 0
    for row_num in sorted(rows_to_delete, reverse=True):
        _with_sheets_retry(
            lambda rn=row_num: ws.delete_rows(rn),
            action=f"cfg_fields.delete_row:{row_num}",
            retry_5xx=False,
        )
        rows_deleted_blocked_namespace += 1

    # Reload after deletes so row numbers are correct.
    all_vals = ws.get_all_values()
    existing_pks = set()
    existing_row_by_pk = {}
    if len(all_vals) >= 2:
        for row_num, r in enumerate(all_vals[1:], start=2):
            et = get_cell(r, "entity_type")
            fk = get_cell(r, "field_key")
            if et and fk:
                pk = f"{et}||{fk}"
                existing_pks.add(pk)
                existing_row_by_pk.setdefault(pk, row_num)

    rows_to_append: List[List[str]] = []
    for pk in desired_order:
        if pk not in existing_pks:
            rows_to_append.append(_make_append_row(desired_by_pk[pk], header, col_idx))

    # Restore existing managed rows to PBS gold shape.
    # Only ALLOWED_COLS are touched; manual columns remain intact.
    updates = []
    rows_restored_gold_standard = 0
    cells_restored_gold_standard = 0

    for pk in desired_order:
        row_num = existing_row_by_pk.get(pk)
        if not row_num:
            continue
        desired = desired_by_pk[pk]
        current = all_vals[row_num - 1] if row_num - 1 < len(all_vals) else []
        row_changed = False
        for col_name, desired_value in desired.items():
            if col_name not in col_idx:
                continue
            c_idx = col_idx[col_name]
            cur = str(current[c_idx] if c_idx < len(current) else "")
            want = "" if desired_value is None else str(desired_value)
            if cur != want:
                updates.append({
                    "range": rowcol_to_a1(row_num, c_idx + 1),
                    "values": [[want]],
                })
                cells_restored_gold_standard += 1
                row_changed = True
        if row_changed:
            rows_restored_gold_standard += 1

    print(f"Existing PKs: {len(existing_pks)}")
    print(f"New rows to append: {len(rows_to_append)}")
    print(f"Rows restored to PBS gold standard: {rows_restored_gold_standard}")
    print(f"Cells restored to PBS gold standard: {cells_restored_gold_standard}")
    print(f"Deleted existing rows due to namespace contains 'shopify': {rows_deleted_blocked_namespace}")
    print(f"Skipped metafieldDefinitions due to namespace contains 'shopify': {skipped_shopify_ns}")
    print(f"Skipped metaobjectDefinitions due to type contains 'shopify': {skipped_shopify_mo_type}")

    if updates:
        _with_sheets_retry(
            lambda: ws.batch_update(updates, value_input_option="RAW"),
            action="cfg_fields.batch_update",
            retry_5xx=True,
        )

    if rows_to_append:
        _with_sheets_retry(
            lambda: ws.append_rows(
                rows_to_append,
                value_input_option="RAW",
                insert_data_option="INSERT_ROWS",
            ),
            action="cfg_fields.append_rows",
            retry_5xx=False,
        )

    all_vals_after = ws.get_all_values()
    last_row = len(all_vals_after)

    if last_row >= 2:
        col_field_handle = col_idx["field_handle"] + 1
        col_field_id = col_idx["field_id"] + 1
        col_entity = col_idx["entity_type"] + 1
        col_display = col_idx["display_name"] + 1
        col_field_key = col_idx["field_key"] + 1

        l_handle = _col_letter(col_field_handle)
        l_id = _col_letter(col_field_id)
        l_entity = _col_letter(col_entity)
        l_disp = _col_letter(col_display)
        l_fk = _col_letter(col_field_key)

        handle_formulas = []
        id_formulas = []
        for r in range(2, last_row + 1):
            handle_formulas.append([f'={l_entity}{r}&"|"&{l_disp}{r}'])
            id_formulas.append([f'={l_entity}{r}&"|"&{l_fk}{r}'])

        _with_sheets_retry(
            lambda: ws.update(
                values=handle_formulas,
                range_name=f"{l_handle}2:{l_handle}{last_row}",
                value_input_option="USER_ENTERED",
            ),
            action="cfg_fields.update_field_handle_formulas",
            retry_5xx=True,
        )
        _with_sheets_retry(
            lambda: ws.update(
                values=id_formulas,
                range_name=f"{l_id}2:{l_id}{last_row}",
                value_input_option="USER_ENTERED",
            ),
            action="cfg_fields.update_field_id_formulas",
            retry_5xx=True,
        )

    print(f"Done. Sheet rows now: {last_row}")

    return {
        "existing_pks": len(existing_pks),
        "rows_appended": len(rows_to_append),
        "rows_restored_gold_standard": rows_restored_gold_standard,
        "cells_restored_gold_standard": cells_restored_gold_standard,
        "rows_deleted_blocked_namespace": rows_deleted_blocked_namespace,
        "sheet_rows_now": last_row,
        "skipped_metafield_definitions_shopify_namespace": skipped_shopify_ns,
        "skipped_metaobject_definitions_shopify_type": skipped_shopify_mo_type,
        "core_fixed_registry_rows": len(CORE_FIXED),
        "media_file_fixed_rows": len(MEDIA_FILE_FIXED),
    }

def run(
    SITE_CODE: str,
    JOB_NAME: str,
    CONSOLE_CORE_URL: str,
    GSHEET_SA_VALUE: str,
    SHOPIFY_ACCESS_TOKEN: str,
    TAB_CFG_ACCOUNT_ID: str = "Cfg__account_id",
    TAB_CFG_SITES: str = "Cfg__Sites",
    CONFIG_SHEET_LABEL: str = "config",
    RUNLOG_SHEET_LABEL: str = "runlog_sheet",
    WORKSHEET_NAME: str = "Cfg__Fields",
    MF_OWNER_TYPES: Optional[List[str]] = None,
    TZ_NAME: str = "Asia/Shanghai",
    RUN_ID: Optional[str] = None,
) -> Dict[str, Any]:
    if not SITE_CODE:
        raise ConfigFieldsError("SITE_CODE is required.")
    if JOB_NAME != "config_fields":
        raise ConfigFieldsError(f"JOB_NAME must be config_fields, got: {JOB_NAME}")
    if not CONSOLE_CORE_URL:
        raise ConfigFieldsError("CONSOLE_CORE_URL is required.")
    if not _clean_str(GSHEET_SA_VALUE):
        raise ConfigFieldsError("GSHEET_SA_VALUE is required.")
    if not _clean_str(SHOPIFY_ACCESS_TOKEN):
        raise ConfigFieldsError("SHOPIFY_ACCESS_TOKEN is required.")

    run_id = RUN_ID or str(uuid.uuid4())
    owner_types = MF_OWNER_TYPES or DEFAULT_MF_OWNER_TYPES[:]

    print(f"=== {JOB_NAME} start ===")
    print(f"SITE_CODE={SITE_CODE}")
    print(f"RUN_ID={run_id}")
    print(f"CONFIG_SHEET_LABEL={CONFIG_SHEET_LABEL}")
    print(f"WORKSHEET_NAME={WORKSHEET_NAME}")
    print(f"MF_OWNER_TYPES={owner_types}")

    gc = _build_gspread_client_from_value(GSHEET_SA_VALUE)
    console_sh = gc.open_by_url(CONSOLE_CORE_URL)

    account_cfg = _read_account_config(console_sh, TAB_CFG_ACCOUNT_ID, SITE_CODE)

    config_route = _read_site_route(console_sh, TAB_CFG_SITES, SITE_CODE, CONFIG_SHEET_LABEL)
    config_sheet_url = config_route["sheet_url"]

    print("Console Core loaded.")
    print(f"SHOP_DOMAIN={account_cfg['SHOP_DOMAIN']}")
    print(f"SHOPIFY_API_VERSION={account_cfg['SHOPIFY_API_VERSION']}")
    print(f"Config sheet route: label={CONFIG_SHEET_LABEL}, url={config_sheet_url}")

    cfg_sh = gc.open_by_url(config_sheet_url)
    cfg_ws = _require_worksheet(cfg_sh, WORKSHEET_NAME)

    gql = _build_shopify_client(
        shop_domain=account_cfg["SHOP_DOMAIN"],
        api_version=account_cfg["SHOPIFY_API_VERSION"],
        access_token=SHOPIFY_ACCESS_TOKEN,
    )

    mf_defs: List[Dict[str, Any]] = []
    mf_counts_by_owner = {}
    for ot in owner_types:
        rows = _fetch_all_metafield_definitions(gql, ot, DEFAULT_PAGE_SIZE)
        mf_counts_by_owner[ot] = len(rows)
        mf_defs.extend(rows)
        print(f"metafieldDefinitions ownerType={ot}: {len(rows)}")

    mo_defs = _fetch_all_metaobject_definitions(gql, DEFAULT_PAGE_SIZE)
    print(f"metafieldDefinitions total: {len(mf_defs)}")
    print(f"metaobjectDefinitions: {len(mo_defs)}")

    sync_summary = _sync_cfg_fields(cfg_ws, mf_defs, mo_defs, account_cfg)

    result = {
        "ok": True,
        "job_name": JOB_NAME,
        "site_code": SITE_CODE,
        "run_id": run_id,
        "ts": _now_cn_like(),
        "targets": {
            "console_core_url": CONSOLE_CORE_URL,
            "config_sheet_url": config_sheet_url,
            "worksheet_name": WORKSHEET_NAME,
            "runlog_sheet_label": RUNLOG_SHEET_LABEL,
        },
        "summary": {
            "metafield_definitions_total": len(mf_defs),
            "metafield_definitions_by_owner": mf_counts_by_owner,
            "metaobject_definitions": len(mo_defs),
            **sync_summary,
        },
        "warnings": [],
    }

    print("=== result summary ===")
    print(json.dumps(result["summary"], ensure_ascii=False, indent=2))
    print(f"=== {JOB_NAME} done ===")
    return result
