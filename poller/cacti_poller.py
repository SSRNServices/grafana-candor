#!/usr/bin/env python3
"""Production Cacti graph_xport.php -> InfluxDB v2 metrics poller with auto-discovery."""

from __future__ import annotations

import csv
import hashlib
import html
import io
import logging
import math
import os
import posixpath
import random
import re
import signal
import sys
import threading
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from typing import Any
from urllib.parse import urljoin, urlsplit, urlunsplit
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

import requests
from requests.adapters import HTTPAdapter
import urllib3
import yaml
from dateutil import parser as date_parser
from influxdb_client import InfluxDBClient, Point, WritePrecision
from influxdb_client.client.exceptions import InfluxDBError
from influxdb_client.client.write_api import SYNCHRONOUS

TRANSIENT_HTTP_STATUSES = {429, 500, 502, 503, 504}
INVALID_NUMERIC_TOKENS = {"", "nan", "-nan", "+nan", "inf", "-inf", "+inf", "null", "none", "n/a", "u", "unknown"}
HTML_PREFIX_RE = re.compile(r"^\s*(?:<!doctype|<html|<head|<body|<script|<form|<div)", re.IGNORECASE)
CSRF_INPUT_PATTERNS = (
    re.compile(
        r'<input[^>]*name=["\']__csrf_magic["\'][^>]*value=["\']([^"\']+)["\']',
        re.IGNORECASE | re.DOTALL,
    ),
    re.compile(
        r'<input[^>]*value=["\']([^"\']+)["\'][^>]*name=["\']__csrf_magic["\']',
        re.IGNORECASE | re.DOTALL,
    ),
)
CSRF_JS_PATTERN = re.compile(r'var\s+csrfMagicToken\s*=\s*["\']([^"\']+)["\']', re.IGNORECASE)
LOGIN_FORM_BLOCK_PATTERN = re.compile(
    r'<form\b([^>]*)>((?:(?!</form>).)*?(?:name=["\']login_username["\']|name=["\']action["\'][^>]*value=["\']login["\']|value=["\']login["\'][^>]*name=["\']action["\'])(?:(?!</form>).)*?)</form>',
    re.IGNORECASE | re.DOTALL,
)
FORM_ACTION_ATTR_PATTERN = re.compile(r'\baction=["\']([^"\']*)["\']', re.IGNORECASE)
INPUT_TAG_PATTERN = re.compile(r"<input\b([^>]*)/?>", re.IGNORECASE | re.DOTALL)
ATTR_PAIR_PATTERN = re.compile(r'([a-zA-Z_:][\w:.-]*)\s*=\s*["\']([^"\']*)["\']')
LOGIN_FIELD_PATTERN = re.compile(r'name=["\']login_username["\']', re.IGNORECASE)
LOGIN_ACTION_PATTERN = re.compile(
    r'(?:name=["\']action["\'][^>]*value=["\']login["\']|value=["\']login["\'][^>]*name=["\']action["\'])',
    re.IGNORECASE | re.DOTALL,
)
LOGIN_ERROR_PATTERN = re.compile(
    r"invalid\s+user\s*name\s*/?\s*password|authentication\s+failed|access\s+denied|permission\s+denied",
    re.IGNORECASE,
)
TREE_FOLDER_PATTERN = re.compile(
    r'gFld\(\s*"([^"]+)"\s*,\s*"graph_view\.php\?action=tree&(?:amp;)?tree_id=(\d+)',
    re.IGNORECASE,
)
GRAPH_IMG_PATTERN = re.compile(
    r'graph\.php\?[^"\']*local_graph_id=(\d+)[^"\']*["\'][^>]*>\s*<img\b([^>]*)>',
    re.IGNORECASE | re.DOTALL,
)
GRAPH_ID_ONLY_PATTERN = re.compile(r'local_graph_id=(\d+)', re.IGNORECASE)
IGNORED_ALT_TITLES = {"zoom graph", "graph source/properties", "csv export", "export to csv"}
SANITIZE_RE = re.compile(r"[^a-z0-9]+")
WHITESPACE_RE = re.compile(r"\s+")
DEFAULT_EXCLUDE_TITLE_PATTERNS = (
    r"(?i)\bfree\b",
    r"(?i)\bunused\b",
    r"(?i)\bshutdown\b",
    r"(?i)query_ifAlias",
)
REALTIME_CURRENT_IN_RE = re.compile(
    r"inbound[^0-9]*current\s*:?\s*([0-9]+(?:\.[0-9]+)?)\s*([kmgt]?)b?p?s?",
    re.IGNORECASE,
)
REALTIME_CURRENT_OUT_RE = re.compile(
    r"outbound[^0-9]*current\s*:?\s*([0-9]+(?:\.[0-9]+)?)\s*([kmgt]?)b?p?s?",
    re.IGNORECASE,
)
SI_MULTIPLIERS = {"": 1.0, "k": 1_000.0, "m": 1_000_000.0, "g": 1_000_000_000.0, "t": 1_000_000_000_000.0}
INFLUX_WRITE_BATCH_SIZE = 5000


class CactiAuthError(RuntimeError):
    """Raised when authentication to Cacti fails."""


class SessionExpiredError(RuntimeError):
    """Raised when Cacti returns a login/HTML page instead of CSV data."""


class StructuredFormatter(logging.Formatter):
    """Compact ISO-8601 UTC logfmt-style formatter for Docker logs."""

    def format(self, record: logging.LogRecord) -> str:
        ts = datetime.fromtimestamp(record.created, tz=timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
        msg = record.getMessage().replace('"', '\\"')
        parts = [f"{ts}", f"level={record.levelname}", f"logger={record.name}", f'msg="{msg}"']
        extra_fields = getattr(record, "fields", None)
        if isinstance(extra_fields, dict):
            for key, value in extra_fields.items():
                text = str(value).replace('"', '\\"')
                if " " in text or "=" in text or text == "":
                    parts.append(f'{key}="{text}"')
                else:
                    parts.append(f"{key}={text}")
        if record.exc_info:
            parts.append(f'exc="{self.formatException(record.exc_info).replace(chr(10), " | ")}"')
        return " ".join(parts)


def setup_logging(level_name: str) -> logging.Logger:
    level = getattr(logging, level_name.upper(), logging.INFO)
    handler = logging.StreamHandler(sys.stdout)
    handler.setFormatter(StructuredFormatter())
    root = logging.getLogger()
    root.handlers.clear()
    root.addHandler(handler)
    root.setLevel(level)
    return logging.getLogger("cacti_poller")


def parse_bool(value: str | None, default: bool = True) -> bool:
    if value is None or value.strip() == "":
        return default
    lowered = value.strip().lower()
    if lowered in {"1", "true", "yes", "on"}:
        return True
    if lowered in {"0", "false", "no", "off"}:
        return False
    raise ValueError(f"Invalid boolean value: {value!r}")


def require_env(name: str) -> str:
    val = os.getenv(name, "").strip()
    if not val:
        raise ValueError(f"Missing required environment variable: {name}")
    return val


def normalize_cacti_base_url(raw_url: str) -> str:
    """Normalize CACTI_BASE_URL to the root Cacti directory without query/fragment/.php filename."""
    parts = urlsplit(raw_url.strip())
    if parts.scheme.lower() not in {"http", "https"} or not parts.netloc:
        raise ValueError(f"CACTI_BASE_URL must be a valid http:// or https:// URL, got: {raw_url!r}")

    path = parts.path.rstrip("/")
    if path and posixpath.basename(path).lower().endswith(".php"):
        path = posixpath.dirname(path)
        if path == "/":
            path = ""
    path = path.rstrip("/")

    return urlunsplit((parts.scheme.lower(), parts.netloc, path, "", "")).rstrip("/")


@dataclass(frozen=True)
class DiscoveryFilters:
    exclude_title_patterns: tuple[str, ...] = DEFAULT_EXCLUDE_TITLE_PATTERNS
    skip_idle_ports: bool = True
    min_active_bps: float = 1000.0
    idle_recheck_seconds: int = 1800

    def compile_patterns(self) -> tuple[re.Pattern[str], ...]:
        return tuple(re.compile(pat) for pat in self.exclude_title_patterns)


@dataclass(frozen=True)
class DeviceTarget:
    name: str
    ip: str
    site: str
    unit_multiplier: float = 1.0
    enabled: bool = True
    rra_id: int = 0
    realtime: bool = False
    exclude_title_patterns: tuple[str, ...] = DEFAULT_EXCLUDE_TITLE_PATTERNS
    skip_idle_ports: bool = True
    min_active_bps: float = 1000.0
    idle_recheck_seconds: int = 1800


@dataclass(frozen=True)
class GraphTarget:
    local_graph_id: int
    name: str
    site: str
    unit_multiplier: float = 1.0
    rra_id: int = 0
    device: str | None = None
    device_ip: str | None = None
    port_name: str | None = None
    realtime: bool = False
    skip_idle_ports: bool = True
    min_active_bps: float = 1000.0
    idle_recheck_seconds: int = 1800


@dataclass(frozen=True)
class Settings:
    cacti_base_url: str
    cacti_username: str
    cacti_password: str
    cacti_verify_ssl: bool
    poll_interval_seconds: int
    realtime_poll_interval_seconds: int
    discovery_interval_seconds: int
    discovery_tree_id: int
    poll_workers: int
    lookback_seconds: int
    http_timeout_seconds: int
    cacti_timezone: ZoneInfo
    influx_url: str
    influx_token: str
    influx_org: str
    influx_bucket: str
    config_path: str
    log_level: str

    @classmethod
    def from_env(cls) -> "Settings":
        tz_name = os.getenv("CACTI_TIMEZONE", "UTC").strip() or "UTC"
        try:
            tz = ZoneInfo(tz_name)
        except ZoneInfoNotFoundError as exc:
            raise ValueError(f"Invalid CACTI_TIMEZONE {tz_name!r}") from exc

        poll_interval = int(os.getenv("POLL_INTERVAL_SECONDS", "60"))
        realtime_poll_interval = int(os.getenv("REALTIME_POLL_INTERVAL_SECONDS", "5"))
        discovery_interval = int(os.getenv("DISCOVERY_INTERVAL_SECONDS", "900"))
        discovery_tree_id = int(os.getenv("DISCOVERY_TREE_ID", "2"))
        poll_workers = int(os.getenv("POLL_WORKERS", "8"))
        lookback = int(os.getenv("LOOKBACK_SECONDS", "300"))
        timeout = int(os.getenv("HTTP_TIMEOUT_SECONDS", "30"))
        if poll_interval < 5:
            raise ValueError("POLL_INTERVAL_SECONDS must be >= 5")
        if realtime_poll_interval < 2:
            raise ValueError("REALTIME_POLL_INTERVAL_SECONDS must be >= 2")
        if discovery_interval < 60:
            raise ValueError("DISCOVERY_INTERVAL_SECONDS must be >= 60")
        if poll_workers < 1 or poll_workers > 32:
            raise ValueError("POLL_WORKERS must be between 1 and 32")
        if lookback < 60:
            raise ValueError("LOOKBACK_SECONDS must be >= 60")
        if timeout < 1:
            raise ValueError("HTTP_TIMEOUT_SECONDS must be >= 1")

        return cls(
            cacti_base_url=normalize_cacti_base_url(require_env("CACTI_BASE_URL")),
            cacti_username=require_env("CACTI_USERNAME"),
            cacti_password=require_env("CACTI_PASSWORD"),
            cacti_verify_ssl=parse_bool(os.getenv("CACTI_VERIFY_SSL"), default=True),
            poll_interval_seconds=poll_interval,
            realtime_poll_interval_seconds=realtime_poll_interval,
            discovery_interval_seconds=discovery_interval,
            discovery_tree_id=discovery_tree_id,
            poll_workers=poll_workers,
            lookback_seconds=lookback,
            http_timeout_seconds=timeout,
            cacti_timezone=tz,
            influx_url=os.getenv("INFLUX_URL", "http://influxdb:8086").strip().rstrip("/"),
            influx_token=require_env("INFLUX_TOKEN"),
            influx_org=require_env("INFLUX_ORG"),
            influx_bucket=require_env("INFLUX_BUCKET"),
            config_path=os.getenv("CONFIG_PATH", "/app/config.yml").strip(),
            log_level=os.getenv("LOG_LEVEL", "INFO").strip().upper(),
        )


def _parse_filters(raw_filters: Any, base: DiscoveryFilters) -> DiscoveryFilters:
    if not isinstance(raw_filters, dict):
        return base
    raw_patterns = raw_filters.get("exclude_title_patterns", base.exclude_title_patterns)
    if not isinstance(raw_patterns, (list, tuple)):
        raise ValueError("discovery_filters.exclude_title_patterns must be a list of regex strings")
    patterns = tuple(str(p) for p in raw_patterns if str(p).strip())
    # Validate regex syntax early
    for pat in patterns:
        re.compile(pat)
    skip_idle = bool(raw_filters.get("skip_idle_ports", base.skip_idle_ports))
    min_active = float(raw_filters.get("min_active_bps", base.min_active_bps))
    recheck = int(raw_filters.get("idle_recheck_seconds", base.idle_recheck_seconds))
    if min_active < 0:
        raise ValueError("min_active_bps must be >= 0")
    if recheck < 60:
        raise ValueError("idle_recheck_seconds must be >= 60")
    return DiscoveryFilters(
        exclude_title_patterns=patterns,
        skip_idle_ports=skip_idle,
        min_active_bps=min_active,
        idle_recheck_seconds=recheck,
    )


def _parse_graph_entry(
    entry: Any,
    idx: int,
    section: str,
    config_path: str,
    global_filters: DiscoveryFilters,
    realtime_graph_ids: set[int],
    default_realtime: bool = False,
) -> GraphTarget:
    if not isinstance(entry, dict):
        raise ValueError(f"{config_path}: {section}[{idx}] must be a mapping")
    if "local_graph_id" not in entry or "name" not in entry:
        raise ValueError(f"{config_path}: {section}[{idx}] requires 'local_graph_id' and 'name'")
    graph_id = int(entry["local_graph_id"])
    if graph_id <= 0:
        raise ValueError(f"{config_path}: {section}[{idx}].local_graph_id must be positive")
    name = str(entry["name"]).strip()
    if not name:
        raise ValueError(f"{config_path}: {section}[{idx}].name cannot be empty")
    site = str(entry.get("site", "default")).strip() or "default"
    unit_multiplier = float(entry.get("unit_multiplier", 1.0 if default_realtime else 8.0))
    rra_id = int(entry.get("rra_id", 0))
    device = str(entry["device"]).strip() if entry.get("device") else None
    device_ip = str(entry["device_ip"]).strip() if entry.get("device_ip") else None
    port_name = str(entry["port_name"]).strip() if entry.get("port_name") else None
    realtime = default_realtime or bool(entry.get("realtime", False)) or (graph_id in realtime_graph_ids)
    g_filters = _parse_filters(entry, global_filters)
    return GraphTarget(
        local_graph_id=graph_id,
        name=name,
        site=site,
        unit_multiplier=unit_multiplier,
        rra_id=rra_id,
        device=device,
        device_ip=device_ip,
        port_name=port_name,
        realtime=realtime,
        skip_idle_ports=False if default_realtime else g_filters.skip_idle_ports,
        min_active_bps=g_filters.min_active_bps,
        idle_recheck_seconds=g_filters.idle_recheck_seconds,
    )


def load_config(
    config_path: str,
) -> tuple[DiscoveryFilters, list[DeviceTarget], list[GraphTarget], list[GraphTarget], int | None, set[int], str]:
    """Load filters, devices, manual graphs, and priority_realtime_graphs from YAML."""
    with open(config_path, "rb") as fh:
        raw_bytes = fh.read()
    digest = hashlib.sha256(raw_bytes).hexdigest()
    data = yaml.safe_load(raw_bytes.decode("utf-8")) or {}

    global_filters = _parse_filters(data.get("discovery_filters"), DiscoveryFilters())

    raw_rt_ids = data.get("realtime_graph_ids") or []
    if not isinstance(raw_rt_ids, list):
        raise ValueError(f"{config_path}: expected 'realtime_graph_ids' to be a list of graph IDs")
    realtime_graph_ids: set[int] = set()
    for idx, val in enumerate(raw_rt_ids):
        gid = int(val)
        if gid <= 0:
            raise ValueError(f"{config_path}: realtime_graph_ids[{idx}] must be positive")
        realtime_graph_ids.add(gid)

    priority_graphs: list[GraphTarget] = []
    priority_interval_s: int | None = None
    raw_priority = data.get("priority_realtime_graphs")
    if isinstance(raw_priority, dict):
        if raw_priority.get("interval_seconds") is not None:
            priority_interval_s = int(raw_priority["interval_seconds"])
            if priority_interval_s < 2:
                raise ValueError(f"{config_path}: priority_realtime_graphs.interval_seconds must be >= 2")
        raw_pg_list = raw_priority.get("graphs") or []
        if not isinstance(raw_pg_list, list):
            raise ValueError(f"{config_path}: priority_realtime_graphs.graphs must be a list")
        for idx, entry in enumerate(raw_pg_list):
            priority_graphs.append(
                _parse_graph_entry(
                    entry,
                    idx,
                    "priority_realtime_graphs.graphs",
                    config_path,
                    global_filters,
                    realtime_graph_ids,
                    default_realtime=True,
                )
            )
    elif isinstance(raw_priority, list):
        for idx, entry in enumerate(raw_priority):
            priority_graphs.append(
                _parse_graph_entry(
                    entry,
                    idx,
                    "priority_realtime_graphs",
                    config_path,
                    global_filters,
                    realtime_graph_ids,
                    default_realtime=True,
                )
            )

    devices: list[DeviceTarget] = []
    raw_devices = data.get("devices") or []
    if not isinstance(raw_devices, list):
        raise ValueError(f"{config_path}: expected 'devices' to be a list")
    for idx, entry in enumerate(raw_devices):
        if not isinstance(entry, dict):
            raise ValueError(f"{config_path}: devices[{idx}] must be a mapping")
        name = str(entry.get("name", "")).strip()
        if not name:
            raise ValueError(f"{config_path}: devices[{idx}] requires 'name'")
        ip = str(entry.get("ip", "")).strip()
        site = str(entry.get("site", "default")).strip() or "default"
        unit_multiplier = float(entry.get("unit_multiplier", 1.0))
        enabled = bool(entry.get("enabled", True))
        rra_id = int(entry.get("rra_id", 0))
        realtime = bool(entry.get("realtime", False))
        dev_filters = _parse_filters(entry, global_filters)
        devices.append(
            DeviceTarget(
                name=name,
                ip=ip,
                site=site,
                unit_multiplier=unit_multiplier,
                enabled=enabled,
                rra_id=rra_id,
                realtime=realtime,
                exclude_title_patterns=dev_filters.exclude_title_patterns,
                skip_idle_ports=dev_filters.skip_idle_ports,
                min_active_bps=dev_filters.min_active_bps,
                idle_recheck_seconds=dev_filters.idle_recheck_seconds,
            )
        )

    graphs: list[GraphTarget] = []
    raw_graphs = data.get("graphs") or []
    if not isinstance(raw_graphs, list):
        raise ValueError(f"{config_path}: expected 'graphs' to be a list")
    for idx, entry in enumerate(raw_graphs):
        graphs.append(
            _parse_graph_entry(
                entry,
                idx,
                "graphs",
                config_path,
                global_filters,
                realtime_graph_ids,
                default_realtime=False,
            )
        )

    return global_filters, devices, graphs, priority_graphs, priority_interval_s, realtime_graph_ids, digest


def clean_port_name(
    raw_title: str,
    device_name: str | None = None,
    device_ip: str | None = None,
    graph_id: int | None = None,
) -> str:
    """Strip redundant switch/IP/'Traffic' prefixes and normalize whitespace into a concise port label."""
    title = html.unescape(raw_title or "").strip().strip("'\"")
    title = WHITESPACE_RE.sub(" ", title)

    if device_name:
        esc_name = re.escape(device_name.strip())
        # Remove "<device_name> - Traffic - " or "<device_name> - " prefix
        title = re.sub(rf"^{esc_name}\s*-\s*traffic\s*-\s*", "", title, flags=re.IGNORECASE)
        title = re.sub(rf"^{esc_name}\s*[-:]\s*", "", title, flags=re.IGNORECASE)
    if device_ip:
        esc_ip = re.escape(device_ip.strip())
        title = re.sub(rf"^{esc_ip}\s*[-:]\s*", "", title, flags=re.IGNORECASE)

    title = title.strip(" -:")
    title = WHITESPACE_RE.sub(" ", title)
    if not title:
        return f"Graph {graph_id}" if graph_id else "Unknown Port"
    return title


def sanitize_field_name(raw_name: str, used_keys: set[str]) -> str:
    """Convert a Cacti CSV column header into a clean, unique InfluxDB field key."""
    cleaned = SANITIZE_RE.sub("_", raw_name.strip().lower()).strip("_")
    if not cleaned:
        cleaned = "series"
    if cleaned[0].isdigit():
        cleaned = f"f_{cleaned}"
    candidate = cleaned
    suffix = 2
    while candidate in used_keys:
        candidate = f"{cleaned}_{suffix}"
        suffix += 1
    used_keys.add(candidate)
    return candidate


def parse_timestamp_utc(raw_value: str, default_tz: ZoneInfo) -> datetime:
    """Parse a Cacti CSV timestamp (epoch seconds or date string) into UTC."""
    text = raw_value.strip()
    if not text:
        raise ValueError("Empty timestamp")
    try:
        epoch = float(text)
        return datetime.fromtimestamp(epoch, tz=timezone.utc)
    except ValueError:
        pass
    dt = date_parser.parse(text)
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=default_tz)
    return dt.astimezone(timezone.utc)


def parse_numeric_value(raw_value: str) -> float | None:
    """Parse a numeric CSV cell, returning None for NaN/Inf/empty placeholders."""
    text = raw_value.strip()
    if text.lower() in INVALID_NUMERIC_TOKENS:
        return None
    try:
        num = float(text)
    except ValueError:
        return None
    if not math.isfinite(num):
        return None
    return num


def parse_cacti_csv(
    csv_text: str,
    target: GraphTarget,
    default_tz: ZoneInfo,
    min_timestamp: datetime | None = None,
) -> tuple[dict[str, str], list[Point], float]:
    """Parse Cacti graph_xport.php CSV output into (metadata, InfluxDB Points, peak_bps)."""
    cleaned_text = csv_text.lstrip("\ufeff")
    reader = csv.reader(io.StringIO(cleaned_text))

    metadata: dict[str, str] = {}
    header_row: list[str] | None = None
    header_row_idx = -1

    rows = list(reader)
    for idx, row in enumerate(rows):
        if not row or all(not cell.strip() for cell in row):
            continue
        first_cell = row[0].strip()
        first_lower = first_cell.lower()

        if first_lower in {"date", "timestamp", "time"} and len(row) >= 2:
            header_row = [cell.strip() for cell in row]
            header_row_idx = idx
            break

        if first_cell.endswith(":") and len(row) >= 2:
            key = first_cell[:-1].strip().lower().replace(" ", "_")
            value = ",".join(cell.strip() for cell in row[1:]).strip()
            if key:
                metadata[key] = value
        elif ":" in first_cell and len(row) == 1:
            key_part, value_part = first_cell.split(":", 1)
            key = key_part.strip().lower().replace(" ", "_")
            if key:
                metadata[key] = value_part.strip()

    if header_row is None:
        preview = cleaned_text[:200].replace("\r", "\\r").replace("\n", "\\n")
        raise ValueError(
            f"Could not locate 'Date' header row in graph_xport.php CSV response (body[:200]={preview!r})"
        )

    used_keys: set[str] = set()
    column_map: list[tuple[int, str]] = []
    for col_idx in range(1, len(header_row)):
        col_title = header_row[col_idx]
        if not col_title:
            continue
        field_key = sanitize_field_name(col_title, used_keys)
        column_map.append((col_idx, field_key))

    if not column_map:
        raise ValueError("No numeric series columns found in CSV header")

    # Resolve fallback port_name from CSV metadata Title if missing or placeholder
    resolved_port_name = target.port_name
    if (not resolved_port_name or resolved_port_name.startswith("Graph ")) and metadata.get("title"):
        resolved_port_name = clean_port_name(
            metadata["title"],
            device_name=target.device,
            device_ip=target.device_ip,
            graph_id=target.local_graph_id,
        )

    traffic_keys = {"inbound", "outbound", "traffic_in", "traffic_out"}
    has_traffic_cols = any(fk in traffic_keys for _, fk in column_map)

    points: list[Point] = []
    peak_bps = 0.0
    for row in rows[header_row_idx + 1 :]:
        if not row or len(row) < 2:
            continue
        raw_ts = row[0].strip()
        if not raw_ts:
            continue
        try:
            ts_utc = parse_timestamp_utc(raw_ts, default_tz)
        except (ValueError, OverflowError, OSError):
            continue

        fields: dict[str, float] = {}
        for col_idx, field_key in column_map:
            if col_idx >= len(row):
                continue
            val = parse_numeric_value(row[col_idx])
            if val is not None:
                scaled = val * target.unit_multiplier
                fields[field_key] = scaled
                if (has_traffic_cols and field_key in traffic_keys) or not has_traffic_cols:
                    abs_val = abs(scaled)
                    if abs_val > peak_bps:
                        peak_bps = abs_val

        if not fields:
            continue
        if min_timestamp is not None and ts_utc < min_timestamp:
            continue

        point = (
            Point("cacti_graph")
            .tag("graph_id", str(target.local_graph_id))
            .tag("graph_name", target.name)
            .tag("site", target.site)
            .time(ts_utc, WritePrecision.S)
        )
        if target.device:
            point = point.tag("device", target.device)
        if target.device_ip:
            point = point.tag("device_ip", target.device_ip)
        if resolved_port_name:
            point = point.tag("port_name", resolved_port_name)

        for field_key, value in fields.items():
            point = point.field(field_key, value)
        points.append(point)

    return metadata, points, peak_bps


def matches_device_folder(folder_title: str, device: DeviceTarget) -> bool:
    """Boundary-aware match to avoid false positives (e.g., 10.1.4.22 vs 10.1.4.222, oldSIFY vs SIFY)."""
    title = html.unescape(folder_title or "").strip()
    if device.ip:
        ip_pat = re.compile(rf"(?<![0-9.]){re.escape(device.ip)}(?![0-9.])")
        if ip_pat.search(title):
            return True
    name_pat = re.compile(rf"(?<![A-Za-z0-9]){re.escape(device.name)}(?![A-Za-z0-9])", re.IGNORECASE)
    return bool(name_pat.search(title))


class CactiClient:
    """Thread-safe HTTP client for Cacti 0.8.x/1.x with CSRF-aware auth and tree auto-discovery."""

    def __init__(self, settings: Settings, logger: logging.Logger, stop_event: threading.Event) -> None:
        self.base_url = settings.cacti_base_url
        self.username = settings.cacti_username
        self.password = settings.cacti_password
        self.verify_ssl = settings.cacti_verify_ssl
        self.timeout = settings.http_timeout_seconds
        self.logger = logger
        self.stop_event = stop_event
        self.session = requests.Session()
        self.session.verify = self.verify_ssl
        self.session.headers.update({"User-Agent": "candor-cacti-poller/2.0"})
        pool_size = max(25, settings.poll_workers + 17)
        adapter = HTTPAdapter(
            pool_connections=pool_size,
            pool_maxsize=pool_size,
            max_retries=0,
        )
        self.session.mount("http://", adapter)
        self.session.mount("https://", adapter)
        self._authenticated = False
        self._auth_generation = 0
        self._auth_lock = threading.Lock()

    def close(self) -> None:
        self.session.close()

    @staticmethod
    def _extract_csrf_token(page_html: str) -> str | None:
        for pattern in CSRF_INPUT_PATTERNS:
            match = pattern.search(page_html)
            if match:
                return html.unescape(match.group(1)).strip()
        js_match = CSRF_JS_PATTERN.search(page_html)
        if js_match:
            return html.unescape(js_match.group(1)).strip()
        return None

    @staticmethod
    def _looks_like_login_or_html(response: requests.Response) -> bool:
        if response.status_code in {401, 403}:
            return True
        content_type = response.headers.get("Content-Type", "").lower()
        body = response.text or ""
        if "text/html" in content_type or "application/xhtml" in content_type:
            return True
        if HTML_PREFIX_RE.search(body[:512]):
            return True
        head_lower = body[:2048].lower()
        if "login_username" in head_lower or "__csrf_magic" in head_lower:
            return True
        if "access denied" in head_lower:
            return True
        return False

    def _request_with_retry(
        self,
        method: str,
        url: str,
        max_attempts: int = 3,
        **kwargs: Any,
    ) -> requests.Response:
        last_exc: Exception | None = None
        for attempt in range(1, max_attempts + 1):
            if self.stop_event.is_set():
                raise RuntimeError("Shutdown requested during HTTP request")
            try:
                resp = self.session.request(method, url, timeout=self.timeout, **kwargs)
                if resp.status_code in TRANSIENT_HTTP_STATUSES and attempt < max_attempts:
                    delay = (2 ** (attempt - 1)) + random.uniform(0.1, 0.7)
                    self.logger.warning(
                        "Transient HTTP status from Cacti; retrying",
                        extra={"fields": {"status": resp.status_code, "attempt": attempt, "delay_s": f"{delay:.2f}"}},
                    )
                    self.stop_event.wait(delay)
                    continue
                return resp
            except (requests.ConnectionError, requests.Timeout, requests.exceptions.ChunkedEncodingError) as exc:
                last_exc = exc
                if attempt >= max_attempts:
                    break
                delay = (2 ** (attempt - 1)) + random.uniform(0.1, 0.7)
                self.logger.warning(
                    "Transient network error contacting Cacti; retrying",
                    extra={"fields": {"error": type(exc).__name__, "attempt": attempt, "delay_s": f"{delay:.2f}"}},
                )
                self.stop_event.wait(delay)
        raise RuntimeError(f"Cacti request failed after {max_attempts} attempts: {last_exc}") from last_exc

    @staticmethod
    def _parse_login_form(page_html: str, page_url: str) -> tuple[str, dict[str, str]]:
        """Extract the login form action URL and all hidden input fields (incl. __csrf_magic)."""
        hidden_inputs: dict[str, str] = {}
        post_url = page_url

        form_match = LOGIN_FORM_BLOCK_PATTERN.search(page_html)
        if form_match:
            form_attrs, form_body = form_match.group(1), form_match.group(2)
            action_match = FORM_ACTION_ATTR_PATTERN.search(form_attrs)
            if action_match and action_match.group(1).strip():
                post_url = urljoin(page_url, html.unescape(action_match.group(1).strip()))
            scan_html = form_body
        else:
            scan_html = page_html

        for input_match in INPUT_TAG_PATTERN.finditer(scan_html):
            attrs = {k.lower(): html.unescape(v) for k, v in ATTR_PAIR_PATTERN.findall(input_match.group(1))}
            input_type = attrs.get("type", "").strip().lower()
            input_name = attrs.get("name", "").strip()
            if input_type == "hidden" and input_name:
                hidden_inputs[input_name] = attrs.get("value", "")

        if "__csrf_magic" not in hidden_inputs:
            csrf_token = CactiClient._extract_csrf_token(page_html)
            if csrf_token:
                hidden_inputs["__csrf_magic"] = csrf_token

        return post_url, hidden_inputs

    @staticmethod
    def _has_login_form(page_html: str) -> bool:
        return bool(LOGIN_FIELD_PATTERN.search(page_html) or LOGIN_ACTION_PATTERN.search(page_html))

    def authenticate(self, expected_generation: int | None = None) -> None:
        """
        Thread-safe authentication via Cacti's graph_view.php endpoint.

        Uses graph_view.php instead of bare CACTI_BASE_URL (Apache 404 on /cacti)
        or index.php (admin console restricted for view-only users in Cacti 0.8.x).
        """
        with self._auth_lock:
            if expected_generation is not None and self._auth_generation != expected_generation and self._authenticated:
                return

            login_page_url = f"{self.base_url}/graph_view.php"
            self.logger.info("Authenticating with Cacti", extra={"fields": {"url": login_page_url}})
            page_resp = self._request_with_retry("GET", login_page_url, allow_redirects=True)
            page_resp.raise_for_status()
            page_html = page_resp.text or ""

            if not self._has_login_form(page_html):
                self._authenticated = True
                self._auth_generation += 1
                self.logger.info(
                    "No login form detected; proceeding with active session",
                    extra={"fields": {"url": page_resp.url}},
                )
                return

            post_url, hidden_inputs = self._parse_login_form(page_html, page_resp.url)
            csrf_present = "__csrf_magic" in hidden_inputs

            payload: dict[str, str] = dict(hidden_inputs)
            payload["action"] = "login"
            payload["login_username"] = self.username
            payload["login_password"] = self.password

            auth_resp = self._request_with_retry("POST", post_url, data=payload, allow_redirects=True)
            auth_resp.raise_for_status()
            auth_body = auth_resp.text or ""

            if LOGIN_FIELD_PATTERN.search(auth_body):
                self._authenticated = False
                raise CactiAuthError(
                    "Cacti login failed: login form returned after POST (verify CACTI_USERNAME and CACTI_PASSWORD)"
                )
            if LOGIN_ERROR_PATTERN.search(auth_body):
                self._authenticated = False
                raise CactiAuthError(
                    "Cacti login failed: invalid credentials or permission denied for graph_view.php"
                )

            self._authenticated = True
            self._auth_generation += 1
            self.logger.info(
                "Authenticated with Cacti successfully",
                extra={"fields": {"post_url": post_url, "csrf_present": csrf_present}},
            )

    def ensure_authenticated(self) -> int:
        if not self._authenticated:
            self.authenticate()
        return self._auth_generation

    def discover_device_graphs(
        self,
        devices: list[DeviceTarget],
        tree_id: int = 2,
        max_pages: int = 20,
    ) -> tuple[list[GraphTarget], int]:
        """Auto-discover non-excluded local_graph_ids and clean port names for enabled devices.

        Returns (discovered_targets, excluded_by_title_count).
        """
        enabled_devices = [d for d in devices if d.enabled]
        if not enabled_devices:
            return [], 0

        self.ensure_authenticated()
        tree_url = f"{self.base_url}/graph_view.php"
        resp = self._request_with_retry("GET", tree_url, params={"action": "tree", "tree_id": tree_id})
        if self._looks_like_login_or_html(resp) and self._has_login_form(resp.text or ""):
            self.authenticate()
            resp = self._request_with_retry("GET", tree_url, params={"action": "tree", "tree_id": tree_id})
        resp.raise_for_status()

        folders = TREE_FOLDER_PATTERN.findall(resp.text or "")
        discovered: list[GraphTarget] = []
        total_excluded = 0

        for device in enabled_devices:
            exclude_regexes = tuple(re.compile(pat) for pat in device.exclude_title_patterns)
            matched_trees = [
                (html.unescape(title).strip(), int(tid))
                for title, tid in folders
                if matches_device_folder(title, device)
            ]
            if not matched_trees:
                self.logger.warning(
                    "No matching Cacti tree found for device",
                    extra={"fields": {"device": device.name, "ip": device.ip, "root_tree_id": tree_id}},
                )
                continue

            device_graphs: dict[int, str] = {}
            for _folder_title, sub_tree_id in matched_trees:
                for page_num in range(1, max_pages + 1):
                    if self.stop_event.is_set():
                        break
                    page_resp = self._request_with_retry(
                        "GET",
                        tree_url,
                        params={
                            "action": "tree",
                            "tree_id": sub_tree_id,
                            "select_first": "true",
                            "page": page_num,
                        },
                    )
                    page_resp.raise_for_status()
                    page_html = page_resp.text or ""

                    new_on_page = 0
                    for gid_str, img_attrs in GRAPH_IMG_PATTERN.findall(page_html):
                        gid = int(gid_str)
                        attrs = {k.lower(): html.unescape(v) for k, v in ATTR_PAIR_PATTERN.findall(img_attrs)}
                        alt = attrs.get("alt", "").strip()
                        if alt.lower() in IGNORED_ALT_TITLES:
                            continue
                        if gid not in device_graphs:
                            device_graphs[gid] = alt
                            new_on_page += 1
                        elif not device_graphs[gid] and alt:
                            device_graphs[gid] = alt

                    # Catch any graph links without <img> alt tags
                    for gid_str in GRAPH_ID_ONLY_PATTERN.findall(page_html):
                        gid = int(gid_str)
                        if gid not in device_graphs:
                            device_graphs[gid] = ""
                            new_on_page += 1

                    if new_on_page == 0:
                        break

            # Build GraphTargets with clean, deduplicated port_name per device, applying exclude patterns
            used_port_names: set[str] = set()
            device_kept = 0
            device_excluded = 0
            for gid in sorted(device_graphs):
                raw_title = device_graphs[gid]
                port_name = clean_port_name(raw_title, device.name, device.ip, gid)
                full_name = html.unescape(raw_title).strip() or f"{device.name} - {port_name}"
                if exclude_regexes and any(
                    rx.search(raw_title) or rx.search(port_name) or rx.search(full_name)
                    for rx in exclude_regexes
                ):
                    device_excluded += 1
                    total_excluded += 1
                    continue

                if port_name.lower() in used_port_names:
                    port_name = f"{port_name} ({gid})"
                used_port_names.add(port_name.lower())
                device_kept += 1
                discovered.append(
                    GraphTarget(
                        local_graph_id=gid,
                        name=full_name,
                        site=device.site,
                        unit_multiplier=device.unit_multiplier,
                        rra_id=device.rra_id,
                        device=device.name,
                        device_ip=device.ip,
                        port_name=port_name,
                        realtime=device.realtime,
                        skip_idle_ports=device.skip_idle_ports,
                        min_active_bps=device.min_active_bps,
                        idle_recheck_seconds=device.idle_recheck_seconds,
                    )
                )

            self.logger.info(
                "Discovered switch ports from Cacti",
                extra={
                    "fields": {
                        "device": device.name,
                        "ip": device.ip,
                        "trees": ",".join(str(tid) for _, tid in matched_trees),
                        "ports_kept": device_kept,
                        "excluded_by_title": device_excluded,
                    }
                },
            )

        return discovered, total_excluded

    def fetch_graph_csv(self, target: GraphTarget, graph_start: int, graph_end: int) -> str:
        """Fetch CSV export from graph_xport.php, re-authenticating once on session expiry."""
        gen = self.ensure_authenticated()
        export_url = f"{self.base_url}/graph_xport.php"
        params = {
            "local_graph_id": target.local_graph_id,
            "rra_id": target.rra_id,
            "view_type": "tree",
            "graph_start": graph_start,
            "graph_end": graph_end,
        }

        for attempt in range(1, 3):
            resp = self._request_with_retry("GET", export_url, params=params, allow_redirects=True)
            if self._looks_like_login_or_html(resp):
                if attempt == 1:
                    self.logger.warning(
                        "Detected expired Cacti session; re-authenticating",
                        extra={"fields": {"graph_id": target.local_graph_id, "status": resp.status_code}},
                    )
                    self.authenticate(expected_generation=gen)
                    gen = self._auth_generation
                    continue
                raise SessionExpiredError(
                    f"Cacti returned HTML/login page for graph_id={target.local_graph_id} even after re-auth"
                )
            resp.raise_for_status()
            return resp.content.decode("utf-8-sig", errors="replace")

        raise SessionExpiredError(f"Failed to fetch CSV for graph_id={target.local_graph_id}")

    @staticmethod
    def _parse_realtime_bps_point(text: str, target: GraphTarget) -> Point | None:
        """Parse live bps readings from JSON or Cacti Realtime 'Current:' text (no double *8)."""
        stripped = (text or "").strip()
        if not stripped:
            return None

        in_bps: float | None = None
        out_bps: float | None = None

        if stripped.startswith("{"):
            try:
                import json

                payload = json.loads(stripped)
                if isinstance(payload, dict):
                    raw_in = payload.get("inbound", payload.get("in_bps", payload.get("traffic_in")))
                    raw_out = payload.get("outbound", payload.get("out_bps", payload.get("traffic_out")))
                    if raw_in is not None:
                        in_bps = float(raw_in)
                    if raw_out is not None:
                        out_bps = float(raw_out)
            except (ValueError, TypeError):
                pass

        if in_bps is None and out_bps is None:
            m_in = REALTIME_CURRENT_IN_RE.search(stripped)
            m_out = REALTIME_CURRENT_OUT_RE.search(stripped)
            if m_in:
                in_bps = float(m_in.group(1)) * SI_MULTIPLIERS.get(m_in.group(2).lower(), 1.0)
            if m_out:
                out_bps = float(m_out.group(1)) * SI_MULTIPLIERS.get(m_out.group(2).lower(), 1.0)

        if in_bps is None and out_bps is None:
            return None

        point = (
            Point("cacti_graph")
            .tag("graph_id", str(target.local_graph_id))
            .tag("graph_name", target.name)
            .tag("site", target.site)
            .time(datetime.now(tz=timezone.utc), WritePrecision.S)
        )
        if target.device:
            point = point.tag("device", target.device)
        if target.device_ip:
            point = point.tag("device_ip", target.device_ip)
        if target.port_name:
            point = point.tag("port_name", target.port_name)
        if in_bps is not None:
            point = point.field("inbound", in_bps)
        if out_bps is not None:
            point = point.field("outbound", out_bps)
        return point

    def fetch_realtime_points(
        self,
        target: GraphTarget,
        graph_start: int,
        graph_end: int,
        default_tz: ZoneInfo,
    ) -> tuple[list[Point], str]:
        """Try Cacti 5s Realtime plugin endpoints, falling back cleanly to graph_xport.php.

        Returns (points, mode) where mode is 'cacti_realtime_5s' or 'graph_xport_fallback'.
        """
        self.ensure_authenticated()
        rt_candidates = (
            (
                f"{self.base_url}/plugins/realtime/graph_popup_rt.php",
                {"action": "ajaxrt", "local_graph_id": target.local_graph_id, "ds_step": 5, "count": 6, "sync": "on"},
            ),
            (
                f"{self.base_url}/plugins/realtime/graph_ajax_rt.php",
                {"action": "countdown", "graph_start": -30, "local_graph_id": target.local_graph_id, "ds_step": 5, "count": 6, "sync": "on"},
            ),
            (
                f"{self.base_url}/plugins/realtime/poller_rt.php",
                {"graph": target.local_graph_id, "step": 5, "action": "xport"},
            ),
        )
        for url, params in rt_candidates:
            try:
                resp = self.session.get(url, params=params, timeout=self.timeout, allow_redirects=True)
                if resp.status_code != 200:
                    continue
                content_type = resp.headers.get("Content-Type", "").lower()
                if "image/" in content_type:
                    continue
                text = resp.content.decode("utf-8-sig", errors="replace")
                if not self._looks_like_login_or_html(resp) and "date" in text[:1024].lower() and "," in text:
                    cutoff = datetime.fromtimestamp(graph_end, tz=timezone.utc) - timedelta(seconds=1800)
                    _meta, pts, _peak = parse_cacti_csv(text, target, default_tz, min_timestamp=cutoff)
                    if pts:
                        return pts, "cacti_realtime_5s"
                rt_point = self._parse_realtime_bps_point(text, target)
                if rt_point is not None:
                    return [rt_point], "cacti_realtime_5s"
            except requests.RequestException:
                continue

        csv_text = self.fetch_graph_csv(target, graph_start, graph_end)
        cutoff = datetime.fromtimestamp(graph_end, tz=timezone.utc) - timedelta(seconds=1800)
        _meta, pts, _peak = parse_cacti_csv(csv_text, target, default_tz, min_timestamp=cutoff)
        return pts, "graph_xport_fallback"


def write_points_with_retry(
    write_api: Any,
    bucket: str,
    org: str,
    points: list[Point],
    logger: logging.Logger,
    stop_event: threading.Event,
    max_attempts: int = 3,
) -> None:
    """Write points synchronously to InfluxDB in bounded batches with retry/backoff."""
    if not points:
        return
    for offset in range(0, len(points), INFLUX_WRITE_BATCH_SIZE):
        batch = points[offset : offset + INFLUX_WRITE_BATCH_SIZE]
        last_exc: Exception | None = None
        for attempt in range(1, max_attempts + 1):
            try:
                write_api.write(bucket=bucket, org=org, record=batch, write_precision=WritePrecision.S)
                last_exc = None
                break
            except (InfluxDBError, requests.RequestException, OSError) as exc:
                last_exc = exc
                if attempt >= max_attempts or stop_event.is_set():
                    break
                delay = (2 ** (attempt - 1)) + random.uniform(0.1, 0.5)
                logger.warning(
                    "Transient InfluxDB write error; retrying",
                    extra={"fields": {"error": type(exc).__name__, "attempt": attempt, "delay_s": f"{delay:.2f}"}},
                )
                stop_event.wait(delay)
        if last_exc is not None:
            raise RuntimeError(f"InfluxDB write failed after {max_attempts} attempts: {last_exc}") from last_exc


def merge_targets(
    discovered: list[GraphTarget],
    manual: list[GraphTarget],
    priority: list[GraphTarget] | None = None,
) -> list[GraphTarget]:
    """Merge targets deduplicated by local_graph_id (priority > manual > discovered)."""
    merged: dict[int, GraphTarget] = {t.local_graph_id: t for t in discovered}
    for t in manual:
        merged[t.local_graph_id] = t
    if priority:
        for t in priority:
            merged[t.local_graph_id] = t
    return list(merged.values())


def main() -> int:
    try:
        settings = Settings.from_env()
    except ValueError as exc:
        logger = setup_logging("INFO")
        logger.error("Configuration error", extra={"fields": {"error": str(exc)}})
        return 1

    logger = setup_logging(settings.log_level)

    raw_cacti_url = os.getenv("CACTI_BASE_URL", "").strip()
    if raw_cacti_url and raw_cacti_url.rstrip("/") != settings.cacti_base_url:
        logger.info(
            "Normalized CACTI_BASE_URL to Cacti root directory",
            extra={"fields": {"configured_url": raw_cacti_url, "normalized_url": settings.cacti_base_url}},
        )

    is_plain_http = settings.cacti_base_url.startswith("http://")
    if not settings.cacti_verify_ssl or is_plain_http:
        urllib3.disable_warnings(urllib3.exceptions.InsecureRequestWarning)
        if not settings.cacti_verify_ssl and not is_plain_http:
            logger.warning("SSL certificate verification is disabled (CACTI_VERIFY_SSL=false)")
        elif is_plain_http:
            logger.info("Using plain HTTP for Cacti; TLS warnings disabled")

    stop_event = threading.Event()

    def _handle_signal(signum: int, _frame: Any) -> None:
        sig_name = signal.Signals(signum).name
        logger.info("Shutdown signal received", extra={"fields": {"signal": sig_name}})
        stop_event.set()

    signal.signal(signal.SIGINT, _handle_signal)
    signal.signal(signal.SIGTERM, _handle_signal)

    try:
        (
            global_filters,
            devices,
            manual_graphs,
            priority_graphs,
            priority_interval_s,
            realtime_graph_ids,
            config_digest,
        ) = load_config(settings.config_path)
    except Exception as exc:
        logger.error("Failed to load config", extra={"fields": {"path": settings.config_path, "error": str(exc)}})
        return 1

    rt_interval_s = priority_interval_s if priority_interval_s is not None else settings.realtime_poll_interval_seconds

    logger.info(
        "Starting Cacti-to-InfluxDB poller",
        extra={
            "fields": {
                "cacti_url": settings.cacti_base_url,
                "influx_url": settings.influx_url,
                "org": settings.influx_org,
                "bucket": settings.influx_bucket,
                "poll_interval_s": settings.poll_interval_seconds,
                "realtime_poll_interval_s": rt_interval_s,
                "priority_realtime_graphs": len(priority_graphs),
                "discovery_interval_s": settings.discovery_interval_seconds,
                "poll_workers": settings.poll_workers,
                "lookback_s": settings.lookback_seconds,
                "devices": len([d for d in devices if d.enabled]),
                "manual_graphs": len(manual_graphs),
                "realtime_graph_ids": len(realtime_graph_ids),
                "skip_idle_ports": global_filters.skip_idle_ports,
                "min_active_bps": global_filters.min_active_bps,
                "idle_recheck_s": global_filters.idle_recheck_seconds,
            }
        },
    )

    cacti = CactiClient(settings, logger, stop_event)
    influx = InfluxDBClient(
        url=settings.influx_url,
        token=settings.influx_token,
        org=settings.influx_org,
        timeout=settings.http_timeout_seconds * 1000,
    )
    write_api = influx.write_api(write_options=SYNCHRONOUS)

    discovered_graphs: list[GraphTarget] = []
    excluded_by_title = 0
    last_discovery_at = 0.0
    backfilled_graph_ids: set[int] = set()
    idle_ports: dict[int, float] = {}
    rt_targets_lock = threading.Lock()
    rt_targets: list[GraphTarget] = list(priority_graphs)
    rt_interval_holder = [rt_interval_s]
    rt_warned_fallback: set[int] = set()

    def _poll_one(target: GraphTarget, graph_start: int, graph_end: int) -> tuple[GraphTarget, list[Point], float]:
        csv_text = cacti.fetch_graph_csv(target, graph_start, graph_end)
        min_ts: datetime | None = None
        if target.local_graph_id in backfilled_graph_ids:
            cutoff_seconds = max(settings.lookback_seconds, 1800)
            min_ts = datetime.fromtimestamp(graph_end, tz=timezone.utc) - timedelta(seconds=cutoff_seconds)
        _metadata, points, peak_bps = parse_cacti_csv(
            csv_text, target, settings.cacti_timezone, min_timestamp=min_ts
        )
        return target, points, peak_bps

    def _poll_rt_one(target: GraphTarget, graph_start: int, graph_end: int) -> tuple[list[Point], str]:
        return cacti.fetch_realtime_points(target, graph_start, graph_end, settings.cacti_timezone)

    def _realtime_loop() -> None:
        """Fixed-rate 5s fast-poller for priority Core Network links (runs independently of 404-port sweep)."""
        next_tick = time.monotonic()
        cycles = 0
        points_acc = 0
        errors_acc = 0
        last_mode: str | None = None
        last_summary_at = time.monotonic()

        while not stop_event.is_set():
            cycle_start = time.monotonic()
            with rt_targets_lock:
                snapshot = list(rt_targets)
                interval_s = rt_interval_holder[0]

            if snapshot:
                graph_end = int(time.time())
                graph_start = graph_end - 120
                rt_points: list[Point] = []
                modes_seen: set[str] = set()
                workers = max(1, min(len(snapshot), 9))
                with ThreadPoolExecutor(max_workers=workers) as rt_exec:
                    futures = {rt_exec.submit(_poll_rt_one, t, graph_start, graph_end): t for t in snapshot}
                    for fut in as_completed(futures):
                        if stop_event.is_set():
                            break
                        target = futures[fut]
                        try:
                            pts, mode = fut.result()
                            rt_points.extend(pts)
                            modes_seen.add(mode)
                        except Exception as exc:
                            errors_acc += 1
                            if target.local_graph_id not in rt_warned_fallback:
                                rt_warned_fallback.add(target.local_graph_id)
                                logger.warning(
                                    "Priority realtime poll error; retrying on next tick",
                                    extra={"fields": {"graph_id": target.local_graph_id, "error": str(exc)}},
                                )

                effective_mode = (
                    "cacti_realtime_5s"
                    if "cacti_realtime_5s" in modes_seen and "graph_xport_fallback" not in modes_seen
                    else ("mixed" if len(modes_seen) > 1 else (next(iter(modes_seen)) if modes_seen else "unknown"))
                )
                if effective_mode != last_mode and effective_mode != "unknown":
                    last_mode = effective_mode
                    logger.info(
                        "Priority realtime loop mode",
                        extra={"fields": {"mode": effective_mode, "graphs": len(snapshot), "interval_s": interval_s}},
                    )

                if rt_points and not stop_event.is_set():
                    try:
                        write_points_with_retry(
                            write_api,
                            settings.influx_bucket,
                            settings.influx_org,
                            rt_points,
                            logger,
                            stop_event,
                        )
                        points_acc += len(rt_points)
                    except Exception as exc:
                        errors_acc += 1
                        logger.warning(
                            "Priority realtime InfluxDB write error",
                            extra={"fields": {"points": len(rt_points), "error": str(exc)}},
                        )

                cycles += 1
                now_after = time.monotonic()
                if cycles == 1 or (now_after - last_summary_at) >= 60.0:
                    logger.info(
                        "Priority realtime loop heartbeat",
                        extra={
                            "fields": {
                                "mode": last_mode or effective_mode,
                                "graphs": len(snapshot),
                                "interval_s": interval_s,
                                "cycles": cycles,
                                "points_written": points_acc,
                                "errors": errors_acc,
                                "last_duration_s": f"{now_after - cycle_start:.2f}",
                            }
                        },
                    )
                    cycles = 0
                    points_acc = 0
                    errors_acc = 0
                    last_summary_at = now_after

            # Fixed-rate ticker: compensate for request duration without burst catch-up
            next_tick = max(next_tick + interval_s, time.monotonic())
            stop_event.wait(max(0.0, next_tick - time.monotonic()))

    rt_thread = threading.Thread(target=_realtime_loop, name="priority-realtime-poller", daemon=True)
    rt_thread.start()

    try:
        while not stop_event.is_set():
            cycle_start = time.monotonic()
            force_discovery = False

            # Hot-reload config.yml if edited on disk
            try:
                (
                    new_filters,
                    new_devices,
                    new_manual,
                    new_priority,
                    new_priority_interval,
                    new_rt_ids,
                    new_digest,
                ) = load_config(settings.config_path)
                if new_digest != config_digest:
                    global_filters = new_filters
                    devices = new_devices
                    manual_graphs = new_manual
                    priority_graphs = new_priority
                    realtime_graph_ids = new_rt_ids
                    rt_interval_s = (
                        new_priority_interval
                        if new_priority_interval is not None
                        else settings.realtime_poll_interval_seconds
                    )
                    with rt_targets_lock:
                        rt_interval_holder[0] = rt_interval_s
                    config_digest = new_digest
                    force_discovery = True
                    idle_ports.clear()
                    rt_warned_fallback.clear()
                    logger.info(
                        "Reloaded config.yml",
                        extra={
                            "fields": {
                                "path": settings.config_path,
                                "devices": len([d for d in devices if d.enabled]),
                                "manual_graphs": len(manual_graphs),
                                "priority_realtime_graphs": len(priority_graphs),
                                "realtime_poll_interval_s": rt_interval_s,
                                "realtime_graph_ids": len(realtime_graph_ids),
                                "skip_idle_ports": global_filters.skip_idle_ports,
                                "min_active_bps": global_filters.min_active_bps,
                            }
                        },
                    )
            except Exception as exc:
                logger.error(
                    "Failed to reload config; retaining previous config",
                    extra={"fields": {"path": settings.config_path, "error": str(exc)}},
                )

            # Auto-discover switch ports on startup, config change, or interval expiry
            now_mono = time.monotonic()
            if devices and (force_discovery or last_discovery_at == 0.0 or (now_mono - last_discovery_at) >= settings.discovery_interval_seconds):
                try:
                    discovered_graphs, excluded_by_title = cacti.discover_device_graphs(
                        devices, tree_id=settings.discovery_tree_id
                    )
                    last_discovery_at = now_mono
                    logger.info(
                        "Auto-discovery completed",
                        extra={
                            "fields": {
                                "total_discovered": len(discovered_graphs),
                                "excluded_by_title": excluded_by_title,
                            }
                        },
                    )
                except CactiAuthError as exc:
                    logger.error("Authentication error during discovery; will retry next cycle", extra={"fields": {"error": str(exc)}})
                    stop_event.wait(settings.poll_interval_seconds)
                    continue
                except Exception as exc:
                    logger.error("Auto-discovery failed; retaining cached ports", extra={"fields": {"error": str(exc)}})

            targets = merge_targets(discovered_graphs, manual_graphs, priority_graphs)
            # Combine explicit priority_realtime_graphs with any discovered/manual realtime targets
            rt_map: dict[int, GraphTarget] = {t.local_graph_id: t for t in priority_graphs}
            for t in targets:
                if (t.realtime or (t.local_graph_id in realtime_graph_ids)) and t.local_graph_id not in rt_map:
                    rt_map[t.local_graph_id] = t
            with rt_targets_lock:
                rt_targets = list(rt_map.values())
            if not targets:
                logger.warning("No targets configured or discovered; sleeping")
                stop_event.wait(settings.poll_interval_seconds)
                continue

            # Split out cached idle ports that are not due for re-check yet
            poll_now = time.monotonic()
            to_poll: list[GraphTarget] = []
            skipped_idle_ports = 0
            for t in targets:
                if t.skip_idle_ports and t.local_graph_id in idle_ports:
                    if (poll_now - idle_ports[t.local_graph_id]) < t.idle_recheck_seconds:
                        skipped_idle_ports += 1
                        continue
                to_poll.append(t)

            graph_end = int(time.time())
            graph_start = graph_end - settings.lookback_seconds
            pending_points: list[Point] = []
            total_points = 0
            active_ports = 0
            errors = 0

            with ThreadPoolExecutor(max_workers=settings.poll_workers) as executor:
                futures = {executor.submit(_poll_one, t, graph_start, graph_end): t for t in to_poll}
                for fut in as_completed(futures):
                    if stop_event.is_set():
                        break
                    target = futures[fut]
                    try:
                        _, points, peak_bps = fut.result()
                        if target.skip_idle_ports and peak_bps < target.min_active_bps:
                            idle_ports[target.local_graph_id] = time.monotonic()
                            backfilled_graph_ids.discard(target.local_graph_id)
                            skipped_idle_ports += 1
                            continue

                        idle_ports.pop(target.local_graph_id, None)
                        backfilled_graph_ids.add(target.local_graph_id)
                        active_ports += 1
                        if points:
                            pending_points.extend(points)
                            total_points += len(points)
                    except Exception as exc:
                        errors += 1
                        logger.error(
                            "Failed to poll graph",
                            extra={
                                "fields": {
                                    "graph_id": target.local_graph_id,
                                    "device": target.device or "manual",
                                    "graph_name": target.name,
                                    "error": str(exc),
                                }
                            },
                        )

            if pending_points and not stop_event.is_set():
                try:
                    write_points_with_retry(
                        write_api,
                        settings.influx_bucket,
                        settings.influx_org,
                        pending_points,
                        logger,
                        stop_event,
                    )
                except Exception as exc:
                    errors += 1
                    logger.error("Failed to write batch to InfluxDB", extra={"fields": {"points": len(pending_points), "error": str(exc)}})
                    total_points = 0

            elapsed = time.monotonic() - cycle_start
            logger.info(
                "Poll cycle completed",
                extra={
                    "fields": {
                        "active_ports": active_ports,
                        "skipped_idle_ports": skipped_idle_ports,
                        "excluded_by_title": excluded_by_title,
                        "points_written": total_points,
                        "errors": errors,
                        "duration_s": f"{elapsed:.2f}",
                    }
                },
            )

            sleep_for = max(0.0, settings.poll_interval_seconds - elapsed)
            stop_event.wait(sleep_for)
    finally:
        logger.info("Closing InfluxDB client and Cacti HTTP session")
        rt_thread.join(timeout=3.0)
        try:
            influx.close()
        finally:
            cacti.close()
        logger.info("Poller stopped cleanly")

    return 0


if __name__ == "__main__":
    raise SystemExit(main())
