"""Data contract and quality classification for FraudStream transaction events."""

from __future__ import annotations

import hashlib
import json
import math
import re
from datetime import datetime, timedelta, timezone
from typing import Any, Iterable

REQUIRED_FIELDS = (
    "transaction_id",
    "event_time",
    "customer_id",
    "card_id_hash",
    "merchant_id",
    "amount",
    "currency",
    "channel",
    "device_id_hash",
    "ip_hash",
    "country",
    "transaction_status",
)
VALID_STATUSES = {"success", "failed"}
VALID_CHANNELS = {"web", "mobile", "api"}
VALID_CURRENCIES = {"VND", "USD", "SGD", "EUR", "GBP", "JPY"}
MAX_REASONABLE_AMOUNT = 10_000_000_000.0
HASH_RE = re.compile(r"^sha256:[0-9a-f]{64}$")
BARE_HEX_64_RE = re.compile(r"^[0-9a-fA-F]{64}$")
COUNTRY_RE = re.compile(r"^[A-Z]{2}$")
CURRENCY_RE = re.compile(r"^[A-Z]{3}$")
CONTROL_CHAR_RE = re.compile(r"[\x00-\x1f\x7f\u200b-\u200d\ufeff]")

CHANNEL_ALIASES = {
    "web": "web",
    "web_app": "web",
    "webapp": "web",
    "browser": "web",
    "desktop": "web",
    "desktop_web": "web",
    "mobile": "mobile",
    "mobile_app": "mobile",
    "ios": "mobile",
    "ios_mobile": "mobile",
    "android": "mobile",
    "app": "mobile",
    "api": "api",
    "rest_api": "api",
    "sdk": "api",
    "gateway_api": "api",
    "server": "api",
}

STATUS_ALIASES = {
    "success": "success",
    "succeeded": "success",
    "ok": "success",
    "approved": "success",
    "completed": "success",
    "settled": "success",
    "failed": "failed",
    "fail": "failed",
    "declined": "failed",
    "error": "failed",
    "rejected": "failed",
}

COUNTRY_ALIASES = {
    "VIETNAM": "VN",
    "VIET NAM": "VN",
    "VNM": "VN",
    "SINGAPORE": "SG",
    "SGP": "SG",
    "UNITED STATES": "US",
    "USA": "US",
    "JAPAN": "JP",
    "JPN": "JP",
    "THAILAND": "TH",
    "THA": "TH",
    "UNITED KINGDOM": "GB",
    "UK": "GB",
    "GBR": "GB",
}

# Accept currency symbols/codes before or after unambiguous grouped numbers.
AMOUNT_PREFIX_RE = re.compile(r"^(?:(?:VND|USD|SGD|EUR|GBP|JPY)\s*|[₫$€£¥]\s*)", re.IGNORECASE)
AMOUNT_SUFFIX_RE = re.compile(r"(?:\s*(?:VND|USD|SGD|EUR|GBP|JPY)|\s*[₫$€£¥])$", re.IGNORECASE)
AMOUNT_TEXT = re.compile(r"(?:[0-9]+|[0-9]{1,3}(?:[,_][0-9]{3})+)(?:\.[0-9]{1,2})?")
EPOCH_TEXT_RE = re.compile(r"^[0-9]{10}(?:[0-9]{3})?$")


def parse_event_time(value: str) -> datetime:
    """Parse an ISO-8601 timestamp and normalize it to UTC."""
    text = str(value).strip()
    if text.endswith(" UTC"):
        text = text[:-4] + "+00:00"
    elif text.endswith("Z"):
        text = text[:-1] + "+00:00"
    parsed = datetime.fromisoformat(text)
    if parsed.tzinfo is None:
        raise ValueError("event_time phải có timezone UTC")
    return parsed.astimezone(timezone.utc)


def synthetic_hash(value: str) -> str:
    """Create a deterministic, non-sensitive identifier for simulator records."""
    return "sha256:" + hashlib.sha256(value.encode("utf-8")).hexdigest()


def _sanitize_text(value: str) -> tuple[str, bool]:
    cleaned = CONTROL_CHAR_RE.sub("", value).strip()
    return cleaned, cleaned != value


def _normalize_timestamp_value(value: Any) -> tuple[Any, str | None]:
    if isinstance(value, (int, float)) and not isinstance(value, bool) and math.isfinite(value):
        if 1_000_000_000_000 <= value <= 9_999_999_999_999:
            dt = datetime.fromtimestamp(value / 1000.0, tz=timezone.utc)
            return dt.strftime("%Y-%m-%dT%H:%M:%SZ"), "epoch_ms_to_utc"
        if 1_000_000_000 <= value <= 9_999_999_999:
            dt = datetime.fromtimestamp(value, tz=timezone.utc)
            return dt.strftime("%Y-%m-%dT%H:%M:%SZ"), "epoch_s_to_utc"
        return value, None
    if not isinstance(value, str):
        return value, None
    cleaned, _ = _sanitize_text(value)
    if EPOCH_TEXT_RE.fullmatch(cleaned):
        num = int(cleaned)
        if len(cleaned) == 13:
            dt = datetime.fromtimestamp(num / 1000.0, tz=timezone.utc)
            return dt.strftime("%Y-%m-%dT%H:%M:%SZ"), "epoch_ms_to_utc"
        dt = datetime.fromtimestamp(num, tz=timezone.utc)
        return dt.strftime("%Y-%m-%dT%H:%M:%SZ"), "epoch_s_to_utc"
    candidate = cleaned
    if "/" in candidate[:10]:
        candidate = candidate[:10].replace("/", "-") + candidate[10:]
    try:
        dt = parse_event_time(candidate)
        canonical = dt.isoformat().replace("+00:00", "Z")
        if canonical != value:
            rule = "slash_or_space_tz_to_utc" if ("/" in cleaned[:10] or " " in cleaned) else "tz_offset_to_utc"
            return canonical, rule
    except (ValueError, OverflowError):
        pass
    return cleaned, None


def _normalize_amount_value(value: Any) -> tuple[Any, str | None]:
    if not isinstance(value, str):
        return value, None
    cleaned, _ = _sanitize_text(value)
    stripped = AMOUNT_PREFIX_RE.sub("", cleaned)
    stripped = AMOUNT_SUFFIX_RE.sub("", stripped).strip()
    if AMOUNT_TEXT.fullmatch(stripped):
        parsed = float(stripped.replace(",", "").replace("_", ""))
        rule = "currency_symbol_amount_parsed" if stripped != cleaned else "formatted_amount_parsed"
        return parsed, rule
    return cleaned, None


def _normalize_hash_value(value: Any) -> tuple[Any, str | None]:
    if not isinstance(value, str):
        return value, None
    cleaned, _ = _sanitize_text(value)
    lowered = cleaned.lower()
    if lowered.startswith("sha256:") and HASH_RE.fullmatch(lowered):
        if lowered != value:
            return lowered, "hash_canonicalized"
        return value, None
    if BARE_HEX_64_RE.fullmatch(cleaned):
        return f"sha256:{lowered}", "hash_prefix_restored"
    return cleaned, None


def normalize_event_detailed(raw: dict[str, Any]) -> tuple[dict[str, Any], list[str], list[str]]:
    """Multi-stage canonicalization returning (event, changed_fields, applied_rules)."""
    event: dict[str, Any] = {}
    changes: list[str] = []
    rules: list[str] = []

    extra_keys = [k for k in raw.keys() if k not in REQUIRED_FIELDS]
    if extra_keys:
        rules.append("extra_fields_stripped")

    for field in REQUIRED_FIELDS:
        if field not in raw:
            continue
        value = raw[field]
        clean = value
        applied_rule: str | None = None

        if field == "event_time":
            clean, applied_rule = _normalize_timestamp_value(value)
        elif field == "amount":
            clean, applied_rule = _normalize_amount_value(value)
        elif field in ("card_id_hash", "device_id_hash", "ip_hash"):
            clean, applied_rule = _normalize_hash_value(value)
        elif isinstance(value, str):
            sanitized, had_noise = _sanitize_text(value)
            clean = sanitized
            if had_noise:
                applied_rule = "control_char_or_space_trimmed"
            if field == "currency":
                upper = sanitized.upper()
                if upper != clean:
                    applied_rule = "currency_uppercased"
                clean = upper
            elif field == "country":
                upper = sanitized.upper()
                mapped = COUNTRY_ALIASES.get(upper, upper)
                if mapped != upper:
                    applied_rule = "country_alias_mapped"
                elif upper != value:
                    applied_rule = "country_uppercased"
                clean = mapped
            elif field == "channel":
                key = sanitized.lower().replace("-", "_").replace(" ", "_")
                mapped = CHANNEL_ALIASES.get(key, sanitized.lower())
                if mapped != sanitized.lower():
                    applied_rule = "channel_alias_mapped"
                elif mapped != value:
                    applied_rule = "channel_lowercased"
                clean = mapped
            elif field == "transaction_status":
                key = sanitized.lower().replace("-", "_").replace(" ", "_")
                mapped = STATUS_ALIASES.get(key, sanitized.lower())
                if mapped != sanitized.lower():
                    applied_rule = "status_alias_mapped"
                elif mapped != value:
                    applied_rule = "status_lowercased"
                clean = mapped

        event[field] = clean
        if clean != value:
            changes.append(field)
            if applied_rule and applied_rule not in rules:
                rules.append(applied_rule)

    return event, changes, rules


def normalize_event(raw: dict[str, Any]) -> tuple[dict[str, Any], list[str]]:
    """Repair unambiguous wire representations without modifying the raw record."""
    event, changes, _ = normalize_event_detailed(raw)
    return event, changes


def validate_event(event: dict[str, Any], now: datetime | None = None) -> list[str]:
    """Return data-quality rule codes violated by one transaction event."""
    issues: list[str] = []
    missing = [field for field in REQUIRED_FIELDS if event.get(field) in (None, "")]
    if missing:
        return ["DQ-01: thiếu " + ", ".join(missing)]

    for field in ("transaction_id", "customer_id", "merchant_id"):
        if not isinstance(event[field], str):
            issues.append(f"DQ-01: {field} phải là chuỗi")

    amount = event["amount"]
    if isinstance(amount, bool) or not isinstance(amount, (int, float)) or (isinstance(amount, float) and not math.isfinite(amount)) or amount <= 0:
        issues.append("DQ-02: amount phải là số lớn hơn 0")
    elif amount > MAX_REASONABLE_AMOUNT:
        issues.append("DQ-07: amount vượt ngưỡng tối đa hợp lệ (outlier tràn số)")
    if not isinstance(event["transaction_status"], str) or event["transaction_status"] not in VALID_STATUSES:
        issues.append("DQ-03: transaction_status không hợp lệ")
    try:
        event_time = parse_event_time(event["event_time"])
        if now is not None and event_time > now + timedelta(minutes=5):
            issues.append("DQ-05: event_time vượt quá thời điểm hiện tại 5 phút")
    except (TypeError, ValueError, OverflowError):
        issues.append("DQ-04: event_time không phải ISO-8601 UTC hợp lệ")
    if not isinstance(event["currency"], str) or not CURRENCY_RE.fullmatch(event["currency"]) or event["currency"] not in VALID_CURRENCIES:
        issues.append("DQ-06: currency phải là mã ISO 4217 hợp lệ được hỗ trợ")
    if not isinstance(event["country"], str) or not COUNTRY_RE.fullmatch(event["country"]):
        issues.append("DQ-06: country phải là mã ISO 3166-1 alpha-2")
    if not isinstance(event["channel"], str) or event["channel"] not in VALID_CHANNELS:
        issues.append("DQ-01: channel không thuộc web/mobile/api")
    for field in ("card_id_hash", "device_id_hash", "ip_hash"):
        if not isinstance(event[field], str) or not HASH_RE.fullmatch(event[field]):
            issues.append(f"DQ-10: {field} phải là hash SHA-256 synthetic")
    return issues


def classify_events(
    events: Iterable[dict[str, Any]],
    *,
    watermark_minutes: int = 10,
    now: datetime | None = None,
) -> list[dict[str, Any]]:
    """Classify each event exactly once: invalid, duplicate, late, or valid.

    Classification order follows the project contract:
      canonicalize -> schema/constraint (DQ-01..07, DQ-10) -> duplicate (DQ-08) -> late (DQ-09) -> valid.
    """
    seen_ids: set[str] = set()
    max_event_time: datetime | None = None
    rows: list[dict[str, Any]] = []
    watermark = timedelta(minutes=watermark_minutes)

    for raw in events:
        event, changes, rules = normalize_event_detailed(raw)
        audit = {"normalized_fields": changes, "normalization_rules": rules}
        issues = validate_event(event, now=now)
        if issues:
            rows.append({**audit, "classification": "invalid", "issues": issues, "event": raw})
            continue
        transaction_id = event["transaction_id"]
        if transaction_id in seen_ids:
            rows.append({**audit, "classification": "duplicate", "issues": ["DQ-08: transaction_id đã xuất hiện"], "event": event})
            continue
        seen_ids.add(transaction_id)
        event_time = parse_event_time(event["event_time"])
        if max_event_time is not None and event_time < max_event_time - watermark:
            rows.append({**audit, "classification": "late", "issues": ["DQ-09: event_time trễ hơn watermark"], "event": event})
            continue
        max_event_time = max(max_event_time, event_time) if max_event_time else event_time
        rows.append({**audit, "classification": "valid", "issues": [], "event": event})
    return rows


def json_line(event: dict[str, Any]) -> str:
    """Serialize events consistently for Kafka values and JSONL outputs."""
    return json.dumps(event, ensure_ascii=False, separators=(",", ":"), sort_keys=True)
