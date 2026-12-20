#!/usr/bin/env python3
"""Produce deterministic FraudStream events to JSONL and, optionally, Kafka."""

from __future__ import annotations

import argparse
import random
from datetime import timedelta, timezone
import sys
from pathlib import Path

from scenarios import DEFAULT_START, SCENARIOS, generate, quality_case_events
from schema import json_line, parse_event_time, validate_event


_DIRTY_CHANNEL_MAP = {
    "web": ("WEB_APP", "Desktop-Web", " WEB "),
    "mobile": ("IOS_MOBILE", "Android", " mobile_app "),
    "api": ("REST_API", "gateway-api", " API "),
}
_DIRTY_STATUS_MAP = {
    "success": ("APPROVED", "OK", "SUCCEEDED"),
    "failed": ("DECLINED", "ERROR", "FAILED"),
}
_DIRTY_COUNTRY_MAP = {
    "VN": ("Vietnam", "VNM", " vn "),
    "SG": ("Singapore", "SGP", " sg "),
}


def dirty_feed(events: list[dict], seed: int) -> list[dict]:
    """Simulate realistic multi-gateway serialization drift, corrupt fields, late arrivals and retries.

    Profiles injected deterministically by ``seed``:
      1. Recoverable formatting (~38%):
         - Currency symbols / thousands separators + padded currency + channel aliases
         - Non-UTC timezones (+07:00 / -05:00) + country names/alpha-3 + status aliases
         - Unix epoch ms timestamps + uppercase/unprefixed SHA-256 hashes + extra junk gateway keys
         - Slash timestamps + invisible zero-width/tab control characters + underscore-grouped amounts
      2. Hard quarantine / invalid (~18%):
         - Ambiguous European decimal amount ("12,34") [DQ-02]
         - Negative or zero amount [DQ-02]
         - Extreme overflow outlier (99,999,999,999.0) [DQ-07]
         - Missing required field (merchant_id) [DQ-01]
         - Corrupted PII/hash ("unknown" / raw PAN "4111111111111111") [DQ-10]
         - Invalid status ("pending_3ds") or unsupported currency ("ZZZ") [DQ-03 / DQ-06]
         - Naive timestamp without timezone [DQ-04]
      3. Late events (~6%): delayed 20-180 minutes behind watermark [DQ-09]
      4. Retries (~9%): exact duplicates + format-drifted duplicates (same transaction_id, different format) [DQ-08]
    """
    rng = random.Random(seed)
    output: list[dict] = []
    for idx, original in enumerate(events):
        row = dict(original)
        roll = rng.random()

        # --- Group 1: Recoverable wire & gateway serialization noise (~38%) ---
        if roll < 0.12:
            # Currency symbol/code + comma-grouped amount + padded currency + channel alias
            row["amount"] = f"VND {row['amount']:,.2f}" if idx % 2 == 0 else f"₫{row['amount']:,.2f}"
            row["currency"] = f" {row['currency'].lower()} "
            row["channel"] = rng.choice(_DIRTY_CHANNEL_MAP.get(row["channel"], (row["channel"].upper(),)))
        elif roll < 0.22:
            # Non-UTC timezone + country full name/alpha-3 + status alias
            offset = 7 if idx % 3 != 0 else -5
            zone = timezone(timedelta(hours=offset))
            row["event_time"] = parse_event_time(row["event_time"]).astimezone(zone).isoformat()
            row["country"] = rng.choice(_DIRTY_COUNTRY_MAP.get(row["country"], (row["country"].lower(),)))
            row["transaction_status"] = rng.choice(_DIRTY_STATUS_MAP.get(row["transaction_status"], (row["transaction_status"].upper(),)))
        elif roll < 0.30:
            # Unix epoch ms + uppercase/bare 64-hex hash + junk gateway metadata fields
            dt = parse_event_time(row["event_time"])
            row["event_time"] = int(dt.timestamp() * 1000)
            if idx % 2 == 0:
                row["card_id_hash"] = " " + row["card_id_hash"].upper() + " "
            else:
                row["card_id_hash"] = row["card_id_hash"].split(":", 1)[1].upper()
            row["_gateway_trace"] = f"gw-{seed}-{idx}"
            row["_raw_latency_ms"] = rng.randint(12, 480)
            row["legacy_flag"] = None
        elif roll < 0.38:
            # Slash-formatted timestamp + invisible zero-width/control chars + underscore amount
            dt = parse_event_time(row["event_time"]).astimezone(timezone(timedelta(hours=7)))
            row["event_time"] = dt.strftime("%Y/%m/%d %H:%M:%S+07:00")
            row["customer_id"] = f"\u200b{row['customer_id']}\t"
            row["merchant_id"] = f" {row['merchant_id']}\u200b"
            row["amount"] = f"{row['amount']:_.2f}"

        # --- Group 2: Unrecoverable / hard-quarantine defects (~18%) ---
        elif roll < 0.42:
            row["amount"] = "12,34"  # DQ-02: ambiguous decimal
        elif roll < 0.45:
            row["amount"] = -15000.0 if idx % 2 == 0 else 0.0  # DQ-02: non-positive
        elif roll < 0.47:
            row["amount"] = 99_999_999_999.0  # DQ-07: extreme impossible overflow
        elif roll < 0.50:
            row.pop("merchant_id", None)  # DQ-01: missing required field
        elif roll < 0.52:
            row["device_id_hash"] = "unknown" if idx % 2 == 0 else "4111111111111111"  # DQ-10
        elif roll < 0.54:
            if idx % 2 == 0:
                row["transaction_status"] = "pending_3ds"  # DQ-03
            else:
                row["currency"] = "ZZZ"  # DQ-06
        elif roll < 0.56:
            # DQ-04: naive timestamp without timezone
            row["event_time"] = parse_event_time(row["event_time"]).strftime("%Y-%m-%d %H:%M:%S")

        # --- Group 3: Late-arriving events (~6%) ---
        elif roll < 0.62:
            delay_mins = rng.randint(25, 180)
            row["event_time"] = (parse_event_time(row["event_time"]) - timedelta(minutes=delay_mins)).isoformat()

        output.append(row)

        # --- Group 4: Exact & format-drifted retries (~9%) ---
        dup_roll = rng.random()
        if dup_roll < 0.045:
            output.append(dict(row))
        elif dup_roll < 0.09:
            drifted = dict(original)
            zone = timezone(timedelta(hours=7))
            drifted["event_time"] = parse_event_time(original["event_time"]).astimezone(zone).isoformat()
            drifted["channel"] = _DIRTY_CHANNEL_MAP.get(original["channel"], (original["channel"].upper(),))[0]
            drifted["_retry_attempt"] = 2
            output.append(drifted)
    return output


def dirty_jsonl_lines(events: list[dict], seed: int, corrupt_json_rate: float = 0.0) -> list[str]:
    """Serialize dirty events to JSONL, optionally injecting malformed JSON lines (DQ-PARSE)."""
    lines = [json_line(event) for event in dirty_feed(events, seed)]
    if corrupt_json_rate <= 0:
        return lines
    rng = random.Random(seed + 997)
    out: list[str] = []
    corrupt_samples = [
        '{"transaction_id":"tx_corrupt_trunc","amount":120000',
        '["not_a_json_object", 123]',
        'CORRUPT_GATEWAY_PAYLOAD_###',
    ]
    for idx, line in enumerate(lines):
        out.append(line)
        if rng.random() < corrupt_json_rate:
            out.append(corrupt_samples[idx % len(corrupt_samples)])
    return out


def _write_jsonl(path: Path, events: list[dict]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text("\n".join(json_line(event) for event in events) + "\n", encoding="utf-8")


def _send_kafka(events: list[dict], bootstrap_server: str, topic: str) -> None:
    try:
        from kafka import KafkaProducer
    except ImportError as exc:
        raise RuntimeError("Thiếu kafka-python. Hãy cài `pip install -r requirements.txt`.") from exc
    producer = KafkaProducer(bootstrap_servers=bootstrap_server, value_serializer=lambda value: json_line(value).encode("utf-8"))
    try:
        for event in events:
            raw_key = event.get("card_id_hash")
            key_str = str(raw_key).strip().lower() if raw_key else "unknown"
            producer.send(topic, key=key_str.encode("utf-8"), value=event)
        producer.flush()
    finally:
        producer.close()


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--scenario", choices=SCENARIOS, default="normal")
    parser.add_argument("--dirty", action="store_true", help="Simulate recoverable formatting, invalid fields, late delivery and retries")
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--rate", type=float, default=20.0, help="Số event normal/giây")
    parser.add_argument("--duration", type=int, default=60, help="Thời lượng normal traffic, tính bằng giây")
    parser.add_argument("--start-time", default=DEFAULT_START.strftime("%Y-%m-%dT%H:%M:%SZ"))
    parser.add_argument("--output", type=Path, help="Đường dẫn JSONL local")
    parser.add_argument("--quality-output", type=Path, help="Ghi riêng file valid/invalid/duplicate/late cho test")
    parser.add_argument("--bootstrap-server", help="Kafka bootstrap server, ví dụ localhost:9092")
    parser.add_argument("--topic", default="transactions_raw")
    args = parser.parse_args(argv)

    try:
        start = parse_event_time(args.start_time)
        events = generate(args.scenario, rate=args.rate, duration=args.duration, seed=args.seed, start=start)
    except (TypeError, ValueError) as exc:
        parser.error(str(exc))
    bad = [event for event in events if validate_event(event)]
    if bad:
        raise RuntimeError(f"Simulator tạo {len(bad)} event không hợp lệ; dừng để bảo vệ data contract.")
    if args.dirty:
        events = dirty_feed(events, args.seed)
    if args.output:
        _write_jsonl(args.output, events)
    else:
        for event in events:
            print(json_line(event))
    if args.quality_output:
        _write_jsonl(args.quality_output, quality_case_events(start))
    if args.bootstrap_server:
        _send_kafka(events, args.bootstrap_server, args.topic)
    destinations = []
    if args.output:
        destinations.append(str(args.output))
    if args.bootstrap_server:
        destinations.append(f"Kafka:{args.topic}")
    print(f"Generated {len(events)} {args.scenario} events -> {', '.join(destinations) or 'stdout'}", file=sys.stderr)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
