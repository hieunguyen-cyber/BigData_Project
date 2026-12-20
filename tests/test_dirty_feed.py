import json
import sys
from collections import Counter
from datetime import timedelta
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path[:0] = [str(ROOT / p) for p in ("streaming", "data-generator", "spark-batch")]
from batch_job import process_batch
from engine import StreamingEngine
from producer import dirty_feed, dirty_jsonl_lines
from scenarios import DEFAULT_START, generate
from schema import normalize_event, normalize_event_detailed, validate_event
from logistic_model import LogisticModel
from stream_job import _safe_json


def test_seeded_dirty_batch_and_stream_reconcile():
    clean = generate("velocity_fraud", seed=19)
    raw = dirty_feed(clean, 19)
    assert raw == dirty_feed(clean, 19)
    assert all(not validate_event(row) for row in clean)
    lines = [json.dumps(row) for row in raw]
    batch = process_batch(lines, "\n".join(lines).encode(), "dirty", "test", DEFAULT_START + timedelta(days=1))
    metrics = batch["manifest"]["metrics"]
    engine = StreamingEngine()
    counts = Counter(engine.process(row)["route"] for row in raw)
    for route, metric in [("scored", "valid"), ("late", "late"), ("invalid", "invalid"), ("duplicate", "duplicate")]:
        assert counts[route] == metrics[metric + "_records"] > 0
    assert metrics["classification_reconciliation"] and metrics["normalized_records"] > 0
    assert metrics["recovered_dirty_valid_records"] > 0
    assert len(metrics["normalization_rules"]) >= 5
    assert len(metrics["dq_rule_counts"]) >= 5


def test_normalization_is_idempotent_and_rejects_ambiguous_values():
    original = generate("normal")[0]
    raw = dict(original, amount=" 1,234.50 ", country=" vn ", event_time="2026-10-04T16:00:00+07:00")
    event, changed = normalize_event(raw)
    assert set(changed) == {"amount", "country", "event_time"}
    assert (event["amount"], event["country"], event["event_time"]) == (1234.5, "VN", original["event_time"])
    assert normalize_event(event) == (event, [])
    for bad in ("12,34", float("nan"), float("inf"), True, -10.0, 99_999_999_999.0):
        assert validate_event(normalize_event(dict(original, amount=bad))[0])
    assert validate_event(dict(original, transaction_id=[], channel={}))


def test_complex_gateway_cleaning_rules_and_corrupt_json():
    original = generate("normal", seed=7)[0]
    bare_hex = original["card_id_hash"].split(":", 1)[1].upper()
    messy = {
        **original,
        "amount": "VND 185,000.50",
        "currency": " vnd ",
        "country": "Vietnam",
        "channel": "IOS_MOBILE",
        "transaction_status": "APPROVED",
        "event_time": 1791104400000,  # 2026-10-04T09:00:00Z in epoch ms
        "card_id_hash": bare_hex,
        "customer_id": f"\u200b{original['customer_id']}\t",
        "_gateway_trace": "gw-debug-1",
    }
    cleaned, changed, rules = normalize_event_detailed(messy)
    assert validate_event(cleaned) == []
    assert cleaned["amount"] == 185000.5
    assert cleaned["country"] == "VN"
    assert cleaned["channel"] == "mobile"
    assert cleaned["transaction_status"] == "success"
    assert cleaned["event_time"] == "2026-10-04T09:00:00Z"
    assert cleaned["card_id_hash"] == original["card_id_hash"]
    assert "_gateway_trace" not in cleaned
    assert "extra_fields_stripped" in rules
    assert "hash_prefix_restored" in rules
    assert "epoch_ms_to_utc" in rules

    # Corrupt JSON lines should be quarantined as DQ-PARSE without crashing batch processing
    lines = dirty_jsonl_lines(generate("normal", rate=5, duration=4, seed=11), seed=11, corrupt_json_rate=0.15)
    batch = process_batch(lines, "\n".join(lines).encode(), "corrupt_json", "run_cj", DEFAULT_START + timedelta(days=1))
    m = batch["manifest"]["metrics"]
    assert m["parse_invalid"] > 0
    assert m["dq_rule_counts"].get("DQ-PARSE", 0) == m["parse_invalid"]
    assert m["classification_reconciliation"] is True


def test_kafka_dirty_payloads_with_serving_model():
    model = LogisticModel(ROOT / "streaming/models/logistic-synthetic-v2.json")
    engine = StreamingEngine(model=model)

    raw = dict(generate("normal")[0], amount="VND 185,000.50", channel="IOS_MOBILE")
    parsed = _safe_json(json.dumps(raw).encode("utf-8"))
    scored = engine.process(parsed)
    assert scored["route"] == "scored"
    assert scored["event"]["amount"] == 185000.5
    assert scored["event"]["channel"] == "mobile"
    assert scored["model_version"] == model.version

    malformed = _safe_json(b'{"transaction_id":')
    rejected = engine.process(malformed)
    assert rejected["route"] == "invalid"
    assert rejected["event"] == malformed
