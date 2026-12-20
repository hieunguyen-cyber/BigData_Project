"""Measure a labeled synthetic stream against the deployed scoring image on Kind."""

from __future__ import annotations

import argparse
from collections import Counter, defaultdict
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
import json
from pathlib import Path
import subprocess
import time
from uuid import uuid4

NAMESPACE = "fraudstream"
BROKER = "kafka:9092"
GROUP_SIZE = 8
PARTITIONS = 8
CONSUMER_PODS = 3
MODEL_PATH = "/app/streaming/models/logistic-synthetic-v2.json"
PROFILES = (
    (820, "normal_mixed", 8),
    (890, "normal_repeat", 8),
    (920, "normal_payment_retries", 8),
    (940, "normal_shared_device", 8),
    (965, "velocity_fraud", 3),
    (978, "card_testing", 2),
    (990, "device_sharing_fraud", 4),
    (1000, "amount_anomaly", 7),
)


def profile(group, seed):
    bucket = (group * 613 + seed) % 1000
    return next((name, positive_from) for end, name, positive_from in PROFILES if bucket < end)


def events_for_group(group, seed, start):
    from random import Random
    from schema import synthetic_hash

    name, _ = profile(group, seed)
    rng = Random(group + seed * 1_000_003)
    prefix = f"eval-{seed}-{group}"
    amounts = [round(rng.lognormvariate(11.8, 0.62), 2) for _ in range(GROUP_SIZE)]
    repeat_interval = rng.randint(16, 22)
    cards = [synthetic_hash(f"card:{prefix}:{i}") for i in range(GROUP_SIZE)]
    devices = [synthetic_hash(f"device:{prefix}:{i}") for i in range(GROUP_SIZE)]
    ip_hash = synthetic_hash(f"ip:{prefix}")
    origin = start + timedelta(seconds=group % 47)
    for index in range(GROUP_SIZE):
        card = device = index
        offset = index * 18
        status = "failed" if rng.random() < 0.035 else "success"
        amount = amounts[index]
        if name == "normal_mixed":
            card = device = index // 2 if group % 4 == 0 else index
        elif name in ("normal_repeat", "normal_payment_retries", "velocity_fraud", "card_testing"):
            card = device = 0
            if name == "normal_repeat":
                offset = index * repeat_interval
            if name == "normal_payment_retries":
                status = "failed" if index < 3 else "success"
            if name == "card_testing":
                status = "failed" if index >= 2 else "success"
                if index >= 2:
                    amount = round(rng.uniform(1_000, 15_000), 2)
        elif name in ("normal_shared_device", "device_sharing_fraud"):
            device = 0
            if name == "normal_shared_device":
                card = index // 2
        elif name == "amount_anomaly":
            card = device = 0
            offset = index * 30
            amount = round(amounts[0] * rng.uniform(0.8, 1.25), 2)
            if index == 7:
                amount = round(amount * rng.uniform(3.5, 10), 2)
        yield {
            "transaction_id": f"tx_eval_{group * GROUP_SIZE + index}",
            "event_time": (origin + timedelta(seconds=offset)).strftime("%Y-%m-%dT%H:%M:%SZ"),
            "customer_id": f"cus_{prefix}_{card}", "card_id_hash": cards[card],
            "device_id_hash": devices[device], "ip_hash": ip_hash,
            "merchant_id": f"merchant_{rng.randrange(25):04d}", "amount": amount,
            "currency": "VND", "country": "VN", "channel": "web",
            "transaction_status": status,
        }


def produce(topic, count, seed):
    from kafka import KafkaProducer

    producer = KafkaProducer(
        bootstrap_servers=BROKER, acks="all", compression_type="gzip",
        batch_size=131072, linger_ms=20, max_block_ms=60000,
        value_serializer=lambda event: json.dumps(event, separators=(",", ":")).encode(),
    )
    failures = []
    start = datetime.now(timezone.utc) - timedelta(minutes=6)
    began = time.time()
    try:
        for group in range(count // GROUP_SIZE):
            for event in events_for_group(group, seed, start):
                producer.send(topic, partition=group % PARTITIONS, value=event).add_errback(failures.append)
            if (group + 1) % 6250 == 0:
                producer.flush(timeout=60)
                if failures:
                    raise RuntimeError(f"Kafka delivery failed: {failures[0]}")
                print(f"Sent {(group + 1) * GROUP_SIZE}/{count}", flush=True)
        producer.flush(timeout=60)
        if failures:
            raise RuntimeError(f"Kafka delivery failed: {failures[0]}")
    finally:
        producer.close(timeout=10)
    print(json.dumps({"published": count, "produce_started": began, "produce_ended": time.time()}), flush=True)


def consume(topic, count, seed, partition):
    from kafka import KafkaConsumer, TopicPartition
    from engine import StreamingEngine
    from logistic_model import LogisticModel

    source = TopicPartition(topic, partition)
    consumer = KafkaConsumer(
        bootstrap_servers=BROKER, enable_auto_commit=False, auto_offset_reset="earliest",
        fetch_max_bytes=16 * 1024 * 1024,
    )
    consumer.assign([source])
    consumer.seek(source, 0)
    model = LogisticModel(Path(MODEL_PATH))
    engine = StreamingEngine(model=model)
    expected = len(range(partition, count // GROUP_SIZE, PARTITIONS)) * GROUP_SIZE
    routes, matrix, scores, scoring_us, kafka_ms = (Counter() for _ in range(5))
    profiles = defaultdict(Counter)
    processed = 0
    last_progress = time.monotonic()
    first = None
    try:
        while processed < expected:
            batches = consumer.poll(timeout_ms=1000, max_records=4096)
            records = batches.get(source, [])
            if not records and time.monotonic() - last_progress > 300:
                raise TimeoutError(f"Partition {partition} stalled at {processed}/{expected}")
            for record in records:
                if first is None:
                    first = time.time()
                index = processed % GROUP_SIZE
                group = partition + (processed // GROUP_SIZE) * PARTITIONS
                event = json.loads(record.value)
                expected_id = f"tx_eval_{group * GROUP_SIZE + index}"
                if record.offset != processed or event["transaction_id"] != expected_id:
                    raise ValueError(f"Offset or transaction ID mismatch in {source}: {expected_id}")
                name, positive_from = profile(group, seed)
                label = int(index >= positive_from)
                began = time.perf_counter_ns()
                result = engine.process(event)
                scoring_us[(time.perf_counter_ns() - began) // 1000] += 1
                kafka_ms[max(0, time.time_ns() // 1_000_000 - record.timestamp)] += 1
                route = result["route"]
                routes[route] += 1
                profiles[name][f"label_{label}"] += 1
                if route == "scored":
                    decision = result["decision"]
                    matrix[f"{label}:{decision}"] += 1
                    profiles[name][f"{label}:{decision}"] += 1
                    scores[f"{label}:{result['risk_score']!r}"] += 1
                processed += 1
            if records:
                last_progress = time.monotonic()
    finally:
        consumer.close()
    print(json.dumps({
        "partition": partition, "model_version": model.version, "processed": processed,
        "first": first, "last": time.time(), "routes": routes, "matrix": matrix,
        "profiles": profiles, "scores": scores, "scoring_us": scoring_us, "kafka_ms": kafka_ms,
    }), flush=True)


def kubectl(context, *args, **kwargs):
    return subprocess.run(
        ["kubectl", "--context", context, "-n", NAMESPACE, *args],
        check=True, text=True, encoding="utf-8", **kwargs,
    )


def _percentiles(histogram):
    cumulative = 0
    total = sum(histogram.values())
    result = {}
    targets = iter((50, 95, 99))
    target = next(targets)
    for value, weight in sorted((int(key), count) for key, count in histogram.items()):
        cumulative += weight
        while target and cumulative * 100 >= target * total:
            result[f"p{target}"] = value
            target = next(targets, None)
    return result


def _classification(matrix, positives):
    tp = sum(matrix[f"1:{decision}"] for decision in positives)
    fp = sum(matrix[f"0:{decision}"] for decision in positives)
    fn = sum(matrix[f"1:{decision}"] for decision in ("APPROVE", "REVIEW", "BLOCK") if decision not in positives)
    tn = sum(matrix[f"0:{decision}"] for decision in ("APPROVE", "REVIEW", "BLOCK") if decision not in positives)
    return {
        "tp": tp, "fp": fp, "tn": tn, "fn": fn,
        "accuracy": (tp + tn) / max(1, tp + tn + fp + fn),
        "precision": tp / max(1, tp + fp), "recall": tp / max(1, tp + fn),
        "specificity": tn / max(1, tn + fp), "false_positive_rate": fp / max(1, fp + tn),
        "f1": 2 * tp / max(1, 2 * tp + fp + fn),
    }


def _auc(scores):
    by_score = defaultdict(lambda: [0, 0])
    for key, count in scores.items():
        label, score = key.split(":", 1)
        by_score[float(score)][int(label)] += count
    total_negative = sum(counts[0] for counts in by_score.values())
    total_positive = sum(counts[1] for counts in by_score.values())
    tp = fp = pr = roc = 0
    for _, (neg, pos) in sorted(by_score.items(), reverse=True):
        roc += neg * (tp + pos / 2)
        tp += pos
        fp += neg
        if pos:
            pr += pos * tp / (tp + fp)
    return pr / max(1, total_positive), roc / max(1, total_positive * total_negative)


def run(context, count, seed, output):
    if count < GROUP_SIZE * PARTITIONS or count % (GROUP_SIZE * PARTITIONS):
        raise ValueError(f"Event count must be a positive multiple of {GROUP_SIZE * PARTITIONS}")
    topic = f"fraudstream-model-eval-{uuid4().hex[:10]}"
    source = Path(__file__).read_text(encoding="utf-8")
    image = kubectl(
        context, "get", "deployment/fraudstream-scoring",
        "-o", "jsonpath={.spec.template.spec.containers[0].image}", capture_output=True,
    ).stdout.strip()
    pods = [f"{topic}-{index}" for index in range(CONSUMER_PODS)] + [f"{topic}-producer"]
    resources = [{"apiVersion": "v1", "kind": "Pod", "metadata": {
        "name": name, "labels": {"fraudstream-evaluation": topic},
    }, "spec": {"restartPolicy": "Never", "activeDeadlineSeconds": 5400,
                "terminationGracePeriodSeconds": 2,
                "containers": [{"name": "evaluation", "image": image, "imagePullPolicy": "Never",
                                "command": ["sleep", "5400"]}]}} for name in pods]
    print(f"Evaluation topic: {topic}. Source: synthetic labeled scenarios.", flush=True)
    kubectl(context, "exec", "kafka-0", "--", "/opt/kafka/bin/kafka-topics.sh",
            "--bootstrap-server", BROKER, "--create", "--topic", topic, "--partitions", str(PARTITIONS),
            "--replication-factor", "1", "--config", "retention.ms=86400000", timeout=45)
    try:
        kubectl(context, "create", "-f", "-", input=json.dumps({"apiVersion": "v1", "kind": "List", "items": resources}))
        kubectl(context, "wait", "--for=condition=Ready", "pod", "-l", f"fraudstream-evaluation={topic}", "--timeout=90s")
        def collect(partition):
            result = kubectl(context, "exec", "-i", pods[partition % CONSUMER_PODS], "--", "python", "-",
                             "consume", topic, str(count), str(seed), str(partition),
                             input=source, capture_output=True, timeout=5400)
            print(f"Partition {partition} finished", flush=True)
            return json.loads(result.stdout)
        with ThreadPoolExecutor(max_workers=PARTITIONS) as pool:
            futures = [pool.submit(collect, index) for index in range(PARTITIONS)]
            command = ["kubectl", "--context", context, "-n", NAMESPACE, "exec", "-i", pods[-1],
                       "--", "python", "-", "produce", topic, str(count), str(seed)]
            with subprocess.Popen(command, text=True, encoding="utf-8", stdin=subprocess.PIPE,
                                  stdout=subprocess.PIPE) as proc:
                proc.stdin.write(source)
                proc.stdin.close()
                last_line = ""
                for line in proc.stdout:
                    print(line.rstrip(), flush=True)
                    last_line = line
                if proc.wait():
                    raise RuntimeError("Kafka producer failed")
            ingest = json.loads(last_line)
            shards = [future.result() for future in futures]

        result = summarize(topic, count, seed, ingest, shards)
        output.parent.mkdir(parents=True, exist_ok=True)
        output.write_text(json.dumps(result, indent=2) + "\n", encoding="utf-8")
        print(f"Report: {output}", flush=True)
    finally:
        kubectl(context, "delete", "pod", "-l", f"fraudstream-evaluation={topic}",
                "--ignore-not-found", "--wait=false")


def summarize(topic, count, seed, ingest, shards):
    model_versions = {shard["model_version"] for shard in shards}
    received = sum(shard["processed"] for shard in shards)
    if received != count or len(model_versions) != 1:
        raise ValueError("Evaluation count or model version did not reconcile")
    totals = {key: Counter() for key in ("routes", "matrix", "scores", "scoring_us", "kafka_ms")}
    profiles = defaultdict(Counter)
    for shard in shards:
        for key, value in totals.items():
            value.update(shard[key])
        for key, value in shard["profiles"].items():
            profiles[key].update(value)
    positive = sum(value["label_1"] for value in profiles.values())
    pr_auc, roc_auc = _auc(totals["scores"])
    ingest_seconds = ingest["produce_ended"] - ingest["produce_started"]
    elapsed = max(shard["last"] for shard in shards) - ingest["produce_started"]
    return {
        "topic": topic, "model_version": model_versions.pop(), "seed": seed,
        "events_sent": ingest["published"], "events_received": received,
        "ground_truth_positive": positive, "ground_truth_negative": received - positive,
        "routes": totals["routes"], "decision_matrix": totals["matrix"],
        "review_or_block": _classification(totals["matrix"], ("REVIEW", "BLOCK")),
        "block_only": _classification(totals["matrix"], ("BLOCK",)),
        "score_average_precision": pr_auc, "score_roc_auc": roc_auc,
        "profiles": {name: {**values, **_classification(values, ("REVIEW", "BLOCK"))}
                     for name, values in sorted(profiles.items())},
        "ingest_seconds": ingest_seconds, "ingest_events_per_second": received / ingest_seconds,
        "total_seconds": elapsed, "end_to_end_events_per_second": received / elapsed,
        "scoring_latency_us": _percentiles(totals["scoring_us"]),
        "kafka_send_to_scored_ms": _percentiles(totals["kafka_ms"]),
    }


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    modes = parser.add_subparsers(dest="mode", required=True)
    runner = modes.add_parser("run")
    runner.add_argument("--context", default="kind-fraudstream-cluster")
    runner.add_argument("--events", type=int, default=1_000_000)
    runner.add_argument("--seed", type=int, default=20261221)
    runner.add_argument("--output", type=Path, required=True)
    for mode in ("produce", "consume"):
        worker = modes.add_parser(mode)
        worker.add_argument("topic")
        worker.add_argument("count", type=int)
        worker.add_argument("seed", type=int)
        if mode == "consume":
            worker.add_argument("partition", type=int)
    args = parser.parse_args()
    if args.mode == "run":
        run(args.context, args.events, args.seed, args.output)
    else:
        import sys
        sys.path[:0] = ["/app/data-generator", "/app/streaming"]
        if args.mode == "consume":
            consume(args.topic, args.count, args.seed, args.partition)
        else:
            produce(args.topic, args.count, args.seed)
