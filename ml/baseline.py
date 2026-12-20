"""Train and export a Logistic Regression baseline on synthetic transactions."""
from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

import joblib
from sklearn.linear_model import LogisticRegression
from sklearn.metrics import (
    average_precision_score, precision_recall_curve,
    precision_recall_fscore_support, roc_auc_score,
)

ROOT = Path(__file__).resolve().parents[1]
sys.path[:0] = [str(ROOT / "data-generator"), str(ROOT / "streaming")]
from engine import StreamingEngine
from logistic_model import FEATURES
from scenarios import SCENARIOS, generate

VERSION = "logistic-synthetic-v2"


def build_dataset(seed=42):
    rows, labels = [], []
    options = {"rate": 8, "duration": 15, "seed": seed}
    background_count = len(generate("normal", **options))
    for scenario in SCENARIOS:
        engine = StreamingEngine()
        events = generate(scenario, **options)
        for index, event in enumerate(events):
            result = engine.process(event)
            if result["route"] != "scored":
                continue
            injected = index >= background_count
            label = injected and (scenario != "high_value_anomaly" or index == len(events) - 1)
            rows.append([result["features"][name] for name in FEATURES])
            labels.append(int(label))
    return rows, labels


def _dataset_for_seeds(seeds):
    rows, labels = [], []
    for seed in seeds:
        run_rows, run_labels = build_dataset(seed)
        rows.extend(run_rows)
        labels.extend(run_labels)
    return rows, labels


def train(output: Path, seed=42, serving_output: Path | None = None):
    train_x, train_y = _dataset_for_seeds(range(seed, seed + 12))
    validation_x, validation_y = _dataset_for_seeds(range(seed + 12, seed + 16))
    test_x, test_y = _dataset_for_seeds(range(seed + 16, seed + 20))
    model = LogisticRegression(class_weight="balanced", max_iter=1000, random_state=seed)
    model.fit(train_x, train_y)

    validation_scores = model.predict_proba(validation_x)[:, 1]
    precision, recall, thresholds = precision_recall_curve(validation_y, validation_scores)
    points = list(zip(thresholds, precision, recall))
    review_threshold, _, _ = max(
        points, key=lambda point: 2 * point[1] * point[2] / (point[1] + point[2] or 1),
    )
    block_threshold = next(
        (threshold for threshold, p, r in points
         if threshold > review_threshold and p >= 0.98 and r >= 0.20),
        1.0,
    )

    scores = model.predict_proba(test_x)[:, 1]
    precision, recall, f1, _ = precision_recall_fscore_support(
        test_y, scores >= review_threshold, average="binary", zero_division=0,
    )
    metrics = {
        "version": VERSION,
        "seed": seed,
        "validation_pr_auc": average_precision_score(validation_y, validation_scores),
        "pr_auc": average_precision_score(test_y, scores),
        "roc_auc": roc_auc_score(test_y, scores),
        "precision": precision,
        "recall": recall,
        "f1": f1,
        "train_rows": len(train_x),
        "validation_rows": len(validation_x),
        "test_rows": len(test_x),
        "test_positives": sum(test_y),
        "label_source": "synthetic injected events",
    }
    output.parent.mkdir(parents=True, exist_ok=True)
    joblib.dump({"model": model, "features": FEATURES, "metrics": metrics, "version": VERSION}, output)
    if serving_output:
        serving_output.parent.mkdir(parents=True, exist_ok=True)
        serving_output.write_text(json.dumps({
            "version": VERSION,
            "features": FEATURES,
            "coefficients": model.coef_[0].tolist(),
            "intercept": float(model.intercept_[0]),
            "review_threshold": float(review_threshold),
            "block_threshold": float(block_threshold),
            "metrics": metrics,
        }, indent=2) + "\n", encoding="utf-8")
    return metrics


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--output", type=Path, default=Path("out/models/baseline-synthetic-v2.joblib"))
    parser.add_argument("--serving-output", type=Path)
    parser.add_argument("--seed", type=int, default=42)
    args = parser.parse_args()
    print(json.dumps(train(args.output, args.seed, args.serving_output), indent=2))
