"""Portable inference for the Logistic Regression model used by the worker."""

import json
import math
from pathlib import Path


FEATURES = ("tx_count_5m", "failed_tx_count_10m", "unique_cards_per_device_1h", "amount_jump")


class LogisticModel:
    def __init__(self, path: Path):
        artifact = json.loads(path.read_text(encoding="utf-8"))
        self.version = artifact["version"]
        self.coefficients = artifact["coefficients"]
        self.intercept = artifact["intercept"]
        self.review_threshold = artifact["review_threshold"]
        self.block_threshold = artifact["block_threshold"]
        if (
            tuple(artifact["features"]) != FEATURES
            or len(self.coefficients) != len(FEATURES)
            or not all(math.isfinite(value) for value in (*self.coefficients, self.intercept))
            or not 0 < self.review_threshold <= self.block_threshold <= 1
        ):
            raise ValueError(f"Invalid Logistic Regression artifact: {path}")

    def score(self, features: dict) -> float:
        logit = self.intercept + sum(
            weight * features[name] for name, weight in zip(FEATURES, self.coefficients)
        )
        if logit >= 0:
            return 1 / (1 + math.exp(-logit))
        likelihood = math.exp(logit)
        return likelihood / (1 + likelihood)

    def decision(self, score: float) -> str:
        if score >= self.block_threshold and self.block_threshold < 1:
            return "BLOCK"
        if score >= self.review_threshold:
            return "REVIEW"
        return "APPROVE"
