from __future__ import annotations
import sys
from pathlib import Path
from unittest.mock import Mock

import joblib
import pytest

ROOT=Path(__file__).resolve().parents[1];sys.path.insert(0,str(ROOT/"ml"))
from baseline import train
from cassandra_sink import write_decision
from engine import StreamingEngine
from logistic_model import FEATURES, LogisticModel
from scenarios import generate


def test_synthetic_baseline_trains_and_writes_versioned_artifact(tmp_path):
    output = tmp_path / "baseline.joblib"
    artifact = tmp_path / "model.json"
    metrics = train(output, seed=7, serving_output=artifact)
    assert metrics["train_rows"] > 0 and metrics["pr_auc"] > 0.5
    assert metrics["label_source"] == "synthetic injected events"

    scorer = LogisticModel(artifact)
    engine = StreamingEngine(model=scorer)
    results = [
        engine.process(event)
        for event in generate("high_value_anomaly", rate=8, duration=15, seed=19)
    ]
    sklearn_model = joblib.load(output)["model"]
    expected = sklearn_model.predict_proba(
        [[result["features"][name] for name in FEATURES] for result in results]
    )[:, 1]
    assert [result["risk_score"] for result in results] == pytest.approx(expected)
    assert results[0]["decision"] == "APPROVE"
    alert = results[-1]
    assert alert["alert"] and alert["model_version"] == metrics["version"]

    session = Mock()
    write_decision(session, alert)
    risk, dashboard, fraud_alert = session.execute.call_args_list
    assert risk.args[1][-1] == metrics["version"]
    assert dashboard.args[1][3] == alert["risk_score"]
    assert "fraudstream.fraud_alert" in fraud_alert.args[0]
