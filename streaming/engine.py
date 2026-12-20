"""Stateful, deterministic online fraud scoring engine."""
from __future__ import annotations
from collections import defaultdict, deque
from datetime import timedelta
from math import log1p
from pathlib import Path
from typing import Any
import sys
ROOT=Path(__file__).resolve().parents[1]; sys.path.insert(0,str(ROOT/"data-generator"))
from schema import normalize_event, parse_event_time, validate_event
from metrics import EVENTS, DECISIONS, LATENCY
from logistic_model import LogisticModel

class StreamingEngine:
    def __init__(self, watermark_minutes=10, model: LogisticModel | None = None):
        self.watermark=timedelta(minutes=watermark_minutes); self.seen=set(); self.max_time=None
        self.cards=defaultdict(deque); self.failures=defaultdict(deque); self.devices=defaultdict(deque)
        self.model = model
        self.last_amounts = {}
    @staticmethod
    def _trim(q,now,delta):
        while q and q[0][0] < now-delta: q.popleft()
    def process(self,event:dict[str,Any])->dict[str,Any]:
        with LATENCY.time():
         return self._process(event)
    def _process(self,event:dict[str,Any])->dict[str,Any]:
        raw = event
        event, _ = normalize_event(raw)
        issues=validate_event(event)
        if issues: EVENTS.labels("invalid").inc(); return {"route":"invalid","issues":issues,"event":raw}
        if event["transaction_id"] in self.seen: EVENTS.labels("duplicate").inc(); return {"route":"duplicate","issues":["DQ-08"],"event":event}
        self.seen.add(event["transaction_id"]); ts=parse_event_time(event["event_time"])
        if self.max_time and ts < self.max_time-self.watermark: EVENTS.labels("late").inc(); return {"route":"late","issues":["DQ-09"],"event":event}
        self.max_time=max(self.max_time,ts) if self.max_time else ts
        card_id = event["card_id_hash"]
        amount = float(event["amount"])
        previous = self.last_amounts.get(card_id)
        amount_jump = 0.0
        if previous and timedelta(0) < ts - previous[0] <= timedelta(days=7):
            amount_jump = max(0.0, log1p(amount) - log1p(previous[1]))
        if previous is None or ts >= previous[0]:
            self.last_amounts[card_id] = (ts, amount)
        card=self.cards[event["card_id_hash"]]; card.append((ts,event["amount"])); self._trim(card,ts,timedelta(minutes=5))
        failed=self.failures[event["card_id_hash"]]
        if event["transaction_status"]=="failed":failed.append((ts,1))
        self._trim(failed,ts,timedelta(minutes=10)); device=self.devices[event["device_id_hash"]]; device.append((ts,event["card_id_hash"])); self._trim(device,ts,timedelta(hours=1))
        features={"tx_count_5m":len(card),"failed_tx_count_10m":len(failed),"unique_cards_per_device_1h":len({x[1] for x in device}),"amount_jump":amount_jump}
        reasons=[]
        if features["tx_count_5m"]>=5:reasons.append("velocity: tx_count_5m >= 5")
        if features["failed_tx_count_10m"]>=3:reasons.append("card_testing: failed_tx_count_10m >= 3")
        if features["unique_cards_per_device_1h"]>=3:reasons.append("device_sharing: unique_cards_per_device_1h >= 3")
        if self.model:
            score = self.model.score(features)
            decision = self.model.decision(score)
            version = self.model.version
            if decision == "APPROVE":
                reasons = []
            else:
                reasons = [f"Logistic Regression score {score:.4f} triggered {decision}", *reasons]
        else:
            score = min(.99, .45 + .15 * len(reasons)) if reasons else .02
            decision = "BLOCK" if len(reasons) >= 2 else "REVIEW" if reasons else "APPROVE"
            version = "rules-v1"
        EVENTS.labels("scored").inc()
        DECISIONS.labels(decision).inc()
        return {"route":"scored","event":event,"features":features,"risk_score":score,"decision":decision,"trigger_reasons":reasons,"alert":decision != "APPROVE","model_version":version}
