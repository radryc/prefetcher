from __future__ import annotations

import json
import sys
from pathlib import Path

import pytest

PKG_ROOT = Path(__file__).resolve().parent.parent
if str(PKG_ROOT) not in sys.path:
    sys.path.insert(0, str(PKG_ROOT))
_existing_pkg = sys.modules.get("prefetcher")
if _existing_pkg is not None and getattr(_existing_pkg, "__file__", None) is None:
    sys.modules.pop("prefetcher", None)

from prefetcher import (  # noqa: E402
    EventContext,
    EventLLMPredictor,
    TemplateCandidate,
    build_closed_menu_messages,
    parse_and_validate_predictions,
)


def test_standalone_closed_menu_grounding_and_redaction():
    cands = [
        TemplateCandidate(id="c1", template="rate(http_errors[5m])", avg_duration_ms=400.0),
        TemplateCandidate(id="c2", template="rate(db_latency[5m])", avg_duration_ms=300.0),
    ]
    ev = EventContext(
        tenant="acme",
        timestamp_utc="2026-11-29T09:00:00Z",
        trigger="alert_firing",
        summary="Bearer topsecret_tok and ops@acme.io",
    )
    msgs = build_closed_menu_messages(ev, cands)
    assert "topsecret_tok" not in msgs[1]["content"]
    assert "ops@acme.io" not in msgs[1]["content"]

    preds = parse_and_validate_predictions(
        json.dumps(
            {
                "predictions": [
                    {"id": "hallucinated", "confidence": 0.99},
                    {"id": "c2", "confidence": 0.85, "reason": "db check"},
                ]
            }
        ),
        cands,
    )
    assert [p.candidate.id for p in preds] == ["c2"]


@pytest.mark.anyio
async def test_standalone_predictor_fallback():
    cands = [TemplateCandidate(id="c1", template="up", avg_duration_ms=200.0)]
    ev = EventContext(tenant="acme", timestamp_utc="2026-11-29T09:00:00Z", trigger="deploy")

    seen: list[str] = []

    async def complete(messages, profile: str) -> str:
        seen.append(profile)
        if profile == "local":
            raise RuntimeError("offline")
        return json.dumps({"predictions": [{"id": "c1", "confidence": 0.9}]})

    predictor = EventLLMPredictor(complete)
    preds = await predictor.predict_with_profiles(ev, cands, ["local", "fallback"])
    assert seen == ["local", "fallback"]
    assert len(preds) == 1
