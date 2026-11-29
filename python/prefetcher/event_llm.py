from __future__ import annotations

import json
import logging
import re
from dataclasses import dataclass, field
from typing import Any, Awaitable, Callable

import httpx

logger = logging.getLogger(__name__)

_JSON_FENCE_RE = re.compile(r"```(?:json)?\s*(\{.*?\})\s*```", re.DOTALL)
_SECRET_RE = re.compile(r"(?i)(bearer\s+|token=|password=|secret=|api_key=)([^\s\"'&,;]+)")
_EMAIL_RE = re.compile(r"[a-zA-Z0-9._%+\-]+@[a-zA-Z0-9.\-]+\.[a-zA-Z]{2,}")


def default_redact_text(text: str) -> str:
    """Default framework-agnostic secret/email scrubber."""
    out = _SECRET_RE.sub(r"\1[REDACTED]", str(text or ""))
    return _EMAIL_RE.sub("[EMAIL]", out)


@dataclass(frozen=True)
class EventContext:
    tenant: str
    timestamp_utc: str
    trigger: str
    day_of_week: str = ""
    calendar_flags: list[str] = field(default_factory=list)
    alert_name: str = ""
    affected_service: str = ""
    summary: str = ""


@dataclass(frozen=True)
class TemplateCandidate:
    id: str
    template: str
    endpoint: str = "/api/v1/query_range"
    window_sec: int = 3600
    step_sec: int = 60
    avg_duration_ms: float = 0.0
    partition: str = ""
    intent: str = ""
    asset: str = ""


@dataclass(frozen=True)
class RecentMiss:
    predicted: list[str]
    actual: list[str]
    when: str = ""


@dataclass(frozen=True)
class EventPrediction:
    candidate: TemplateCandidate
    confidence: float
    window_sec: int
    reason: str


def build_closed_menu_messages(
    event: EventContext,
    candidates: list[TemplateCandidate],
    recent_misses: list[RecentMiss] | None = None,
    *,
    max_k: int = 5,
    redact_fn: Callable[[str], str] = default_redact_text,
) -> list[dict[str, str]]:
    """Build redacted closed-menu messages that prohibit inventing queries."""
    ctx_payload = {
        "tenant": redact_fn(event.tenant),
        "timestamp_utc": event.timestamp_utc,
        "day_of_week": event.day_of_week,
        "calendar_flags": list(event.calendar_flags),
        "trigger": redact_fn(event.trigger),
        "alert_name": redact_fn(event.alert_name),
        "affected_service": redact_fn(event.affected_service),
        "summary": redact_fn(event.summary),
    }
    misses_payload = [
        {
            "predicted": list(m.predicted),
            "actual": list(m.actual),
            "when": redact_fn(m.when),
        }
        for m in (recent_misses or [])[-10:]
    ]
    menu_payload = [
        {
            "id": c.id,
            "template": redact_fn(c.template),
            "endpoint": c.endpoint,
            "window_sec": c.window_sec,
            "avg_duration_ms": round(c.avg_duration_ms, 1),
        }
        for c in candidates[:50]
    ]

    system_msg = (
        "You are a predictive query cache planner (Brain 2). "
        f"Select up to {max_k} candidate IDs from the provided `candidates` list that "
        "users or dashboards will query next given the event context and recent misses. "
        "STRICT RULES: Never invent query strings or unknown IDs. Only select exact `id` "
        "values present in `candidates`. Respond with strict JSON: "
        '{"predictions":[{"id":"...","confidence":0.0,"window_sec":3600,"reason":"..."}]}.'
    )
    user_payload = {
        "context": ctx_payload,
        "recent_misses": misses_payload,
        "candidates": menu_payload,
    }
    return [
        {"role": "system", "content": system_msg},
        {"role": "user", "content": json.dumps(user_payload, ensure_ascii=True)},
    ]


def _extract_json_dict(raw_text: str) -> dict[str, Any]:
    text = str(raw_text or "").strip()
    if not text:
        return {}
    fence = _JSON_FENCE_RE.search(text)
    if fence:
        text = fence.group(1).strip()
    try:
        parsed = json.loads(text)
        return parsed if isinstance(parsed, dict) else {}
    except ValueError:
        start = text.find("{")
        end = text.rfind("}")
        if start != -1 and end > start:
            try:
                parsed = json.loads(text[start : end + 1])
                return parsed if isinstance(parsed, dict) else {}
            except ValueError:
                return {}
        return {}


def parse_and_validate_predictions(
    raw_text: str,
    candidates: list[TemplateCandidate],
    *,
    max_k: int = 5,
    redact_fn: Callable[[str], str] = default_redact_text,
) -> list[EventPrediction]:
    """Parse LLM JSON output and strictly enforce closed-menu candidate grounding."""
    if max_k <= 0 or not candidates:
        return []
    parsed = _extract_json_dict(raw_text)
    raw_items = parsed.get("predictions")
    if not isinstance(raw_items, list):
        return []

    by_id = {c.id: c for c in candidates if c.id}
    seen: set[str] = set()
    validated: list[EventPrediction] = []

    for item in raw_items:
        if not isinstance(item, dict):
            continue
        cid = str(item.get("id") or "").strip()
        cand = by_id.get(cid)
        if cand is None or cid in seen:
            continue
        seen.add(cid)

        try:
            conf = float(item.get("confidence", 0.5))
        except (TypeError, ValueError):
            conf = 0.5
        conf = max(0.0, min(1.0, conf))

        try:
            win_sec = int(item.get("window_sec") or cand.window_sec or 3600)
        except (TypeError, ValueError):
            win_sec = cand.window_sec or 3600
        if win_sec <= 0:
            win_sec = cand.window_sec or 3600

        reason = redact_fn(str(item.get("reason") or "event_llm"))[:200]
        validated.append(
            EventPrediction(
                candidate=cand,
                confidence=conf,
                window_sec=win_sec,
                reason=reason,
            )
        )

    validated.sort(key=lambda p: p.confidence, reverse=True)
    return validated[:max_k]


CompleteFn = Callable[[list[dict[str, str]], str], Awaitable[str]]


class EventLLMPredictor:
    """Framework-agnostic Brain 2 predictor over a pluggable async `complete_fn`."""

    def __init__(
        self,
        complete_fn: CompleteFn,
        *,
        redact_fn: Callable[[str], str] = default_redact_text,
    ) -> None:
        self._complete_fn = complete_fn
        self._redact_fn = redact_fn

    async def predict_with_profiles(
        self,
        event: EventContext,
        candidates: list[TemplateCandidate],
        profiles: list[str],
        recent_misses: list[RecentMiss] | None = None,
        *,
        max_k: int = 5,
    ) -> list[EventPrediction]:
        if not candidates or max_k <= 0 or not profiles:
            return []
        messages = build_closed_menu_messages(
            event,
            candidates,
            recent_misses,
            max_k=max_k,
            redact_fn=self._redact_fn,
        )
        for profile in profiles:
            try:
                raw = await self._complete_fn(messages, profile)
                preds = parse_and_validate_predictions(
                    str(raw),
                    candidates,
                    max_k=max_k,
                    redact_fn=self._redact_fn,
                )
                if preds:
                    return preds
            except Exception as exc:
                logger.warning("Brain 2 LLM call failed for profile=%s: %s", profile, exc)
                continue
        return []

    @staticmethod
    async def submit_candidates(
        predictions: list[EventPrediction],
        *,
        tenant: str,
        target_url: str,
        endpoint_path: str = "/v1/prefetch/candidates",
        token: str = "",
        client: httpx.AsyncClient | None = None,
    ) -> dict[str, Any]:
        payload = {
            "candidates": [
                {
                    "tenant": tenant,
                    "partition": p.candidate.partition,
                    "intent": p.candidate.intent,
                    "asset": p.candidate.asset,
                    "endpoint": p.candidate.endpoint,
                    "queryTemplate": p.candidate.template,
                    "templateHash": p.candidate.id,
                    "windowSec": p.window_sec,
                    "stepSec": p.candidate.step_sec,
                    "brain": "event_llm",
                    "score": p.confidence * max(p.candidate.avg_duration_ms, 100.0),
                    "confidence": p.confidence,
                    "reason": p.reason,
                }
                for p in predictions
            ]
        }
        headers = {"Content-Type": "application/json"}
        if token:
            headers["Authorization"] = f"Bearer {token}"

        url = f"{target_url.rstrip('/')}/{endpoint_path.lstrip('/')}"
        if client is not None:
            resp = await client.post(url, json=payload, headers=headers)
            resp.raise_for_status()
            return resp.json()
        async with httpx.AsyncClient(timeout=10.0) as own_client:
            resp = await own_client.post(url, json=payload, headers=headers)
            resp.raise_for_status()
            return resp.json()
