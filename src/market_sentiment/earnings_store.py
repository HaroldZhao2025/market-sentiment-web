"""Non-destructive updates shared by the refresh and transcript jobs."""
from __future__ import annotations

import json
import math
from pathlib import Path

from .finbert import SCORE_VERSION

FIELDS = ("overall_sentiment", "prepared_sentiment", "qa_sentiment", "qa_tone_shift")


def populated(call: dict) -> set[str]:
    summary = call.get("summary")
    if not isinstance(summary, dict):
        return set()
    return {k for k in FIELDS if type(summary.get(k)) in (int, float) and math.isfinite(summary[k])}


def complete_call(call: dict) -> bool:
    return len(populated(call)) == len(FIELDS)


def read_earnings(path: Path) -> dict:
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
    except FileNotFoundError:
        return {}
    if not isinstance(data, dict) or (data.get("symbol") and data["symbol"] != path.stem):
        raise ValueError(f"Unexpected earnings record: {path}")
    for field in ("calls", "earnings_history", "filing_fallback", "call_links",
                  "issuer_mismatch_calls", "issuer_mismatch_links", "invalid_section_calls"):
        rows = data.get(field, [])
        if not isinstance(rows, list) or not all(isinstance(row, dict) for row in rows):
            raise ValueError(f"Invalid retained {field}: {path}")
    return data


def merge_rows(old: list, fresh: list, key: str) -> list:
    result = list(old)
    positions = {row[key]: i for i, row in enumerate(result) if row.get(key)}
    for row in fresh:
        value = row.get(key)
        if not value:
            if row not in result:
                result.append(row)
            continue
        if value not in positions:
            positions[value] = len(result)
            result.append(row)
            continue
        i = positions[value]
        prior = result[i]
        if key == "source_url":
            # Never synthesize a tone shift by stitching incompatible calls together.
            better = populated(prior) < populated(row)
            corrected = (complete_call(row) and row.get("score_version") == SCORE_VERSION
                         and prior.get("score_version") != SCORE_VERSION)
            if better or corrected:
                # Keep non-score annotations on this document (e.g. price reaction).
                result[i] = {**prior, **row}
                for field in ("date", "quarter"):
                    if prior.get(field) and not row.get(field):
                        result[i][field] = prior[field]
        else:
            result[i] = {**prior, **{k: v for k, v in row.items() if v is not None and v != ""}}
    if key == "date":
        result.sort(key=lambda r: str(r.get("date") or ""), reverse=True)
    if key == "source_url":
        result.sort(key=lambda r: (complete_call(r), str(r.get("date") or ""),
                                   r.get("score_version") == SCORE_VERSION), reverse=True)
    return result


def merge_earnings(old: dict, fresh: dict) -> dict:
    result = {**old, **fresh}
    result["schema_version"] = max(int(item.get("schema_version") or 0) for item in (old, fresh))
    result["methodology"] = {**(old.get("methodology") or {}), **(fresh.get("methodology") or {})}
    for field, key in (("calls", "source_url"), ("earnings_history", "date"),
                       ("filing_fallback", "url"), ("call_links", "url")):
        result[field] = merge_rows(old.get(field, []), fresh.get(field, []), key)
    return result
