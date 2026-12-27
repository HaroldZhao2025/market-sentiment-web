from __future__ import annotations

import gzip
import math
import json
from pathlib import Path
from typing import Any

from .finbert import SCORE_VERSION
from .v5_news import score_key


class ReusableNewsScorer:
    def __init__(self, cache_path: Path, batch_size: int = 32):
        self.cache_path = cache_path
        self.batch_size = batch_size
        self.defer_writes = False
        self.cache: dict[str, float] = {}
        self.model = None
        self._dirty = False
        if cache_path.exists():
            try:
                with gzip.open(cache_path, "rt", encoding="utf-8") as handle:
                    self.cache = {
                        k: float(v) for k, v in json.load(handle).items()
                        if k.startswith(SCORE_VERSION + ":") and math.isfinite(float(v)) and abs(float(v)) <= 1
                    }
            except Exception:
                self.cache = {}

    def _key(self, title: object) -> str:
        return score_key(title)

    def flush(self) -> None:
        if not self._dirty:
            return
        self.cache_path.parent.mkdir(parents=True, exist_ok=True)
        tmp = self.cache_path.with_suffix(self.cache_path.suffix + ".tmp")
        with gzip.open(tmp, "wt", encoding="utf-8", compresslevel=6) as handle:
            json.dump(self.cache, handle, ensure_ascii=False, separators=(",", ":"))
        tmp.replace(self.cache_path)
        self._dirty = False

    def score(self, items: list[dict[str, Any]]) -> list[dict[str, Any]]:
        keys = [self._key(row.get("title")) for row in items]
        # Reuse versioned retained scores even when the runner's ephemeral cache was evicted.
        for key, row in zip(keys, items):
            value = row.get("s")
            if (row.get("score_version") == SCORE_VERSION and type(value) in (int, float)
                    and math.isfinite(value) and abs(value) <= 1):
                self.cache.setdefault(key, float(value))
        missing = list(dict.fromkeys((key, str(row.get("title") or ""))
                                     for key, row in zip(keys, items) if key not in self.cache))
        if missing:
            if self.model is None:
                from .finbert import FinBERT
                self.model = FinBERT()
            scores = self.model.score([title for _, title in missing], batch_size=self.batch_size)
            if len(scores) != len(missing) or any(not math.isfinite(s) or abs(s) > 1 for s in scores):
                raise ValueError("Invalid news score batch")
            for (key, _), score in zip(missing, scores):
                self.cache[key] = float(score)
            self._dirty = True
            if not self.defer_writes:
                self.flush()
        output = []
        for row, key in zip(items, keys):
            clean = dict(row)
            clean["s"] = round(self.cache[key], 6) if key in self.cache else None
            clean["score_version"] = SCORE_VERSION
            output.append(clean)
        return output
