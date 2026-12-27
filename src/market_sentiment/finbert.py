"""Shared scoring contract for company news and earnings calls."""
from __future__ import annotations

import math
from collections.abc import Mapping

SCORE_VERSION = "prosus-finbert-pos-minus-neg-v2"


def sentiment_columns(id2label: Mapping) -> tuple[int, int]:
    # Model configs may serialize column numbers as strings.
    columns = {str(label).strip().lower(): int(i) for i, label in id2label.items()}
    if (len(id2label) != 3 or set(columns) != {"positive", "neutral", "negative"}
            or set(columns.values()) != {0, 1, 2}):
        raise ValueError("Expected FinBERT positive, negative and neutral columns")
    return columns["positive"], columns["negative"]


class FinBERT:
    """P(positive) - P(negative), independent of the model's output order."""

    def __init__(self, model_name: str = "ProsusAI/finbert"):
        # Keep offline validation and scheduling independent of ML dependencies.
        import torch
        from transformers import AutoTokenizer, AutoModelForSequenceClassification

        self.device = torch.device("cpu")
        self.tokenizer = AutoTokenizer.from_pretrained(model_name, use_fast=True)
        self.model = AutoModelForSequenceClassification.from_pretrained(model_name)
        self.positive, self.negative = sentiment_columns(self.model.config.id2label)
        self.model.to(self.device)
        self.model.eval()

    def score(self, texts: list[str], batch_size: int = 16) -> list[float]:
        if not texts:
            return []
        import torch

        out: list[float] = []
        with torch.no_grad():
            for i in range(0, len(texts), batch_size):
                batch = ["" if t is None else str(t) for t in texts[i:i + batch_size]]
                enc = self.tokenizer(
                    batch, padding=True, truncation=True, max_length=256, return_tensors="pt"
                )
                logits = self.model(**{k: v.to(self.device) for k, v in enc.items()}).logits
                probs = torch.softmax(logits, dim=-1)
                scores = (probs[:, self.positive] - probs[:, self.negative]).cpu().tolist()
                if len(scores) != len(batch) or any(not math.isfinite(x) or abs(x) > 1 for x in scores):
                    raise ValueError("Invalid FinBERT batch")
                out.extend(float(x) for x in scores)
        return out
