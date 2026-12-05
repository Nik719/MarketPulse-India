"""Headline sentiment from -1 (very negative) to +1 (very positive).

* ``LexiconScorer``  default: a small finance word list with negation handling. Deterministic,
                     instant, no downloads; used in CI and as the fallback.
* ``FinbertScorer``  ProsusAI/finbert via transformers (``SENTIMENT_MODEL=finbert``). Score is
                     P(positive) - P(negative). Needs ``requirements-nlp.txt``; loads on first use.
"""

from __future__ import annotations

import re
from dataclasses import dataclass


def _words(text: str) -> set[str]:
    return set(text.split())


POSITIVE = _words(
    """surge surges surged jump jumps jumped rally rallies rallied gain gains gained rise rises rose soar
    soars soared beat beats strong stronger growth profit profits upgrade upgrades upgraded outperform
    bullish buy boost boosts boosted win wins won expansion expands recovery recovers improve improves
    improved approval approves approved dividend bonus robust positive optimism upbeat accelerate
    breakthrough milestone upside"""
)
NEGATIVE = _words(
    """fall falls fell drop drops dropped plunge plunges plunged slump slumps slumped tumble tumbles
    tumbled loss losses decline declines declined weak weaker miss misses missed downgrade downgrades
    downgraded underperform bearish sell selloff cut cuts probe fraud penalty fine fined lawsuit default
    defaults concern concerns fears fear risk risks slowdown layoffs resign resigns resigned warning
    warns warned crash crashes disappoint disappoints disappointing negative pressure scam raid ban bans
    shortfall downside"""
)
BIGRAMS = {
    ("record", "high"): 1.0,
    ("record", "low"): -1.0,
    ("all-time", "high"): 1.0,
    ("all-time", "low"): -1.0,
    ("52-week", "high"): 1.0,
    ("52-week", "low"): -1.0,
}
NEGATORS = {"not", "no", "never", "without", "unlikely", "fails", "fail", "failed", "denies", "denied"}
TOKEN = re.compile(r"[a-z0-9][a-z0-9'\-]*")
LABEL_THRESHOLD = 0.15


@dataclass(frozen=True)
class Score:
    score: float
    label: str
    model: str


def label_for(score: float) -> str:
    if score >= LABEL_THRESHOLD:
        return "positive"
    if score <= -LABEL_THRESHOLD:
        return "negative"
    return "neutral"


class LexiconScorer:
    name = "lexicon-v1"

    def score(self, title: str, summary: str = "") -> Score:
        text = f"{title} {title} {summary}".lower()  # the headline counts double
        tokens = TOKEN.findall(text)
        pos = neg = 0.0
        i = 0
        while i < len(tokens):
            value = 0.0
            step = 1
            if i + 1 < len(tokens) and (tokens[i], tokens[i + 1]) in BIGRAMS:
                value, step = BIGRAMS[(tokens[i], tokens[i + 1])], 2
            elif tokens[i] in POSITIVE:
                value = 1.0
            elif tokens[i] in NEGATIVE:
                value = -1.0
            if value and any(t in NEGATORS for t in tokens[max(0, i - 2) : i]):
                value = -value
            if value > 0:
                pos += value
            elif value < 0:
                neg += -value
            i += step
        score = (pos - neg) / (pos + neg + 1.0)
        return Score(round(score, 4), label_for(score), self.name)


class FinbertScorer:
    name = "finbert"

    def __init__(self):
        from transformers import pipeline  # imported late: heavy and optional

        self._pipe = pipeline("text-classification", model="ProsusAI/finbert", top_k=None, truncation=True)

    def score(self, title: str, summary: str = "") -> Score:
        text = f"{title}. {summary}".strip()[:512]
        probs = {r["label"].lower(): r["score"] for r in self._pipe(text)[0]}
        score = probs.get("positive", 0.0) - probs.get("negative", 0.0)
        return Score(round(score, 4), label_for(score), self.name)


def get_scorer(model: str = "lexicon"):
    if model == "finbert":
        try:
            return FinbertScorer()
        except Exception as exc:  # fall back so the stream keeps flowing
            import logging

            logging.getLogger(__name__).warning("FinBERT unavailable (%s); using the lexicon scorer", exc)
    return LexiconScorer()
