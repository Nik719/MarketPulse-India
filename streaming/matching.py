"""Tag headlines with the Nifty 50 companies they mention.

Aliases come from three places, each with a confidence:

* symbols written in capitals (``INFY``, ``TCS``)           -> high (a few ambiguous ones low)
* full company names without the legal suffix, and the hand-written
  ``dbt/seeds/company_aliases.csv`` (``Zomato``, ``L&T``)     -> high
* the first word of a name when it is unique (``Infosys``)   -> low

Longer aliases are matched first and their text is masked, so "HDFC Bank" is not also counted as
"HDFC". Low-confidence matches are stored but flagged, and the daily aggregate counts them
separately instead of silently joining them.
"""

from __future__ import annotations

import re
from dataclasses import dataclass
from pathlib import Path

import pandas as pd

from extractors.common.config import PROJECT_ROOT

LEGAL_SUFFIX = re.compile(r"\s+(ltd\.?|limited|inc\.?|corp\.?)$", re.I)
AMBIGUOUS_SYMBOLS = {"BSE", "BEL", "LT", "UPL", "TRENT", "HDFC", "TITAN"}  # common words or acronyms
AMBIGUOUS_NAMES = {"eternal", "titan", "trent"}  # one-word names that are also ordinary words
FIRST_WORD_STOPLIST = {"state", "power", "oil", "coal", "bharat", "tata", "max", "sun", "jio"}
CONFIDENCE_RANK = {"high": 2, "low": 1}


@dataclass(frozen=True)
class Alias:
    text: str
    symbol: str  # canonical company id (current symbol)
    kind: str  # symbol | name | alias | first_word
    confidence: str
    case_sensitive: bool = False


@dataclass(frozen=True)
class Mention:
    symbol: str
    matched_alias: str
    match_type: str
    confidence: str


def _pattern(alias: Alias) -> re.Pattern:
    flags = 0 if alias.case_sensitive else re.I
    return re.compile(rf"(?<![\w&]){re.escape(alias.text)}(?![\w&])", flags)


def build_aliases(project_root: Path = PROJECT_ROOT) -> list[Alias]:
    seeds = project_root / "dbt" / "seeds"
    companies = pd.read_csv(seeds / "nifty50_companies.csv")
    changes = pd.read_csv(seeds / "symbol_changes.csv")
    manual = pd.read_csv(seeds / "company_aliases.csv")
    canonical = {r.old_symbol.upper(): r.new_symbol.upper() for r in changes.itertuples()}

    aliases: list[Alias] = []
    first_words: dict[str, set[str]] = {}
    names: list[tuple[str, str]] = []

    for row in companies.itertuples():
        symbol = row.symbol.upper()
        company = canonical.get(symbol, symbol)
        confidence = "low" if symbol in AMBIGUOUS_SYMBOLS else "high"
        if len(symbol) >= 3 and symbol.isalnum():
            aliases.append(Alias(symbol, company, "symbol", confidence, case_sensitive=True))
        name = LEGAL_SUFFIX.sub("", row.company_name.strip())
        names.append((name, company))
        first_words.setdefault(name.split()[0].lower(), set()).add(company)
    for old, new in canonical.items():  # old symbols still appear in older headlines
        aliases.append(Alias(old, new, "symbol", "high", case_sensitive=True))
    for name, company in names:
        ambiguous = " " not in name and name.lower() in AMBIGUOUS_NAMES
        aliases.append(Alias(name, company, "name", "low" if ambiguous else "high"))
    for row in manual.itertuples():
        company = canonical.get(row.symbol.upper(), row.symbol.upper())
        aliases.append(Alias(row.alias.strip(), company, "alias", "high"))
    for word, owners in first_words.items():
        if len(owners) == 1 and len(word) >= 5 and word not in FIRST_WORD_STOPLIST:
            aliases.append(Alias(word, next(iter(owners)), "first_word", "low"))

    unique: dict[tuple[str, bool], Alias] = {}
    for a in aliases:  # first definition of a text wins (symbol/name/alias before first_word)
        unique.setdefault((a.text if a.case_sensitive else a.text.lower(), a.case_sensitive), a)
    return list(unique.values())


class CompanyMatcher:
    def __init__(self, aliases: list[Alias] | None = None):
        aliases = aliases if aliases is not None else build_aliases()
        self._compiled = [(a, _pattern(a)) for a in sorted(aliases, key=lambda a: -len(a.text))]

    def match(self, text: str) -> list[Mention]:
        """Mentions in ``text``, one per company (the most confident alias wins)."""
        masked = text
        best: dict[str, Mention] = {}
        for alias, pattern in self._compiled:
            hit = False

            def blank(m: re.Match) -> str:
                nonlocal hit
                hit = True
                return " " * len(m.group(0))

            masked = pattern.sub(blank, masked)
            if not hit:
                continue
            current = best.get(alias.symbol)
            if current is None or CONFIDENCE_RANK[alias.confidence] > CONFIDENCE_RANK[current.confidence]:
                best[alias.symbol] = Mention(alias.symbol, alias.text, alias.kind, alias.confidence)
        return sorted(best.values(), key=lambda m: m.symbol)
