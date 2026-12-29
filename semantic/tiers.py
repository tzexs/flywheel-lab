"""Confidence tiers (GREEN / YELLOW / RED): a deterministic rule, not the model's opinion.

The router and the domain agent report facts about the question (which domains, what
kind of question, whether the period was explicit, whether a certified metric covered
it). This function turns those facts into the tier, so the rule is visible, testable
and identical for every answer (ADR 0018).
"""

from __future__ import annotations

from dataclasses import dataclass

GREEN, YELLOW, RED = "GREEN", "YELLOW", "RED"
QUESTION_KINDS = ("fact", "comparison", "why", "forecast")


@dataclass(frozen=True)
class TierFacts:
    domains: tuple[str, ...]
    question_kind: str  # fact | comparison | why | forecast
    period_explicit: bool  # an absolute period was given ("October 2026", "2026-11-01..")
    covered: bool  # every number came from a certified metric
    personal_data: bool = False

    def tier(self) -> str:
        if self.personal_data or not self.covered:
            return RED
        if len(self.domains) > 1:
            return YELLOW
        if self.question_kind in ("why", "forecast"):
            return YELLOW
        if not self.period_explicit:
            return YELLOW
        return GREEN

    def reasons(self) -> list[str]:
        out = []
        if self.personal_data:
            out.append("asks about individual people or personal data")
        if not self.covered:
            out.append("no certified metric covers the question")
        if len(self.domains) > 1:
            out.append(f"crosses domains ({', '.join(self.domains)})")
        if self.question_kind in ("why", "forecast"):
            out.append(f"a '{self.question_kind}' question: numbers describe, they do not explain")
        if not self.period_explicit:
            out.append("relative or missing period: dates were resolved by assumption")
        return out or ["single domain, explicit period, certified metric"]
