"""Typed generator configuration, loaded from `generator/config.yaml`.

Pydantic validates the YAML once at startup so that a typo fails fast with a
clear message instead of producing silently wrong data.
"""

from __future__ import annotations

from datetime import date, timedelta
from pathlib import Path

import yaml
from pydantic import BaseModel, Field, model_validator

DEFAULT_CONFIG_PATH = Path(__file__).with_name("config.yaml")


class Volumes(BaseModel):
    visitors: int = Field(gt=0)
    activities: int = Field(gt=0)
    campaigns_per_platform: int = Field(gt=0)


class SessionsConfig(BaseModel):
    mean_return_sessions: float = Field(ge=0)
    mean_days_between: float = Field(gt=0)


class SearchConfig(BaseModel):
    intents_per_visitor_mean: float = Field(ge=0)
    requests_pareto_shape: float = Field(gt=0)
    requests_pareto_scale: float = Field(gt=0)
    max_requests_per_visitor: int = Field(gt=0)


class ExperimentConfig(BaseModel):
    experiment_id: str
    start_date: date
    end_date: date
    ranker_noise_control: float = Field(gt=0)
    ranker_noise_treatment: float = Field(gt=0)


class ClicksConfig(BaseModel):
    position_decay: float = Field(gt=0, le=1)
    click_prob_by_relevance: list[float] = Field(min_length=4, max_length=4)


class BookingsConfig(BaseModel):
    book_prob_by_relevance: list[float] = Field(min_length=4, max_length=4)
    non_search_bookings_share: float = Field(ge=0, lt=1)
    take_rate_min: float = Field(gt=0, lt=1)
    take_rate_max: float = Field(gt=0, lt=1)


class CurrencyMixupConfig(BaseModel):
    week_start: date
    week_end: date
    usd_share: float = Field(ge=0, le=1)


class AdSpendConfig(BaseModel):
    orphan_row_share: float = Field(ge=0, lt=0.5)


class LateArrivalConfig(BaseModel):
    date: date
    normal_arrival_hour: int = Field(ge=0, le=23)
    scheduled_run_hour: int = Field(ge=0, le=23)
    late_arrival_hour: int = Field(ge=0, le=23)


class CrmConfig(BaseModel):
    subscribed_share: float = Field(ge=0, le=1)
    emails_per_week: float = Field(ge=0)
    open_rate: float = Field(ge=0, le=1)
    click_rate_given_open: float = Field(ge=0, le=1)


class GeneratorConfig(BaseModel):
    seed: int
    start_date: date
    days: int = Field(gt=0)
    volumes: Volumes
    destinations: dict[str, float]
    countries: dict[str, float]
    devices: dict[str, float]
    acquisition_channels: dict[str, float]
    sessions: SessionsConfig
    search: SearchConfig
    experiment: ExperimentConfig
    clicks: ClicksConfig
    bookings: BookingsConfig
    currency_mixup: CurrencyMixupConfig
    ad_spend: AdSpendConfig
    late_arrival: LateArrivalConfig
    crm: CrmConfig

    @property
    def end_date(self) -> date:
        """Last generated day (inclusive)."""
        return self.start_date + timedelta(days=self.days - 1)

    @model_validator(mode="after")
    def _check_consistency(self) -> GeneratorConfig:
        for name in ("destinations", "countries", "devices", "acquisition_channels"):
            total = sum(getattr(self, name).values())
            if abs(total - 1.0) > 1e-6:
                raise ValueError(f"{name} weights must sum to 1, got {total}")
        if "Rome" not in self.destinations:
            raise ValueError("P2 needs a 'Rome' destination")
        for label, day in [
            ("experiment.start_date", self.experiment.start_date),
            ("experiment.end_date", self.experiment.end_date),
            ("currency_mixup.week_start", self.currency_mixup.week_start),
            ("currency_mixup.week_end", self.currency_mixup.week_end),
            ("late_arrival.date", self.late_arrival.date),
        ]:
            if not self.start_date <= day <= self.end_date:
                raise ValueError(f"{label}={day} is outside the generated date range")
        la = self.late_arrival
        if not la.normal_arrival_hour < la.scheduled_run_hour < la.late_arrival_hour:
            raise ValueError("late_arrival hours must satisfy normal < scheduled < late")
        return self


def load_config(path: Path | str = DEFAULT_CONFIG_PATH, **overrides: object) -> GeneratorConfig:
    """Load and validate the YAML config. Top-level keys can be overridden (used by tests)."""
    raw = yaml.safe_load(Path(path).read_text())
    raw.update(overrides)
    return GeneratorConfig.model_validate(raw)
