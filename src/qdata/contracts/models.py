"""Versioned dataset contracts projected from the existing 107 table registry."""
from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Literal


@dataclass(frozen=True)
class FieldContract:
    name: str
    dtype: str = "string"
    nullable: bool = True
    unit: str | None = None
    currency: str | None = None
    enum: tuple[Any, ...] = ()
    required: bool = False
    description: str = ""
    aliases: tuple[str, ...] = ()
    pit_role: str | None = None
    missing_states: tuple[str, ...] = ("VALID_NULL", "ABSENT", "INVALID", "UNKNOWN_LEGACY")


@dataclass(frozen=True)
class TimeSemantics:
    business_time_field: str | None = None
    event_time_field: str | None = None
    published_at_field: str | None = None
    available_at_field: str | None = None
    observed_at_field: str | None = None
    committed_at_field: str | None = None
    pit_policy: Literal["required", "optional", "not_applicable"] = "not_applicable"


@dataclass(frozen=True)
class QualityPolicy:
    required_coverage: float = 1.0
    max_missing_required: float = 0.0
    allow_duplicates: bool = False
    publish_on_partial: bool = False
    # Row-count swing versus the previous published version that trips the
    # publish gate; 1.0 means "a 100% change is still acceptable".
    max_row_change: float = 1.0
    value_rules: tuple[dict[str, Any], ...] = ()


@dataclass(frozen=True)
class RetentionPolicy:
    raw_days: int = 90
    pin_referenced_raw: bool = True
    pin_disputed_raw: bool = True


@dataclass(frozen=True)
class AdjustmentPolicy:
    supported: tuple[str, ...] = ("none",)
    factor_dataset: str | None = None
    adjusted_fields: tuple[str, ...] = ()


@dataclass(frozen=True)
class CompatibilityPolicy:
    aliases: tuple[str, ...] = ()
    breaking_fields: tuple[str, ...] = ()


@dataclass(frozen=True)
class DatasetContract:
    name: str
    version: str
    fields: tuple[FieldContract, ...]
    primary_key: tuple[str, ...]
    partition_spec: str | None = None
    time_semantics: TimeSemantics = field(default_factory=TimeSemantics)
    quality_policy: QualityPolicy = field(default_factory=QualityPolicy)
    retention_policy: RetentionPolicy = field(default_factory=RetentionPolicy)
    adjustment_policy: AdjustmentPolicy = field(default_factory=AdjustmentPolicy)
    compatibility_policy: CompatibilityPolicy = field(default_factory=CompatibilityPolicy)
    metadata: dict[str, Any] = field(default_factory=dict)

    @property
    def field_names(self) -> tuple[str, ...]:
        return tuple(f.name for f in self.fields)

    @property
    def storage_key(self) -> tuple[str, ...]:
        """Key that makes a row unique *on disk*.

        For a point-in-time dataset this is the business key plus the disclosure
        time.  ``financial_income`` is keyed on (symbol, report_date,
        report_type), but a restated report is a second, equally real row for
        that same key -- storing it under the business key alone would make the
        two revisions collide and force one of them to be dropped, which is the
        opposite of what point-in-time exists for.
        """
        available = self.time_semantics.available_at_field
        pit = self.time_semantics.pit_policy != "not_applicable"
        if available and pit and available not in self.primary_key:
            return (*self.primary_key, available)
        return self.primary_key

    @property
    def business_key(self) -> tuple[str, ...]:
        """Key that identifies one observation regardless of revision."""
        return self.primary_key

    def field(self, name: str) -> FieldContract | None:
        return next((f for f in self.fields if f.name == name), None)

    def validate_columns(self, columns: list[str] | tuple[str, ...]) -> None:
        unknown = sorted(set(columns) - set(self.field_names))
        if unknown:
            raise ValueError(f"Unknown fields for {self.name}: {unknown}")


def contract_from_cache_table(table: Any) -> DatasetContract:
    """Create a complete v1 contract from a legacy CacheTable without changing it."""
    names = set(table.schema)
    financial = table.name.startswith("financial_") or table.name in {
        "finance_indicators", "analyst_forecast", "performance_forecast", "financial_news"
    }
    pit = financial or any(x in table.name for x in ("announcement", "constituent", "industry", "st"))
    fields = tuple(
        FieldContract(
            name=name,
            dtype=dtype,
            nullable=name not in table.primary_key,
            required=name in table.primary_key,
            pit_role=("business" if name in {"date", "report_date", "announce_date", "event_time"} else None),
        )
        for name, dtype in table.schema.items()
    )
    business = next(
        (
            x
            for x in ("date", "report_date", "announce_date", "effective_date", "event_time", "fetch_date")
            if x in names
        ),
        None,
    )
    available = next(
        (x for x in ("available_at", "published_at", "pub_date", "announce_date") if x in names),
        None,
    )
    time = TimeSemantics(
        business_time_field=business,
        event_time_field=("event_time" if "event_time" in names else business),
        published_at_field=next(
            (x for x in ("published_at", "pub_date", "announce_date") if x in names), None
        ),
        available_at_field=("available_at" if "available_at" in names else (available if pit else None)),
        observed_at_field=("observed_at" if "observed_at" in names else None),
        committed_at_field=("committed_at" if "committed_at" in names else None),
        pit_policy="required" if pit and available is not None else "not_applicable",
    )
    adjustment = AdjustmentPolicy(
        supported=("none", "qfq", "hfq") if table.name == "stock_daily" else ("none",),
        factor_dataset="adj_factor" if table.name == "stock_daily" else None,
        adjusted_fields=("open", "high", "low", "close", "pre_close"),
    )
    return DatasetContract(
        name=table.name,
        version="1.0.0",
        fields=fields,
        primary_key=tuple(table.primary_key),
        partition_spec=table.partition_by,
        time_semantics=time,
        adjustment_policy=adjustment,
        compatibility_policy=CompatibilityPolicy(),
        metadata={
            "legacy_priority": table.priority,
            "storage_layer": table.storage_layer,
            "frequency": table.frequency,
            "universe": table.universe,
            "provider_method": table.provider_method,
        },
    )


__all__ = [
    "AdjustmentPolicy",
    "CompatibilityPolicy",
    "DatasetContract",
    "FieldContract",
    "QualityPolicy",
    "RetentionPolicy",
    "TimeSemantics",
    "contract_from_cache_table",
]
