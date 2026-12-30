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
    partition_granularity: Literal["day", "month", "year", "all"] = "day"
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


def contract_from_spec(spec: dict[str, Any]) -> DatasetContract:
    """Create a complete contract from a declarative JSON table specification."""
    name = str(spec["name"])
    schema: dict[str, str] = dict(spec["schema"])
    primary_key = tuple(str(k) for k in spec["primary_key"])
    nullable_keys = set(spec.get("nullable_pk_cols", ()))
    partition_by = spec.get("partition_by")
    names = set(schema)
    financial = name.startswith("financial_") or name in {
        "finance_indicators",
        "analyst_forecast",
        "performance_forecast",
        "financial_news",
    }
    pit = financial or any(x in name for x in ("announcement", "constituent", "industry", "st"))
    fields = tuple(
        FieldContract(
            name=col,
            dtype=dtype,
            nullable=col not in primary_key or col in nullable_keys,
            required=col in primary_key and col not in nullable_keys,
            pit_role=(
                "published" if col in {"announce_date", "ann_date", "pub_date"}
                else "business" if col in {"date", "report_date", "event_time"} else None
            ),
        )
        for col, dtype in schema.items()
    )
    business = next(
        (
            x
            for x in ("date", "report_date", "effective_date", "event_time", "fetch_date")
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
        event_time_field=("event_time" if "event_time" in names else business or partition_by),
        published_at_field=next(
            (x for x in ("published_at", "pub_date", "announce_date", "ann_date") if x in names), None
        ),
        available_at_field=("available_at" if "available_at" in names else (available if pit else None)),
        observed_at_field=("observed_at" if "observed_at" in names else None),
        committed_at_field=("committed_at" if "committed_at" in names else None),
        pit_policy="required" if pit and available is not None else "not_applicable",
    )
    adjustment = AdjustmentPolicy(
        supported=("none", "qfq", "hfq") if name == "stock_daily" else ("none",),
        factor_dataset="adj_factor" if name == "stock_daily" else None,
        adjusted_fields=("open", "high", "low", "close", "pre_close"),
    )
    return DatasetContract(
        name=name,
        version="1.0.0",
        fields=fields,
        primary_key=primary_key,
        partition_spec=partition_by,
        partition_granularity=spec.get("partition_granularity", "day"),
        time_semantics=time,
        adjustment_policy=adjustment,
        compatibility_policy=CompatibilityPolicy(),
        metadata={
            "legacy_priority": spec.get("priority", "P0"),
            "storage_layer": spec.get("storage_layer", "daily"),
            "frequency": spec.get("frequency", "daily"),
            "universe": spec.get("universe", "stocks"),
            "provider_method": spec.get("provider_method"),
            "ttl_hours": spec.get("ttl_hours"),
            "nullable_pk_cols": tuple(spec.get("nullable_pk_cols", ())),
        },
    )


def contract_from_cache_table(table: Any) -> DatasetContract:
    """Create a complete contract from a CacheTable-like object."""
    return contract_from_spec(
        {
            "name": table.name,
            "partition_by": table.partition_by,
            "ttl_hours": getattr(table, "ttl_hours", None),
            "schema": dict(table.schema),
            "primary_key": list(table.primary_key),
            "priority": getattr(table, "priority", "P0"),
            "storage_layer": getattr(table, "storage_layer", "daily"),
            "frequency": getattr(table, "frequency", "daily"),
            "provider_method": getattr(table, "provider_method", None),
            "universe": getattr(table, "universe", "stocks"),
            "nullable_pk_cols": list(getattr(table, "nullable_pk_cols", ())),
        }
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
    "contract_from_spec",
]
