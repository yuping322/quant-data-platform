"""Read-only evidence checks over the exact canonical files in a FullA snapshot."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any

SCAN = "read_parquet(?, union_by_name=true, hive_partitioning=false)"
IV = "etf_option_iv_surface"
ETF = "etf_share_flow"
HALTS = "stock_suspend"
DERIVED = {"stock_valuation": ("pcf_ratio", "peg_ratio"), "fina_indicator": ("ap_turnover",)}


@dataclass
class _Table:
    paths: list[str]
    fields: dict[str, str]

    def raw(self, field):
        return f'"{field}"' if field in self.fields else "NULL"

    def text(self, field):
        return f"nullif(trim({self.raw(field)}::varchar), '')"

    def day(self, field):
        # Some older partitions use integer YYYYMMDD or mixed ISO strings.
        value = self.raw(field)
        if self.fields.get(field) == "DATE":
            return value
        return f"coalesce(try_cast({value}::varchar as date), try_strptime({value}::varchar, '%Y%m%d')::date)"

    def number(self, field):
        return f"try_cast({self.raw(field)} as double)"


def _one(db, sql, *tables):
    cursor = db.execute(sql, [table.paths for table in tables])
    # DuckDB 2 keeps even a single aggregate open after fetchone(). Drain
    # it before the next disclosure view is created on this connection.
    columns = [item[0] for item in cursor.description]
    (row,) = cursor.fetchall()
    return dict(zip(columns, row, strict=True))


def _issues(result, *counts):
    return [name for name in counts if result.get(name)]


def _iv(db, surface, stats):
    """Count a covered session only for a one-to-one, positive-ATM match across every key."""
    required = {"date", "underlying_code"}
    absent = sorted((required | {"atm_iv"}) - surface.fields.keys())
    missing_ref = sorted(required - stats.fields.keys()) if stats else sorted(required)
    if absent or missing_ref:
        return {
            "absent": absent,
            "reference_absent": missing_ref,
            "issues": ["missing_option_stats" if stats is None else "missing_iv_columns"],
        }
    summary = _one(
        db,
        f"""
        WITH surface AS (
            SELECT {surface.day("date")} d, {surface.text("underlying_code")} u,
                   {surface.number("atm_iv")} iv FROM {SCAN}
        ), grouped AS (
            SELECT d,u,count(*) n, count(*) FILTER (WHERE iv IS NULL) missing_iv,
                   count(*) FILTER (WHERE NOT isfinite(iv)) bad_iv,
                   count(*) FILTER (WHERE isfinite(iv) AND iv<=0) nonpositive
              FROM surface GROUP BY d,u
        ), expected AS (
            SELECT {stats.day("date")} d, {stats.text("underlying_code")} u, count(*) ref_count
              FROM {SCAN} GROUP BY 1,2
        ), joined AS (
            SELECT *, d IS NOT NULL AND u IS NOT NULL valid_key FROM grouped FULL JOIN expected USING (d,u)
        ), compared AS (
            SELECT *, coalesce(valid_key AND ref_count=1 AND n=1 AND missing_iv+bad_iv+nonpositive=0,false) ok
              FROM joined
        ), checked AS (
            SELECT *, bool_and(ok) OVER (PARTITION BY d) AS whole_day FROM compared
        )
        SELECT coalesce(sum(n),0) AS rows, coalesce(sum(ref_count),0) AS reference_rows,
            count(*) FILTER (WHERE valid_key AND ref_count>0) expected_keys,
            count(*) FILTER (WHERE valid_key AND ref_count>0 AND n IS NULL) missing_keys,
            count(*) FILTER (WHERE valid_key AND n>0 AND ref_count IS NULL) extra_keys,
            count(*) FILTER (WHERE valid_key AND n>1) duplicate_keys,
            count(*) FILTER (WHERE valid_key AND ref_count>1) duplicate_reference_keys,
            coalesce(sum(n) FILTER (WHERE NOT valid_key),0) invalid_key_rows,
            coalesce(sum(ref_count) FILTER (WHERE NOT valid_key),0) invalid_reference_rows,
            coalesce(sum(missing_iv),0) missing_iv, coalesce(sum(bad_iv),0) nonfinite_iv,
            coalesce(sum(nonpositive),0) nonpositive_iv, count(*) FILTER (WHERE ok) covered_keys,
            count(DISTINCT d) FILTER (WHERE ref_count>0) expected_sessions,
            count(DISTINCT d) FILTER (WHERE n>0) observed_sessions,
            count(DISTINCT d) FILTER (WHERE whole_day) covered_sessions,
            cast(min(d) FILTER (WHERE whole_day) AS varchar) first_covered,
            cast(max(d) FILTER (WHERE whole_day) AS varchar) last_covered
          FROM checked""",
        surface,
        stats,
    )
    summary["issues"] = _issues(
        summary,
        "missing_keys",
        "extra_keys",
        "duplicate_keys",
        "duplicate_reference_keys",
        "invalid_key_rows",
        "invalid_reference_rows",
        "missing_iv",
        "nonfinite_iv",
        "nonpositive_iv",
    )
    summary["uncovered_sessions"] = summary["expected_sessions"] - summary["covered_sessions"]
    if not summary["expected_sessions"]:
        summary["issues"].append("no_reference_sessions")
    return summary


def _shares(db, table):
    """Check the trade-day floor separately from the disclosed or receipt-based date."""
    basis_type = "_share_availability_source"
    receipt = "_share_receipt_time"
    result = _one(
        db,
        f"""
        WITH shares AS (
            SELECT {table.day("date")} d, {table.day("ann_date")} a, {table.day("available_at")} v,
                   {table.text(basis_type)} basis_type, {table.day(receipt)} receipt_day,
                   {table.text("ann_date")} raw_ann, {table.text("available_at")} raw_visible
              FROM {SCAN}
        )
        SELECT count(*) AS rows,
            count(*) FILTER (WHERE d IS NULL) invalid_dates,
            count(*) FILTER (WHERE a IS NULL) missing_announcement,
            count(*) FILTER (WHERE raw_ann IS NOT NULL AND a IS NULL) invalid_announcement,
            count(*) FILTER (WHERE v IS NULL) missing_available_at,
            count(*) FILTER (WHERE raw_visible IS NOT NULL AND v IS NULL) invalid_available_at,
            count(*) FILTER (WHERE v<=d) before_t_plus_one,
            count(*) FILTER (WHERE a<d) announcement_before_trade,
            count(*) FILTER (WHERE v<a) before_announcement,
            count(*) FILTER (WHERE a IS NULL AND raw_ann IS NULL AND v IS NOT NULL) observation_only,
            count(*) FILTER (WHERE raw_ann IS NULL AND v IS NOT NULL AND basis_type IS NULL)
                unlabelled_observations,
            count(*) FILTER (WHERE basis_type='source_announcement') source_announcement,
            count(*) FILTER (WHERE basis_type='snapshot_upper_bound_plus_one_day')
                snapshot_upper_bound_plus_one_day,
            count(*) FILTER (WHERE basis_type IS NULL) unlabelled,
            count(*) FILTER (WHERE basis_type='observed_plus_one_day') observed_plus_one_day,
            count(*) FILTER (WHERE basis_type NOT IN
                ('source_announcement','snapshot_upper_bound_plus_one_day','observed_plus_one_day')) other,
            count(*) FILTER (WHERE basis_type='source_announcement' AND a IS NULL) unproved_announcement,
            count(*) FILTER (WHERE basis_type IN ('snapshot_upper_bound_plus_one_day','observed_plus_one_day')
                         AND (receipt_day IS NULL OR receipt_day<d)) invalid_receipt,
            count(*) FILTER (WHERE basis_type IN ('snapshot_upper_bound_plus_one_day','observed_plus_one_day')
                         AND v<=receipt_day)
                before_receipt_floor
        FROM shares""",
        table,
    )
    result["issues"] = _issues(
        result,
        "invalid_dates",
        "invalid_announcement",
        "missing_available_at",
        "invalid_available_at",
        "before_t_plus_one",
        "announcement_before_trade",
        "before_announcement",
        "unproved_announcement",
        "invalid_receipt",
        "before_receipt_floor",
    )
    result["absent"] = sorted({"date", "ann_date", "available_at", basis_type, receipt} - table.fields.keys())
    types = (
        "source_announcement",
        "snapshot_upper_bound_plus_one_day",
        "observed_plus_one_day",
        "unlabelled",
        "other",
    )
    result["evidence_types"] = {kind: result.pop(kind) for kind in types}
    if basis_type not in table.fields:
        result["evidence_types"] = None
        result["issues"].append("evidence_type_unavailable")
    if receipt not in table.fields:
        result["before_receipt_floor"] = None
    return result


def _halts(db, table, bars):
    """A recorded R needs a unique unadjusted positive-volume trade on that same day."""
    required = {"date", "symbol", "adjust", "close", "volume"}
    missing = sorted(required - bars.fields.keys()) if bars else sorted(required)
    check = ""
    extra = ""
    join = ""
    sources = [table]
    if not missing:
        sources.append(bars)
        check = f""", quotes AS (
            SELECT {bars.day("date")} d, {bars.text("symbol")} s,
                   {bars.number("close")} px, {bars.number("volume")} vol
            FROM {SCAN} WHERE {bars.text("adjust")}='none'
        ), trades AS (
            SELECT d,s,count(*) n,bool_and(isfinite(px) AND px>0 AND isfinite(vol) AND vol>0) traded
              FROM quotes SEMI JOIN (SELECT d,s FROM events WHERE kind='R') USING (d,s)
            GROUP BY d,s
        )"""
        extra = """, count(*) FILTER (WHERE kind='R' AND resumed=d AND n=1 AND traded)
                confirmed_resumptions,
            count(*) FILTER (WHERE kind='R' AND resumed=d AND NOT coalesce(n=1 AND traded,false))
                unconfirmed_resumptions"""
        join = "LEFT JOIN trades USING(d,s)"
    result = _one(
        db,
        f"""
        WITH events AS (
            SELECT {table.day("date")} d, {table.text("symbol")} s, {table.text("suspend_type")} kind,
                   {table.text("reason")} reason, {table.day("resume_date")} resumed
            FROM {SCAN}
        ) {check}
        SELECT count(*) AS rows,
            count(*) FILTER (WHERE kind IS NULL OR kind NOT IN ('S','R')) invalid_type,
            count(*) FILTER (WHERE d IS NULL OR s IS NULL) invalid_key_rows,
            count(*) FILTER (WHERE kind='S') suspensions,
            count(*) FILTER (WHERE kind='S' AND reason NOT IN ('-', '--')) with_reason,
            count(*) FILTER (WHERE kind='R') resumptions,
            count(*) FILTER (WHERE kind='R' AND resumed IS NOT NULL) with_resume_date,
            count(*) FILTER (WHERE kind='R' AND resumed<>d) mismatched_resume_date
            {extra}
          FROM events {join}""",
        *sources,
    )
    result["missing_reason"] = result["suspensions"] - result["with_reason"]
    result["missing_resume_date"] = result["resumptions"] - result["with_resume_date"]
    result["issues"] = _issues(
        result,
        "invalid_type",
        "invalid_key_rows",
        "missing_reason",
        "missing_resume_date",
        "mismatched_resume_date",
        "unconfirmed_resumptions",
    )
    result["absent"] = sorted(
        {"date", "symbol", "suspend_type", "reason", "resume_date"} - table.fields.keys()
    )
    if missing:
        result.update(reference_absent=missing, confirmed_resumptions=None, unconfirmed_resumptions=None)
        result["issues"].append("trade_evidence_unavailable")
    return result


def _derived(db, table, name):
    """Daily ratios require a prior filing. A quarterly ratio may use its own publication day."""
    daily = name == "stock_valuation"
    cutoff = "date" if daily else "pub_date"
    result: dict[str, Any] = {"issues": [], "fields": {}}
    for field in DERIVED[name]:
        source, publication = f"_{field}_source", f"_{field}_pub_date"
        absent = sorted({field, source, publication, cutoff} - table.fields.keys())
        counts = _one(
            db,
            f"""
            WITH inputs AS (
                SELECT {table.raw(field)} IS NOT NULL present, {table.number(field)} val,
                    {table.day(cutoff)} asof_day, {table.day(publication)} disclosed,
                    {table.day("pub_date")} publication_day,
                    {table.text(source)} basis_type
                FROM {SCAN}
            )
            SELECT count(*) AS rows, count(*) FILTER (WHERE present) non_null,
                count(*) FILTER (WHERE isfinite(val)) finite_values,
                count(*) FILTER (WHERE present AND NOT coalesce(isfinite(val),false)) invalid_values,
                count(*) FILTER (WHERE present AND starts_with(basis_type,'derived.')) derived_rows,
                count(*) FILTER (WHERE present AND disclosed IS NOT NULL) dated_values,
                count(*) FILTER (WHERE present AND basis_type IS NULL) unattributed_values,
                count(*) FILTER (WHERE present AND disclosed IS NOT NULL AND asof_day IS NOT NULL)
                    checked_disclosures,
                count(*) FILTER (WHERE present AND disclosed>publication_day) after_publication,
                count(*) FILTER (WHERE present AND basis_type IS NOT NULL AND disclosed IS NULL)
                    missing_input_date,
                count(*) FILTER (WHERE present AND asof_day IS NULL) missing_cutoff,
                count(*) FILTER (WHERE present AND disclosed>asof_day) future_disclosures,
                count(*) FILTER (WHERE present AND disclosed=asof_day) same_day_disclosures
            FROM inputs""",
            table,
        )
        result["rows"] = counts.pop("rows")
        counts.update(absent=absent, cutoff=cutoff, strictly_prior=daily)
        issues = _issues(
            counts, "invalid_values", "missing_cutoff", "missing_input_date", "future_disclosures"
        )
        if "pub_date" not in table.fields or publication not in table.fields:
            counts["after_publication"] = None
        if daily and counts["after_publication"]:
            issues.append("after_publication")
        if daily and counts["same_day_disclosures"]:
            issues.append("same_day_disclosures")
        if field not in table.fields:
            issues.append("missing_field")
        elif not counts["finite_values"]:
            issues.append("no_values")
        if source not in table.fields:
            counts["derived_rows"] = None
        if publication not in table.fields:
            counts["dated_values"] = None
        if publication not in table.fields or cutoff not in table.fields:
            counts.update(future_disclosures=None, same_day_disclosures=None)
        if source not in table.fields or publication not in table.fields:
            issues.append("evidence_unavailable")
        elif counts["unattributed_values"] or counts["checked_disclosures"] < counts["non_null"]:
            # union_by_name exposes a column if any one year carries it. A
            # blank legacy row cannot prove or disprove a future disclosure.
            issues.append("partial_evidence")
        if counts["non_null"] and not counts["checked_disclosures"]:
            counts.update(future_disclosures=None, same_day_disclosures=None)
        result["fields"][field] = counts
        result["issues"].extend(f"{field}.{issue}" for issue in issues)
    return result


def inspect_evidence(db, tables, parts, paths):
    """Attach bounded aggregates, never ticker lists, individual dates of exceptions or raw labels."""

    def scan(name):
        if not parts.get(name):
            return None
        files = [str(path) for path in paths(name)]
        if not files:
            return None
        relation = db.read_parquet(files, union_by_name=True, hive_partitioning=False)
        return _Table(files, dict(zip(relation.columns, map(str, relation.types), strict=True)))

    for name in (IV, ETF, HALTS, *DERIVED):
        if name not in tables:
            continue
        table = scan(name)
        if not table:
            result = {"issues": ["not_published"]}
        elif name == IV:
            result = _iv(db, table, scan("option_stats"))
        elif name == ETF:
            result = _shares(db, table)
        elif name == HALTS:
            result = _halts(db, table, scan("stock_daily"))
        else:
            result = _derived(db, table, name)
        if result.get("rows") == 0:
            result["issues"].append("empty_table")
        tables[name]["evidence"] = result
