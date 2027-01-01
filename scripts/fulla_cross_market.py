"""Historical ETF and macro inputs. Never infer a publication date from a market date."""

from __future__ import annotations

from datetime import timedelta
from xml.etree import ElementTree

import numpy as np
import pandas as pd
import requests

from qdata.time_utils import SHANGHAI_TZ, parse_date_series
from scripts.fulla_optional import convert_euros

# Eastmoney's China / US government yield series. Do not take US yields or GDP from this feed.
TENORS = {
    "EMM00588704": "yield_cn_2y",
    "EMM00166462": "yield_cn_5y",
    "EMM00166466": "yield_cn_10y",
    "EMM00166469": "yield_cn_30y",
    "EMM01276014": "yield_cn_spread_10_2",
}


def domestic_yields(start, end):
    if start > end:
        raise ValueError("inverted bond window")
    frames = []
    previous = None
    for page in range(1, 51):
        params: dict[str, str | int] = {
            "type": "RPTA_WEB_TREASURYYIELD",
            "sty": "ALL",
            "st": "SOLAR_DATE",
            "sr": "-1",
            "p": page,
            "ps": 500,
            "pageNo": page,
            "pageNum": page,
        }
        response = requests.get(
            "https://datacenter.eastmoney.com/api/data/get",
            params=params,
            timeout=(5, 15),
        )
        response.raise_for_status()
        result = response.json()["result"]
        raw = pd.DataFrame(result["data"])
        if raw.empty or len(raw) > 500 or not {"SOLAR_DATE", *TENORS} <= set(raw):
            raise ValueError("invalid CN yield response")
        dates = pd.to_datetime(raw.SOLAR_DATE, errors="raise").dt.normalize()
        if (
            dates.hasnans
            or dates.duplicated().any()
            or not dates.is_monotonic_decreasing
            or (previous is not None and dates.max() >= previous)
        ):
            raise ValueError("overlapping CN yield pages")
        previous = dates.min()
        frame = raw[list(TENORS)].rename(columns=TENORS).apply(pd.to_numeric, errors="raise")
        if np.isinf(frame.to_numpy(dtype=float, na_value=np.nan)).any():
            raise ValueError("invalid CN yields")
        frames.append(frame.assign(date=dates))
        if previous.date() <= start or page == int(result["pages"]):
            break
    else:
        raise ValueError("CN yield page budget")
    data = pd.concat(frames, ignore_index=True)
    data = data[data.date.dt.date.between(start, end)].dropna(subset=list(TENORS.values()), how="all")
    if data.yield_cn_10y.count() == 0:
        raise ValueError("missing domestic 10Y")
    return data.sort_values("date").reset_index(drop=True)


class InvalidNAV(ValueError):
    def __init__(self, count):
        super().__init__("invalid fund NAV")
        self.count = count


def etf_publication(frame, observed, *, shares=False, receipt=None):
    data = frame.copy()
    data["date"] = parse_date_series(data.date, errors="raise")
    if "ann_date" not in data:
        data["ann_date"] = pd.NaT
    data["ann_date"] = parse_date_series(data.ann_date, errors="coerce")
    if data.date.isna().any() or (data.ann_date < data.date).any():
        raise ValueError("invalid fund observation or disclosure date")
    if shares:
        # fund_share has no announcement date. The earliest defensible
        # day-level availability is after our actual observation, never
        # trade_date + 1 for a history request. Keep ann_date untouched.
        if data.date.gt(pd.Timestamp(observed)).any():
            raise ValueError("future fund share observation")
        received = observed
        if receipt is not None:
            if receipt.tzinfo is None or receipt.astimezone(SHANGHAI_TZ).date() < observed:
                raise ValueError("Invalid fund share receipt")
            receipt = receipt.astimezone(SHANGHAI_TZ)
            received = receipt.date()
            data["_share_receipt_time"] = receipt.isoformat()
            data["_share_availability_source"] = np.where(
                data.ann_date.isna(), "observed_plus_one_day", "source_announcement"
            )
        availability = data.ann_date.fillna(pd.Timestamp(received) + timedelta(days=1))
        data["available_at"] = availability.where(availability.gt(data.date), data.date + timedelta(days=1))
        values = pd.to_numeric(data.fd_share, errors="raise")
        if values.isna().any() or not np.isfinite(values).all() or (values < 0).any():
            raise ValueError("invalid fund shares")
    else:
        data["unit_nav"] = pd.to_numeric(data.unit_nav, errors="raise")
        valid = (np.isfinite(data.unit_nav) & data.unit_nav.gt(0)).fillna(False)
        if not valid.all():
            raise InvalidNAV(int((~valid).sum()))
    return data[data.ann_date.isna() | data.ann_date.le(pd.Timestamp(observed))].copy()


def _fx(start, end):
    # Routine updates use a 90-day feed. Historical requests need the complete reference file.
    response = requests.get("https://www.ecb.europa.eu/stats/eurofxref/eurofxref-hist.xml", timeout=(5, 45))
    response.raise_for_status()
    data = convert_euros(ElementTree.fromstring(response.content), start, end)
    if data.empty or data.date.duplicated().any() or not np.isfinite(data.usd_cny).all():
        raise ValueError("invalid historical FX response")
    return data


_NAV_REFERENCES = ("accum_nav", "adj_nav", "accum_div", "net_asset", "total_netasset")


_NAV_DIAGNOSTICS = (
    "invalid",
    "missing_announcement",
    "duplicate_key",
    "duplicate_fund_day",
    "missing_nav",
    "nonpositive_nav",
    "nonfinite_nav",
    "no_other_fields",
    "positive_same_key",
    "positive_same_fund_day",
    "rechecked",
    "recovered",
    "source_unpriced",
    "positive_missing_announcement",
    "announcement_recovered",
    "source_unannounced",
    "unannounced_held",
    "price_mismatch",
    "unpriced_held",
    "empty_response",
    "ambiguous_response",
    "identity_mismatch",
    "unverified_announcement",
    "field_mismatch",
    "request_failed",
)


def _unpriced_pair(original, checked, market):
    """Confirm a non-price observation, never a replacement value or disclosure."""
    matched = False
    for row in (original, checked):
        if (
            not {"unit_nav", "ann_date"} <= set(row.index)
            or not pd.isna(row.unit_nav)
            or (pd.notna(row.ann_date) and str(row.ann_date).strip())
            or str(row.get("market", market)) != market
        ):
            return False
    for field in set(original.index) & set(checked.index):
        if field in {"ts_code", "nav_date", "ann_date", "market", "unit_nav"}:
            continue
        one, two = original[field], checked[field]
        if pd.isna(one) or pd.isna(two):
            continue
        if field in _NAV_REFERENCES:
            if not np.isfinite(float(one)) or float(one) != float(two):
                return False
            matched = True
        elif str(one) != str(two):
            return False
    return matched


def _hold_nav(source, held, label):
    from scripts.fulla_coverage import _quarantine

    files = {}
    for market, rows in held.items():
        if not rows:
            continue
        evidence = pd.DataFrame(rows).sort_values(["ts_code", "nav_date"]).reset_index(drop=True)
        if evidence.duplicated(["ts_code", "nav_date"]).any():
            raise ValueError("Duplicate NAV evidence")
        rel = _quarantine(source, "fund_nav", label, evidence)
        saved = pd.read_parquet(source.parent / rel)
        # Arrow writes an all-null object column as a nullable string.
        # Compare exact values after reconciling only physical null sentinels.
        pd.testing.assert_frame_equal(saved.isna(), evidence.isna())
        pd.testing.assert_frame_equal(
            saved.astype(object).where(saved.notna(), None),
            evidence.astype(object).where(evidence.notna(), None),
            check_exact=True,
        )
        files[market] = rel
    return files


def _confirm_nav(refresh, market, code, day, ann, original, *, check=None, priced=False):
    """Independently re-query by full code, market and day. Only the response may supply an announcement."""
    if check is None:
        stamp = day.strftime("%Y%m%d")
        check = refresh.pages("fund_nav", ts_code=code, market=market, start_date=stamp, end_date=stamp)
    if check.empty:
        return "empty_response", None
    if len(check) != 1:
        return "ambiguous_response", None
    row = check.iloc[0]
    if (
        not {"ts_code", "nav_date", "unit_nav"} <= set(check)
        or str(row.ts_code) != code
        or str(row.get("market", market)) != market
        or parse_date_series(check.nav_date).iloc[0] != day
    ):
        return "identity_mismatch", None
    if priced:
        from scripts.fulla_nav_history import verify_announcement

        return verify_announcement(original, check, market, day, refresh.observed, _NAV_REFERENCES)
    value = pd.to_numeric(check.unit_nav, errors="coerce").iloc[0]
    if pd.isna(value) or not np.isfinite(value) or value <= 0:
        return "source_unpriced", row if _unpriced_pair(original, row, market) else None
    publication = parse_date_series(check.reindex(columns=["ann_date"]).ann_date).iloc[0]
    if (
        pd.isna(publication)
        or not day <= publication <= pd.Timestamp(refresh.observed)
        or (pd.notna(ann) and publication != ann)
    ):
        return "unverified_announcement", None
    corroborated = False
    for field in _NAV_REFERENCES:
        reference = original.get(field)
        if pd.isna(reference):
            continue
        if (
            pd.isna(row.get(field))
            or not np.isfinite(float(reference))
            or float(row[field]) != float(reference)
        ):
            return "field_mismatch", None
        corroborated = True
    # With neither an announcement nor another source field, the initial
    # placeholder cannot be associated with a particular published revision.
    if pd.isna(ann) and not corroborated:
        return "field_mismatch", None
    return "recovered", (float(value), publication)


def _recheck_nav(refresh, raw, market, counts, *, held=None, undated=None, client=None):
    if raw.empty:
        return raw
    result = raw.reset_index(drop=True).copy()
    fields = result.reindex(columns=["ts_code", "nav_date", "ann_date", "unit_nav", *_NAV_REFERENCES])
    values = pd.to_numeric(fields.unit_nav, errors="coerce").astype(float)
    invalid = ~np.isfinite(values) | values.le(0)
    announced = parse_date_series(fields.ann_date)
    missing_publication = ~invalid & announced.isna()
    counts["positive_missing_announcement"] += int(missing_publication.sum())
    if not invalid.any() and (undated is None or not missing_publication.any()):
        return raw
    result["unit_nav"] = values
    days = parse_date_series(fields.nav_date)
    unknown = fields.ann_date.isna() | fields.ann_date.astype("string").str.strip().eq("")
    codes = fields.ts_code.astype("string").str.strip()
    keys = pd.DataFrame({"code": codes, "day": days, "announcement": announced})
    duplicate = keys.duplicated(keep=False)
    same_day = keys.duplicated(["code", "day"], keep=False)
    positive = ~invalid
    observations = {
        "invalid": invalid,
        "missing_announcement": unknown,
        "duplicate_key": duplicate,
        "duplicate_fund_day": same_day,
        "missing_nav": values.isna(),
        "nonpositive_nav": np.isfinite(values) & values.le(0),
        "nonfinite_nav": np.isinf(values),
        "no_other_fields": fields[list(_NAV_REFERENCES)].isna().all(axis=1),
        "positive_same_key": positive.groupby([codes, days, announced], dropna=False).transform("any"),
        "positive_same_fund_day": positive.groupby([codes, days], dropna=False).transform("any"),
    }
    for name, mask in observations.items():
        counts[name] += int((invalid & mask).sum())
    # Missing announcement is distinct from a malformed or out-of-window
    # date. Do not infer which revision a duplicate undated row belongs to.
    retry = invalid if undated is None else invalid | (missing_publication & unknown)
    candidates = (
        retry
        & ~duplicate
        & days.notna()
        & codes.notna()
        & codes.ne("")
        & ((unknown & ~same_day) | announced.between(days, pd.Timestamp(refresh.observed)))
    )
    result["ann_date"] = announced
    excluded = []
    if client is not None:
        from scripts.fulla_nav_history import recheck_ranges

        checks = recheck_ranges(client, market, keys.loc[candidates])
    else:
        checks = ((i, None, None) for i in result.index[candidates])
    for i, failure, check in checks:
        counts["rechecked"] += 1
        if failure:
            counts[failure] += 1
            continue
        try:
            state, verified = _confirm_nav(
                refresh, market, codes[i], days[i], announced[i], raw.iloc[i], check=check, priced=positive[i]
            )
        except (ValueError, TypeError, RuntimeError, requests.RequestException, TimeoutError):
            state, verified = "request_failed", None
        counts[state] += 1
        if state == "recovered":
            result.at[i, "unit_nav"], result.at[i, "ann_date"] = verified
            if positive[i]:
                counts["announcement_recovered"] += 1
            continue
        archive = undated if positive[i] else held
        if (
            state in {"source_unpriced", "source_unannounced"}
            and verified is not None
            and archive is not None
            and not same_day[i]
        ):
            # Two raw, independently addressed responses. Retain both payloads
            # outside the market tree and never synthesize NAV or ann_date.
            archive.append(
                {
                    "market": market,
                    "ts_code": codes[i],
                    "nav_date": days[i].date(),
                    "observed_on": refresh.observed,
                    "reason": "missing_announcement" if positive[i] else "missing_nav_and_announcement",
                    **{f"by_day_{field}": value for field, value in raw.iloc[i].items()},
                    **{f"by_code_{field}": value for field, value in verified.items()},
                }
            )
            counts["unannounced_held" if positive[i] else "unpriced_held"] += 1
            excluded.append(i)
    return result.drop(index=excluded).reset_index(drop=True)


def backfill_external(source, client, start, stop, observed, tables, *, confirmed_only=False):
    from scripts.fulla_panels import _append

    if start > stop or stop > observed:
        raise ValueError("invalid external input window")
    results = []
    if "currency_exchange_rate" in tables:
        results.append(_append(source, "currency_exchange_rate", _fx(start, stop), "ecb.reference"))
    selected = sorted(set(tables) & {"etf_nav_premium", "etf_share_flow", "fund_nav", "bond_yield"})
    if not selected:
        return results
    if confirmed_only is True and getattr(client, "parallel_pages", False) is True:
        from tempfile import TemporaryDirectory

        from scripts.fulla_nav_history import NAV_TABLES, NavStage

        if set(selected) <= NAV_TABLES:
            # The stage is a sibling of market_data. Existing append checks
            # therefore preserve their ordinary private review paths.
            with TemporaryDirectory(dir=source.parent, prefix=".nav-") as tmp:
                stage = NavStage(source, tmp, selected)
                reports = _external_series(source, client, start, stop, observed, selected, True, stage)
                stage.publish(reports)
                return results + reports
    return results + _external_series(source, client, start, stop, observed, selected, confirmed_only)


def _external_series(source, client, start, stop, observed, selected, confirmed_only, stage=None):
    from scripts.fulla_panels import _append, _metadata
    from scripts.fulla_supplement import Refresh

    results = []
    chunks: dict[str, list[pd.DataFrame]] = {name: [] for name in selected}
    origins: dict[str, set[str]] = {name: set() for name in selected}
    invalid = dict.fromkeys(selected, 0)
    diagnostics = {market: dict.fromkeys(_NAV_DIAGNOSTICS, 0) for market in ("E", "O")}
    held: dict[str, list[dict]] = {"E": [], "O": []}
    undated: dict[str, list[dict]] = {"E": [], "O": []}
    review_files: dict[str, list[str]] = {"E": [], "O": []}
    missing_sessions: dict[str, list[str]] = {"E": [], "O": []}

    class HistoricalRefresh(Refresh):
        def __init__(self, *args):
            super().__init__(*args)
            self._nav_batches = {}

        def batches(self, api, field="trade_date", **kwargs):
            if api == "fund_share" and getattr(client, "parallel_pages", False) is True:
                from scripts.fulla_share_history import dated_shares, split_historical_codes

                rows = dated_shares(client, self.days)
                return split_historical_codes(source, rows, share_exceptions, share_reviews)
            if api != "fund_nav":
                return super().batches(api, field, **kwargs)
            # Both derived views must use the same verified exchange-market
            # batch. Count each recheck once, including failures.
            market = kwargs["market"]
            if market not in self._nav_batches:
                if stage is not None:
                    from scripts.fulla_nav_history import dated_nav

                    raw = dated_nav(client, self.days, market, missing_sessions[market])
                else:
                    raw = super().batches(api, field, **kwargs)
                self._nav_batches[market] = _recheck_nav(
                    self,
                    raw,
                    market,
                    diagnostics[market],
                    held=held[market] if confirmed_only is True else None,
                    undated=undated[market] if confirmed_only is True else None,
                    client=client if stage is not None else None,
                )
            return self._nav_batches[market].copy()

    share_days: set[str] = set()
    share_exceptions: dict[str, int] = {}
    share_reviews: list[str] = []
    excluded_off_exchange = 0
    cn = domestic_yields(start, stop) if "bond_yield" in selected else None
    first = start
    while first <= stop:
        last = min(first + timedelta(days=30), stop)
        refresh = HistoricalRefresh(source, last, observed, (last - first).days, client.call)
        if "etf_share_flow" in selected:
            refresh.share_clock = getattr(client, "share_clock", None)
            share_days.update(refresh.days)
        for name in selected:
            if name == "bond_yield":
                raw = refresh.pages("us_tycr", **refresh.window)
                if not raw.empty:
                    frame = raw.rename(
                        columns={"trade_date": "date", **{f"y{n}": f"yield_us_{n}y" for n in (2, 5, 10, 30)}}
                    )
                    frame["date"] = parse_date_series(frame.date, errors="raise")
                else:
                    frame = pd.DataFrame()
                origin = "us_tycr+eastmoney.cn"
            else:
                try:
                    frame, origin = refresh.etf(name)
                    if name == "etf_share_flow":
                        excluded_off_exchange += refresh.excluded_off_exchange
                except InvalidNAV as exc:
                    # No partial fund series may leave staging. Independent groups can still be checked.
                    invalid[name] += exc.count
                    continue
            if frame.empty:
                continue
            if not frame.date.dt.date.between(first, last).all():
                raise ValueError(f"{name} outside requested window")
            if stage is not None:
                # A positive row without an announcement is counted above
                # and blocks the entire request in the final report.
                if not frame.ann_date.isna().any():
                    stage.add(name, frame, origin)
            else:
                chunks[name].append(frame)
                origins[name].add(origin)
        if stage is not None or last == stop:
            for label, archive in (("nav_unpriced", held), ("nav_unannounced", undated)):
                for market, rel in _hold_nav(source, archive, label).items():
                    review_files[market].append(rel)
                    archive[market].clear()
        first = last + timedelta(days=1)
    for name in selected:
        result = _metadata(source, name)
        markets = {"etf_nav_premium": ("E",), "fund_nav": ("E", "O")}.get(name, ())
        restored = sum(diagnostics[x]["announcement_recovered"] for x in markets)
        invisible = sum(diagnostics[x]["unannounced_held"] for x in markets)
        unannounced = (
            sum(diagnostics[x]["positive_missing_announcement"] for x in markets) - restored - invisible
        )
        if invalid[name]:
            result.update(status="invalid_nav", invalid_nav=invalid[name])
        elif unannounced:
            result.update(status="missing_publication", missing_publication=unannounced)
        elif stage is not None:
            result = stage.results[name]
        elif not chunks[name]:
            result.update(status="empty")
        else:
            data = pd.concat(chunks[name], ignore_index=True)
            if name == "bond_yield":
                data = data.merge(cn, on="date", how="outer", validate="1:1")
                if "yield_us_10y" not in data or not data.yield_us_10y.notna().any():
                    raise ValueError("missing US 10Y")
            missing = int(data.ann_date.isna().sum()) if "ann_date" in data else 0
            observed_shares = (
                name == "etf_share_flow" and "available_at" in data and data.available_at.notna().all()
            )
            if missing and not observed_shares:
                result.update(status="missing_publication", missing_publication=missing)
            else:
                result = _append(source, name, data, "+".join(sorted(origins[name])))
                if missing:
                    receipt = data.get("_share_receipt_time")
                    result.update(
                        observation_only=missing,
                        observation_day=str(receipt.max())[:10] if receipt is not None else str(observed),
                    )
        if name == "etf_share_flow":
            covered = {day for part in chunks[name] for day in part.date.dt.strftime("%Y%m%d").unique()}
            missing_days = sorted(share_days - covered)
            result.update(
                scope="listed_sh_sz_share_observations",
                share_identifier_exceptions=share_exceptions,
                share_identifier_reviews=share_reviews,
                observed_sessions=len(covered),
                excluded_off_exchange=excluded_off_exchange,
                missing_days=missing_days,
                complete=(
                    result["status"] == "ok" and bool(covered) and not missing_days and not share_exceptions
                ),
            )
        if markets:
            excluded = sum(diagnostics[market]["unpriced_held"] for market in markets)
            result["nav_unpriced_held"] = excluded
            if confirmed_only is True:
                gaps = {m: missing_sessions[m] for m in markets if missing_sessions[m]}
                result.update(
                    scope="confirmed_priced_nav",
                    nav_unannounced_held=invisible,
                    nav_announcement_recovered=restored,
                    complete=result["status"] == "ok" and not excluded and not invisible and not gaps,
                    review_files=[file for m in markets for file in review_files[m]],
                )
                if stage is not None:
                    result["nav_missing_sessions"] = gaps
            attempts = sum(diagnostics[market]["rechecked"] for market in markets)
            recovered = sum(diagnostics[market]["recovered"] for market in markets)
            result.update(
                nav_rechecked=attempts,
                nav_recovered=recovered,
                nav_recheck_failed=attempts - recovered,
                nav_diagnostics={market: diagnostics[market] for market in markets},
            )
        results.append(result)
    return results
