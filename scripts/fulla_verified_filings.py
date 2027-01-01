"""Retrieve optional disclosure columns for an *existing* filing, without picking revisions.

See Tushare documents 33, 36, 44 and 79. Some fields (including credit_impa_loss
and use_right_assets) are omitted from the default response. Explicitly request
those fields and independently compare the amounts already in the snapshot.
"""

from __future__ import annotations

import numpy as np
import pandas as pd

from qdata.time_utils import parse_date_series, shanghai_today

KEYS = ["symbol", "report_date", "pub_date"]
TARGETS = {
    "financial_income",
    "financial_balance",
    "income_detailed",
    "cashflow_detailed",
    "finance_indicators",
    "goodwill",
}
# Only consolidated, unadjusted statements (report_type=1). Final values in
# statements, quarterly-only values and pre-correction numbers are distinct.
FIELDS = {
    "income_vip": "report_type,f_ann_date,revenue,total_revenue,n_income,n_income_attr_p,operate_profit,"
    "basic_eps,diluted_eps,credit_impa_loss,ebit,ebitda",
    "balancesheet_vip": (
        "report_type,f_ann_date,total_assets,total_liab,total_share,goodwill,use_right_assets"
    ),
    "cashflow_vip": "report_type,f_ann_date,n_cashflow_act,n_cashflow_inv_act,n_cash_flows_fnc_act,"
    "recp_tax_rends,c_fr_sale_sg",
    "fina_indicator_vip": "eps,dt_eps,roe,bps,basic_eps_yoy,assets_to_eqt,ebit,ebitda,profit_dedt,or_yoy",
}
INCOME = {
    "operating_revenue": "revenue",
    "total_revenue": "total_revenue",
    "net_profit": "n_income",
    "net_profit_parent": "n_income_attr_p",
    "operating_profit": "operate_profit",
    "eps": "basic_eps",
    "diluted_eps": "diluted_eps",
}


def _numeric(frame, field):
    if field not in frame:
        return pd.Series(np.nan, index=frame.index)
    values = pd.to_numeric(frame[field], errors="coerce").astype(float)
    return values.where(np.isfinite(values))


def _agree(existing, observed, mapping, minimum=2):
    """Any two corroborating numbers including at least one nonzero. No contradictions."""
    checked = pd.Series(0, index=existing.index)
    conflict = nonzero = pd.Series(False, index=existing.index)
    for old, new in mapping.items():
        a, b = _numeric(existing, old), _numeric(observed, new)
        shared = a.notna() & b.notna()
        conflict = conflict | (shared & ~np.isclose(a, b, rtol=1e-9, atol=1e-8))
        checked = checked + shared.astype(int)
        nonzero = nonzero | (shared & a.ne(0))
    return ~conflict & nonzero & checked.ge(minimum)


def _page(client, api, period):
    cols = FIELDS[api]
    fields = f"ts_code,ann_date,end_date,{cols}"
    print(f"Checking {api} period={period}", flush=True)
    try:
        raw = client.pages(api, period=period, fields=fields, limit=500 if api == "cashflow_vip" else 1000)
    except TimeoutError:
        # Start again at offset zero. Never splice pages from independent responses.
        print(f"::warning::{api} period={period} timed out. Re-reading the entire quarter.", flush=True)
        try:
            raw = client.pages(api, period=period, fields=fields, limit=250)
        except TimeoutError:
            raise TimeoutError(f"Failed complete quarter {api} period={period}") from None
    if raw.empty:
        return pd.DataFrame()
    if not {"ts_code", "ann_date", "end_date"} <= set(raw):
        raise ValueError("Missing disclosure identity")
    raw = raw.copy()
    raw["report_date"] = parse_date_series(raw.end_date)
    if not raw.report_date.eq(pd.Timestamp(period)).all():
        raise ValueError("Unexpected fiscal period")
    if api != "fina_indicator_vip":
        if "report_type" not in raw:
            raise ValueError("Missing statement scope")
        raw = raw.loc[_numeric(raw, "report_type").eq(1)].copy()
    raw["symbol"] = raw.ts_code.astype("string").str.strip()
    announced = raw.ann_date
    if "f_ann_date" in raw:
        announced = raw.f_ann_date.where(raw.f_ann_date.notna(), announced)
    raw["pub_date"] = parse_date_series(announced)
    keep = raw.symbol.str.fullmatch(r"[0-9]{6}\.(SH|SZ|BJ)", na=False)
    keep &= raw.pub_date.between(raw.report_date, pd.Timestamp(shanghai_today()))
    raw = raw.loc[keep].drop_duplicates()
    # Ignore all versions of a disputed key, including update flags.
    return raw.loc[~raw.duplicated(KEYS, keep=False)]


class FilingFields:
    def __init__(self, start, stop, client):
        self.start, self.stop, self.client = start, stop, client
        self.cache = {}

    def candidates(self, name, data):
        if not set(KEYS) <= set(data):
            return {}
        keys = data[KEYS].copy()
        keys["symbol"] = keys.symbol.astype("string").str.strip()
        for key in ("report_date", "pub_date"):
            keys[key] = parse_date_series(data[key])
        eligible = keys.report_date.dt.is_quarter_end & keys.report_date.between(
            pd.Timestamp(self.start), pd.Timestamp(self.stop)
        )
        eligible &= keys.pub_date.between(keys.report_date, pd.Timestamp(shanghai_today()))
        if name in ("financial_income", "financial_balance") or "report_type" in data:
            eligible &= _numeric(data, "report_type").eq(1)
        eligible &= ~keys.where(eligible, axis=0).duplicated(keep=False)
        periods = sorted(set(keys.loc[eligible, "report_date"].dt.strftime("%Y%m%d")))
        if not periods:
            return {}

        def align(api):
            parts = []
            for period in periods:
                cache_key = api, period
                if cache_key not in self.cache:
                    self.cache[cache_key] = _page(self.client, api, period)
                parts.append(self.cache[cache_key])
            observed = pd.concat(parts, ignore_index=True)
            if observed.empty:
                return pd.DataFrame(index=data.index)
            result = observed.set_index(KEYS).reindex(pd.MultiIndex.from_frame(keys))
            return result.set_axis(data.index)

        output = {}

        def assign(frame, label, mask, **mapping):
            for dst, field in mapping.items():
                output[dst] = (_numeric(frame, field).where(eligible & mask), f"{label}.{field}")

        if name == "financial_balance":
            bal = align("balancesheet_vip")
            same = _agree(data, bal, {"total_assets": "total_assets", "total_liabilities": "total_liab"})
            assign(bal, "balancesheet_vip", same, right_of_use_assets="use_right_assets")
        elif name == "cashflow_detailed":
            cash = align("cashflow_vip")
            same = _agree(
                data,
                cash,
                {
                    "operating_cf": "n_cashflow_act",
                    "investing_cf": "n_cashflow_inv_act",
                    "financing_cf": "n_cash_flows_fnc_act",
                    "goods_sale_cash": "c_fr_sale_sg",
                },
            )
            assign(cash, "cashflow_vip", same, tax_refund_cash="recp_tax_rends")
        elif name == "goodwill":
            bal = align("balancesheet_vip")
            same = _agree(data, bal, {"goodwill": "goodwill"}, minimum=1)
            assign(align("income_vip"), "income_vip", same, net_profit="n_income")
        elif name == "finance_indicators":
            ind = align("fina_indicator_vip")
            same = _agree(data, ind, {"eps": "eps", "eps_diluted": "dt_eps", "bps": "bps", "roe": "roe"})
            assign(
                ind,
                "fina_indicator_vip",
                same,
                eps_yoy="basic_eps_yoy",
                equity_multiplier="assets_to_eqt",
                ebit="ebit",
                ebitda="ebitda",
            )
            inc = align("income_vip")
            same &= _agree(data, inc, {"eps": "basic_eps", "eps_diluted": "diluted_eps"})
            assign(inc, "income_vip", same, revenue="revenue", net_profit="n_income")
        elif name in ("financial_income", "income_detailed"):
            inc = align("income_vip")
            same = _agree(data, inc, INCOME)
            assign(inc, "income_vip", same, credit_impairment_loss="credit_impa_loss")
            if name == "income_detailed":
                assign(inc, "income_vip", same, ebit="ebit", ebitda="ebitda")
            else:
                bal = align("balancesheet_vip")
                assign(
                    bal,
                    "balancesheet_vip",
                    same & _numeric(bal, "total_share").gt(0),
                    total_shares="total_share",
                )
                ind = align("fina_indicator_vip")
                same &= _agree(data, ind, {"eps": "eps", "diluted_eps": "dt_eps"})
                assign(
                    ind,
                    "fina_indicator_vip",
                    same,
                    net_profit_cut="profit_dedt",
                    operating_revenue_yoy="or_yoy",
                    # netprofit_yoy refers to owners of the parent. It cannot
                    # serve as the growth rate of consolidated n_income.
                )
        return output
