"""Dated exchange evidence. Never infer an early delisting from missing bars."""

from __future__ import annotations

import hashlib
import json
import os
import subprocess

import pandas as pd

from qdata.time_utils import parse_date_series

# SZSE option_hybg, tab2, 2025-03-31. Both adjusted, zero-open-interest
# series were taken off the market BEFORE the session, not at May expiry.
# https://www.szse.cn/api/report/ShowReport/data?SHOWTYPE=JSON&CATALOGID=option_hybg&TABKEY=tab2&txtKsrq=2025-03-31&txtZzrq=2025-03-31
DELISTINGS = {
    "90005271.SZ": ("159919C2505M003700A", "2025-03-31"),
    "90005272.SZ": ("159919C2505M003800A", "2025-03-31"),
}


def active_terms(master):
    """Compute an inclusive last eligible calendar date without altering raw master evidence."""
    info = master.copy()
    for col in ("list_date", "delist_date", "maturity_date"):
        info[col] = parse_date_series(info.get(col, pd.Series(pd.NaT, index=info.index)), errors="coerce")
    info["expiry"] = info[["delist_date", "maturity_date"]].min(axis=1)
    for symbol, (contract, removed) in DELISTINGS.items():
        match = (
            info.ts_code.eq(symbol)
            & info.exchange.eq("SZSE")
            & info.maturity_date.dt.strftime("%y%m").eq(contract[7:11])
        )
        if not match.any():
            continue
        selected = info.loc[match]
        if not selected.call_put.eq(contract[6]).fillna(False).all():
            raise ValueError("Conflicting exchange contract type")
        if "underlying" in selected:
            codes = selected.underlying.astype("string").str.extract(
                r"^(?:OP)?([15]\d{5})(?:\.SZ)?$", expand=False
            )
            if not codes.eq(contract[:6]).fillna(False).all():
                raise ValueError("Conflicting exchange underlying")
        stop = pd.Timestamp(removed) - pd.Timedelta(days=1)
        info.loc[match, "expiry"] = info.loc[match, "expiry"].clip(upper=stop)
    return info


# Daily checksums cover every SZSE underlying, not just the two removed series.
# Reproduction: GET https://www.szse.cn/api/report/ShowReport/data with
# SHOWTYPE=JSON, CATALOGID=ysprdzb, TABKEY=tab1, txtQueryDate=YYYY-MM-DD.
# For each session sort {bddm: [cjl, rccjl, rpcjl, wpchyzs]} and hash integer counts.
SZSE_SESSION_DIGESTS = {
    "2025-03-31": "94e5e5c19f2fdb41742b25b1a7bcd441086d21cc9c26ecd47c9364b812a10598",
    "2025-04-01": "b1cac701b85bb2f4f1b10fde48eff6cd0512923834c062874fd52a575b167813",
    "2025-04-02": "f2fd277e803b55eb305632527726231134c866e57cae318b0917853848474492",
    "2025-04-03": "aaf9666f25674ee93345606688bd1d69c43959d4f221e40bd8b78f9bfde90090",
    "2025-04-07": "f70c6bbaca7812d8c4d180b3e155fa62562445cb1d4a1a37fec7344abf4d1bd9",
    "2025-04-08": "ad323d9a9334eb86c55fb4ffd83cddd714ea9cb2d9118074951858c534b71178",
    "2025-04-09": "070807a00a29ac7aade96d9fa7b9446357d35f33a1875c5972b4139729b49a6c",
    "2025-04-10": "d2ade248bc9e4c573789b7d57100091438bd729b398b5c0bca1086c98ab0b144",
    "2025-04-11": "0d21498c708afee25f225e54a864746330e81a7af1b68a2ff082ed9971339aee",
    "2025-04-14": "5aa0e270854e47151fdfd751d2ca5a8af2b52dfc4d51b26d0382c300da9e7b22",
    "2025-04-15": "7e2ecbb391ebf69a5a4125f47d6451b29e6ff78510b760905a4f46d05e21dff0",
    "2025-04-16": "0b2d8c96895227ed07b36d5ffc985bc0e580a45ab78d156e5a30740ef3513441",
    "2025-04-17": "8b482fa6f8290c9b276107c1d54ce7a2ebb17863f5b04052ab20d92ebe38a043",
    "2025-04-18": "db487ca7962176cc0814dcd0f8b3de4934ad490b623e746328363717421e48a2",
    "2025-04-21": "4d6cc2062177f7c1b415be259f374c209be67e8022f50bba6007c6d5909b410d",
    "2025-04-22": "b5dc9e0b862f4f0a4c9add9cbc266b5375d458380e750949b8f50d7dd392507a",
    "2025-04-23": "6a8a6dcb9a7d0cafa37bfd8cb7b5d22c6aad8925088e17c360a4752f64183bbd",
    "2025-04-24": "dec019f18fd3e7e486da6233ba482aa5a1e358ec2dbf0413ab2544d924c7e900",
    "2025-04-25": "59027711613d00556d5c8039091c66a7d6a6f1d9de682a2847b7f29d137957b3",
    "2025-04-28": "0922e6a4e135eeb01c2e6db6ace88a553491617a5540c85f08f43af61666c61c",
    "2025-04-29": "8fa10531dc10c44f19f2c2fcd5a3b1316ad13131e604c6d0a6d68cc18ddb8048",
    "2025-04-30": "4b3751565128b0519a492837ddd0de9512df359dcfee0ebf00055620fbe50f81",
    "2025-05-06": "94b76729718daa8852224aca5e208a86eef55e1b25cadd555136f0489bdb7303",
    "2025-05-07": "7583604647475c04c7f51e5f7d5997512ca77b096528a63c37b983d36647fa56",
    "2025-05-08": "e1d6852c61aeedceb8d52edb4f8ee907aa2c353081f2e2aaa3dcba16f14e072d",
    "2025-05-09": "ca66d3e74acb3fbaa9c045f188bbb48bb9117465c27f7465c363717c070b4a7f",
    "2025-05-12": "6f18305741ec5fe4962af9f7c4b35fdca778a37093f8f3a0f37046e3b6083efe",
    "2025-05-13": "bc356afc89a55dfe206692b421e90fa5e30ae837626d5ae4621a61024ab9491a",
    "2025-05-14": "b465c2a2a7b7f616a10507dafb1f22aceabc2f22dc18574adba9bb67296aeda7",
    "2025-05-15": "bbd4ded8a3fc16d558de0b76a883ebf3c3a19fc5f84cd86a40c4343e0894200f",
    "2025-05-16": "52267a88b3a1f9b95eea94014ee9f6cfbc2040b8d070b1958c18a37c2dde3ab1",
    "2025-05-19": "5a4a154f3ab37cb7b360cd2bdd5470cb4dd8e4d185a991c064af385a6d9422ba",
    "2025-05-20": "d104d0b030e0e7f45ff3e955d742097a22f983135e05c91a43403421578c5dce",
    "2025-05-21": "f8ea5c337ea674ea976c9ff8411536e9464addb402dd346880feac98cd8330fe",
    "2025-05-22": "50bd57b9f9e5c0027a0ea8145fa7ef149936123d21a881763a8a1d9b82b05ae3",
    "2025-05-23": "a1ddddf1d3a3ca528ed7a827fabd03f50976728ce7b6e3c48c3dff7ff13ad44a",
    "2025-05-26": "9c0a1bab90fc854075950882fe56c4fa9deec3373a6844080701e56eba7931c4",
    "2025-05-27": "bb91df5b3a25f33a3e1e26ad1245ac674efc499ff73543d6e591b98338b70e2e",
    "2025-05-28": "3cdb867f3e165c7c77ba888dbd71cbedd1fc55a4e2f050cf8907ddb3ea558091",
}


def verify_exchange_totals(stats, sessions):
    """A discrepancy blocks the affected backfill. Do not overwrite the provider's counts."""
    expected = sorted(set(sessions).intersection(SZSE_SESSION_DIGESTS))
    if not expected:
        return {}
    fields = ["total_volume", "call_volume", "put_volume", "open_interest"]
    rows = {}
    mismatches = {}
    if not stats.empty:
        values = stats.loc[stats.underlying_code.str.endswith(".SZ")]
        if "exchange_open_interest" in values:
            values = values.assign(open_interest=values.exchange_open_interest.fillna(values.open_interest))
        for day, group in values.groupby(values.date.dt.strftime("%Y-%m-%d")):
            counts = group.set_index("underlying_code")[fields]
            if counts.index.has_duplicates or not counts.eq(counts.astype("int64")).all().all():
                raise ValueError("Invalid exchange totals")
            data = {k[:6]: v.tolist() for k, v in counts.astype("int64").iterrows()}
            rows[day] = hashlib.sha256(json.dumps(data, sort_keys=True, allow_nan=False).encode()).hexdigest()
            if day in expected and rows[day] != SZSE_SESSION_DIGESTS[day] and len(mismatches) < 2:
                # Session totals only. Never expose raw contract records.
                mismatches[day] = {key: vals for key, vals in data.items() if key.isdigit() and len(key) == 6}
    return {
        "szse_examples": mismatches,
        "szse_checked": len(expected),
        "szse_mismatches": [d for d in expected if rows.get(d) != SZSE_SESSION_DIGESTS[d]],
    }


ARCHIVE_SHA = "667069fa93df12e81d574e42653e501735ec05f73a652b018f3580218787e39a"


def archived_positions(lake, days):
    """Use the same reviewed SZSE report even on runners unable to reach the exchange."""
    path = f"{lake}/_staging/szse-ysprdzb-20250331-20250528-{ARCHIVE_SHA[:12]}.json"
    payload = subprocess.check_output(["rclone", "cat", path, "--retries", "4"], timeout=90)
    if hashlib.sha256(payload).hexdigest() != ARCHIVE_SHA:
        raise ValueError("SZSE source archive integrity mismatch")
    reports = json.loads(payload)
    if set(reports) != set(SZSE_SESSION_DIGESTS):
        raise ValueError("Missing exchange publication days")
    return (
        {day: {code: fields[3] for code, fields in reports[day].items()} for day in days},
        dict.fromkeys(days, "szse.ysprdzb"),
    )


def published_positions(client, days):
    """Get exchange OI separately. An aggregate is never evidence of a single contract quote."""
    import requests

    lake = os.getenv("GDRIVE_LAKE_PATH") or os.getenv("LAKE")
    if lake and os.getenv("GITHUB_ACTIONS") == "true" and os.getenv("RCLONE_CONFIG"):
        return archived_positions(lake, days)
    rows = {}
    try:
        daily = client.pages(
            "opt_mkt_d",
            exchange="SZSE",
            start_date=min(days).replace("-", ""),
            end_date=max(days).replace("-", ""),
            limit=1000,
        )
    except (PermissionError, RuntimeError):
        daily = pd.DataFrame()
    if {"ts_code", "trade_date", "oi_total", "exchange"} <= set(daily.columns):
        for record in daily.itertuples(index=False):
            if record.exchange != "SZSE":
                raise ValueError("Wrong exchange in published OI")
            day = str(pd.Timestamp(str(record.trade_date)).date())
            if day not in days:
                continue
            code = str(record.ts_code).split(".")[0]
            if code in rows.setdefault(day, {}):
                raise ValueError("Duplicate exchange OI")
            rows[day][code] = record.oi_total
    matched = {"159901", "159915", "159919", "159922"}
    via = {}
    with requests.Session() as session:
        for day in days:
            if set(rows.get(day, {})) == matched:
                via[day] = "tushare.opt_mkt_d"
                continue
            response = session.get(
                "https://www.szse.cn/api/report/ShowReport/data",
                params={"SHOWTYPE": "JSON", "CATALOGID": "ysprdzb", "TABKEY": "tab1", "txtQueryDate": day},
                timeout=12,
            )
            response.raise_for_status()
            report = response.json()[0]
            metadata = report["metadata"]
            if (
                metadata["catalogid"] != "ysprdzb"
                or len(report["data"]) != 4
                or not any(
                    p["name"] == "txtQueryDate" and p["defaultValue"] == day for p in metadata["conditions"]
                )
            ):
                raise ValueError("Wrong daily SZSE publication")
            rows[day] = {x["bddm"]: int(str(x["wpchyzs"]).replace(",", "")) for x in report["data"]}
            if set(rows[day]) != matched:
                raise ValueError("Incomplete daily SZSE publication")
            via[day] = "szse.ysprdzb"
    return rows, via


def reconcile_positions(stats, days, client):
    """Retain the contract sum and validate the official figure against the archived daily digest."""
    targets = sorted(set(days).intersection(SZSE_SESSION_DIGESTS))
    if not targets or stats.empty:
        return verify_exchange_totals(stats, days)
    observations, sources = published_positions(client, targets)
    stamps = stats.date.dt.strftime("%Y-%m-%d")
    selected = stamps.isin(targets) & stats.underlying_code.str.endswith(".SZ")
    stats.loc[selected, "exchange_open_interest"] = [
        observations[day][code[:6]]
        for day, code in zip(stamps[selected], stats.loc[selected, "underlying_code"], strict=True)
    ]
    stats.loc[selected, "exchange_oi_source"] = stamps[selected].map(sources)
    report = verify_exchange_totals(stats, targets)
    report["szse_oi_differences"] = int(
        stats.loc[selected, "open_interest"].ne(stats.loc[selected, "exchange_open_interest"]).sum()
    )
    return report
