"""Data Cache Inventory & Health — table-level catalog, storage audit, anomaly detection.

Perspective: macro-level inventory, NOT quality scoring (see scoring.py).
DOES NOT overlap with:
  - scan.py        (null-rate micro view per column)
  - scoring.py     (5-dimension quality scores)
  - compare.py     (cross-source comparison)
  - spot_check.py  (random row sampling)

Output: structured dict → CLI renders as table/markdown/JSON.
"""

from __future__ import annotations

import json
import subprocess
from datetime import date, datetime, timezone
from pathlib import Path
from typing import Any

import pandas as pd

from qdata.core.config import CACHE_DIR as DATA_CACHE_DIR
from qdata.core.config import MARKET_DATA_DIR

# ---------------------------------------------------------------------------
# Constants
# ---------------------------------------------------------------------------
FACTORS_DIR = DATA_CACHE_DIR / "factors"
REPURCHASE_DIR = DATA_CACHE_DIR / "repurchase"
AI_GEN_DIR = DATA_CACHE_DIR / "ai_gen_plugin_data"

_KNOWN_DIRS = {MARKET_DATA_DIR, FACTORS_DIR, REPURCHASE_DIR, AI_GEN_DIR}

_DAYS_SINCE_CUTOFFS = {
    "daily": 7,
    "event": 30,
    "quarterly": 90,
}


# ---------------------------------------------------------------------------
# Low-level helpers
# ---------------------------------------------------------------------------

def _size_mb(path: Path) -> float:
    try:
        r = subprocess.run(
            ["du", "-sk", str(path)], capture_output=True, text=True, timeout=30, check=False
        )
        return round(int(r.stdout.split()[0]) / 1024, 1)
    except Exception:
        return 0.0


def _is_date_dir(name: str) -> bool:
    raw = name.split("=", 1)[-1].strip().replace(" 00:00:00", "")
    try:
        date.fromisoformat(raw)
        return True
    except ValueError:
        return False


def _clean_date_str(name: str) -> str:
    return name.split("=", 1)[-1].strip().replace(" 00:00:00", "")


def _iter_dated_dirs(table_dir: Path) -> list[str]:
    dates: set[str] = set()
    for d in table_dir.iterdir():
        if not d.is_dir():
            continue
        if _is_date_dir(d.name):
            dates.add(_clean_date_str(d.name))
    return sorted(dates)


def _first_last(dates: list[str]) -> tuple[str | None, str | None]:
    if not dates:
        return None, None
    return dates[0], dates[-1]


def _sample_parquet(table_dir: Path, max_samples: int = 5) -> tuple[int, set[str], int]:
    total_rows = 0
    symbols: set[str] = set()
    samples = 0
    candidates: list[Path] = []
    for d in sorted(table_dir.iterdir()):
        if d.is_dir():
            candidates.extend(sorted(d.glob("*.parquet")))
    candidates.extend(sorted(table_dir.glob("*.parquet")))
    for pf in candidates[:max_samples]:
        try:
            df = pd.read_parquet(pf)
            total_rows += len(df)
            samples += 1
            if "symbol" in df.columns:
                symbols.update(df["symbol"].dropna().astype(str).unique())
        except Exception:
            pass
    return total_rows, symbols, samples


def _days_since(d: str | None) -> int | None:
    if d is None:
        return None
    try:
        return (datetime.now(timezone.utc).date() - date.fromisoformat(d)).days
    except (ValueError, TypeError):
        return None


# ---------------------------------------------------------------------------
# Scanners
# ---------------------------------------------------------------------------

def scan_partitioned(base: Path, max_samples: int = 5) -> dict[str, dict]:
    """Scan a layer of key=date partitioned tables (daily / event / quarterly)."""
    tables: dict[str, dict] = {}
    if not base.exists():
        return tables
    for table_dir in sorted(base.iterdir()):
        if not table_dir.is_dir():
            continue
        # Skip system directories (e.g. _locks)
        if table_dir.name.startswith("_"):
            continue
        tname = table_dir.name
        dates = _iter_dated_dirs(table_dir)
        n_dates = len(dates)
        first, last = _first_last(dates)
        size = _size_mb(table_dir)

        flat_pq = list(table_dir.glob("*.parquet"))
        if n_dates == 0 and flat_pq:
            n_dates = len(flat_pq)

        tr, syms, ns = _sample_parquet(table_dir, max_samples=max_samples)
        est_rows = int(tr / ns * n_dates) if ns > 0 and n_dates > 0 else 0

        tables[tname] = {
            "dates": n_dates,
            "size_mb": size,
            "first_date": first,
            "last_date": last,
            "est_rows": est_rows,
            "est_symbols": len(syms),
        }
    return tables


def scan_factors() -> dict[str, dict]:
    """Scan factors/ year directories."""
    if not FACTORS_DIR.exists():
        return {}
    years: dict[str, dict] = {}
    for yr_dir in sorted(FACTORS_DIR.iterdir()):
        if not yr_dir.is_dir():
            continue
        yr = yr_dir.name
        date_dirs: list[Path] = []
        flat_pq: list[Path] = []
        for d in yr_dir.iterdir():
            if d.is_dir() and _is_date_dir(d.name):
                date_dirs.append(d)
            elif d.suffix == ".parquet":
                flat_pq.append(d)
        if not date_dirs and not flat_pq:
            continue
        size = _size_mb(yr_dir)
        total_files = len(flat_pq)
        for dd in date_dirs:
            total_files += len(list(dd.glob("*.parquet")))
        years[yr] = {
            "date_count": len(date_dirs) if date_dirs else len(flat_pq),
            "file_count": total_files,
            "size_mb": size,
        }
    return years


def scan_repurchase() -> dict[str, dict]:
    if not REPURCHASE_DIR.exists():
        return {}
    subs: dict[str, dict] = {}
    for sub in sorted(REPURCHASE_DIR.iterdir()):
        if not sub.is_dir():
            continue
        sname = sub.name
        n_files = len(list(sub.iterdir()))
        subs[sname] = {
            "files": n_files,
            "csv": len(list(sub.glob("*.csv"))),
            "parquet": len(list(sub.glob("*.parquet"))),
            "size_mb": _size_mb(sub),
        }
    return subs


def scan_ai_gen() -> dict[str, Any]:
    if not AI_GEN_DIR.exists():
        return {"total_dirs": 0, "non_empty": 0, "file_count": 0}
    total_dirs = 0
    non_empty = 0
    file_count = 0
    for d in sorted(AI_GEN_DIR.iterdir()):
        if d.is_dir():
            total_dirs += 1
            contents = [c for c in d.iterdir() if c.is_file()]
            if contents:
                non_empty += 1
                file_count += len(contents)
    return {"total_dirs": total_dirs, "non_empty": non_empty, "file_count": file_count}


# ---------------------------------------------------------------------------
# Other (uncategorized) directories scanner
# ---------------------------------------------------------------------------


def scan_other() -> dict[str, Any]:
    """Scan CACHE_DIR subdirs not covered by known scanners."""
    details: dict[str, float] = {}
    total_mb = 0.0
    for d in sorted(DATA_CACHE_DIR.iterdir()):
        if not d.is_dir():
            continue
        if d in _KNOWN_DIRS:
            continue
        mb = _size_mb(d)
        details[d.name] = mb
        total_mb += mb
    return {"total_mb": round(total_mb, 1), "details": details}


# ---------------------------------------------------------------------------
# Analysis / health checks
# ---------------------------------------------------------------------------

def _classify_health(info: dict) -> str:
    """Return health status: ok / sparse / empty / stale."""
    d = info.get("dates", 0)
    if d == 0:
        return "empty"
    if d == 1:
        return "sparse"
    return "ok"


def build_inventory() -> dict[str, Any]:
    """Full inventory scan — returns structured dict."""

    daily = scan_partitioned(MARKET_DATA_DIR / "daily")
    event = scan_partitioned(MARKET_DATA_DIR / "event")
    quarterly = scan_partitioned(MARKET_DATA_DIR / "quarterly")
    factors = scan_factors()
    repurchase = scan_repurchase()
    ai_gen = scan_ai_gen()
    other = scan_other()

    # Merge into unified market list
    all_market: dict[str, dict] = {}
    for tname, info in daily.items():
        info["layer"] = "daily"
        all_market[tname] = info
    for tname, info in event.items():
        info["layer"] = "event"
        all_market[tname] = info
    for tname, info in quarterly.items():
        info["layer"] = "quarterly"
        all_market[tname] = info

    totals = {
        "daily": {"tables": len(daily), "files": sum(t["dates"] for t in daily.values()), "size_mb": round(sum(t["size_mb"] for t in daily.values()), 1)},
        "event": {"tables": len(event), "files": sum(t["dates"] for t in event.values()), "size_mb": round(sum(t["size_mb"] for t in event.values()), 1)},
        "quarterly": {"tables": len(quarterly), "files": sum(t["dates"] for t in quarterly.values()), "size_mb": round(sum(t["size_mb"] for t in quarterly.values()), 1)},
        "factors": {"years": len(factors), "files": sum(t["file_count"] for t in factors.values()), "size_mb": round(sum(t["size_mb"] for t in factors.values()), 1)},
        "repurchase": {"categories": len(repurchase), "files": sum(t["files"] for t in repurchase.values()), "size_mb": round(sum(t["size_mb"] for t in repurchase.values()), 1)},
        "ai_gen": {"dirs": ai_gen["total_dirs"], "files": ai_gen["file_count"]},
        "other": {"dirs": len(other["details"]), "size_mb": other["total_mb"], "details": other["details"]},
    }

    grand = sum(v["size_mb"] for v in totals.values() if isinstance(v, dict) and "size_mb" in v)
    totals["grand_total_mb"] = round(grand, 1)

    # --- Anomalies ---
    anomalies: list[dict] = []

    for tname, info in all_market.items():
        h = _classify_health(info)
        if h != "ok":
            anomalies.append({"table": tname, "layer": info["layer"], "issue": f"{h} ({info['dates']} days)", "severity": "high" if h == "empty" else "medium"})

    # Staleness
    for tname, info in all_market.items():
        ds = _days_since(info.get("last_date"))
        cutoff = _DAYS_SINCE_CUTOFFS.get(info.get("layer", "daily"), 7)
        if ds is not None and info.get("dates", 0) >= cutoff and ds > cutoff:
            anomalies.append({"table": tname, "layer": info["layer"], "issue": f"stale ({ds}d since {info['last_date']})", "severity": "low"})

    # Factor gaps
    factor_years_int = sorted(int(y) for y in factors if y.isdigit())
    if factor_years_int:
        for y in range(factor_years_int[0], factor_years_int[-1] + 1):
            if y not in factor_years_int:
                anomalies.append({"table": f"factors/{y}", "layer": "factors", "issue": "missing year", "severity": "medium"})

    return {
        "generated_at": datetime.now(timezone.utc).isoformat(),
        "daily": daily,
        "event": event,
        "quarterly": quarterly,
        "factors": factors,
        "repurchase": repurchase,
        "ai_gen": ai_gen,
        "totals": totals,
        "anomalies": sorted(anomalies, key=lambda x: {"high": 0, "medium": 1, "low": 2}.get(x["severity"], 3)),
    }


# ---------------------------------------------------------------------------
# Presenters
# ---------------------------------------------------------------------------

def _fmt_size_mb(mb: float) -> str:
    return f"{mb:.0f}" if mb >= 1 else "<1"


def to_markdown(inv: dict) -> str:
    """Render inventory as Markdown."""
    now = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M")
    lines: list[str] = []
    p = lines.append

    p("# Data Cache Inventory & Health")
    p("")
    p(f"生成时间: {now}")
    p("")
    p("---")
    p("")

    # ---- Summary ----
    p("## 概览\n")
    t = inv["totals"]
    p("| 类别 | 数量 | 大小 |")
    p("|------|------|------|")
    p(f"| Market Data Daily | {t['daily']['tables']} 表 ~{t['daily']['files']}+ 文件 | ~{t['daily']['size_mb']:.0f}MB |")
    p(f"| Market Data Event | {t['event']['tables']} 表 ~{t['event']['files']}+ 文件 | ~{t['event']['size_mb']:.0f}MB |")
    p(f"| Market Data Quarterly | {t['quarterly']['tables']} 表 ~{t['quarterly']['files']}+ 文件 | ~{t['quarterly']['size_mb']:.0f}MB |")
    p(f"| Factors | {t['factors']['years']} 年 {t['factors']['files']}+ 文件 | ~{t['factors']['size_mb']:.0f}MB |")
    p(f"| Repurchase | {t['repurchase']['categories']} 类 {t['repurchase']['files']}+ 文件 | ~{t['repurchase']['size_mb']:.0f}MB |")
    p(f"| AI Gen | {t['ai_gen']['dirs']} 目录 {t['ai_gen']['files']} 文件 | — |")
    p(f"| Other | {t['other']['dirs']} 目录 | ~{t['other']['size_mb']:.0f}MB |")
    p("")
    p(f"**缓存总量**: ~{t['grand_total_mb']:.0f}MB (~{t['grand_total_mb']/1024:.1f}GB)\n")
    p("---\n")

    # ---- Anomalies ----
    p("## 异常清单\n")
    anomalies = inv.get("anomalies", [])
    if anomalies:
        p("| 表名 | 层 | 问题 | 严重度 |")
        p("|------|-----|------|--------|")
        for a in anomalies:
            badge = {"high": "🔴 高", "medium": "🟡 中", "low": "🟢 低"}.get(a["severity"], a["severity"])
            p(f"| {a['table']} | {a['layer']} | {a['issue']} | {badge} |")
    else:
        p("无异常\n")
    p("---\n")

    # ---- Top-10 largest ----
    p("## 最大表 Top 10\n")
    combined = {}
    for layer in ("daily", "event", "quarterly"):
        for tname, info in inv[layer].items():
            combined[tname] = {**info, "layer": layer}
    top10 = sorted(combined.items(), key=lambda x: x[1]["size_mb"], reverse=True)[:10]
    p("| 排名 | 表名 | 层 | 大小(MB) | 日期数 |")
    p("|------|------|-----|----------|--------|")
    for i, (tname, info) in enumerate(top10, 1):
        p(f"| {i} | {tname} | {info['layer']} | {info['size_mb']:.0f} | {info['dates']} |")
    p("")

    # ---- Layer details ----
    for layer_label, layer_key in [("Daily", "daily"), ("Event", "event"), ("Quarterly", "quarterly")]:
        tables = inv[layer_key]
        if not tables:
            continue
        date_label = "日期数" if layer_key != "quarterly" else "季度数"
        p(f"## {layer_label} 层 ({len(tables)} 表)\n")
        p(f"| 表名 | {date_label} | 大小(MB) | 最新日期 | 滞后天数 |")
        p("|------|--------|----------|----------|----------|")
        for tname in sorted(tables, key=lambda x: tables[x]["size_mb"], reverse=True):
            info = tables[tname]
            ds = _days_since(info.get("last_date"))
            ds_str = f"{ds}d" if ds is not None else "-"
            p(f"| {tname} | {info['dates']} | {_fmt_size_mb(info['size_mb'])} | {info['last_date'] or '-'} | {ds_str} |")
        p("")

    # ---- Factors ----
    p("## Factors 层\n")
    p("| 年份 | 交易日 | 文件数 | 大小(MB) |")
    p("|------|--------|--------|----------|")
    for yr in sorted(inv["factors"]):
        info = inv["factors"][yr]
        p(f"| {yr} | {info['date_count']} | {info['file_count']} | {info['size_mb']:.0f} |")
    p("")

    # ---- Suggestions ----
    p("---\n")
    p("## 建议\n")
    suggestions = []
    for a in anomalies:
        if a["severity"] == "high":
            suggestions.append(f"- **{a['table']}** ({a['layer']}): {a['issue']} — 需立即处理")
        elif a["severity"] == "medium":
            suggestions.append(f"- **{a['table']}** ({a['layer']}): {a['issue']} — 建议关注")
    if suggestions:
        for s in suggestions:
            p(s)
    else:
        p("无待处理事项\n")

    return "\n".join(lines)


def to_dataframe(inv: dict) -> pd.DataFrame:
    """Flatten inventory into a DataFrame for tabular display."""
    rows = []
    for layer in ("daily", "event", "quarterly"):
        for tname, info in inv[layer].items():
            ds = _days_since(info.get("last_date"))
            rows.append({
                "table": tname,
                "layer": layer,
                "dates": info["dates"],
                "size_mb": info["size_mb"],
                "first_date": info.get("first_date", ""),
                "last_date": info.get("last_date", ""),
                "stale_days": ds or 0,
                "est_rows": info.get("est_rows", 0),
                "est_symbols": info.get("est_symbols", 0),
            })
    return pd.DataFrame(rows)


# ---------------------------------------------------------------------------
# CLI entry point
# ---------------------------------------------------------------------------

def run_inventory(output_format: str = "md") -> str:
    """Run inventory scan and return rendered output."""
    inv = build_inventory()
    if output_format == "json":
        return json.dumps(inv, indent=2, ensure_ascii=False, default=str)
    return to_markdown(inv)


if __name__ == "__main__":
    import argparse
    parser = argparse.ArgumentParser(description="Data Cache Inventory & Health")
    parser.add_argument("--json", action="store_true", help="JSON output")
    args = parser.parse_args()
    out = run_inventory("json" if args.json else "md")
    print(out)
