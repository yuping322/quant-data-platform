"""Data Cache Inventory & Health — table-level catalog, storage audit, anomaly detection."""

from __future__ import annotations

import json
import os
from datetime import date, datetime, timezone
from pathlib import Path
from typing import Any

import pandas as pd

from qdata.core.config import CACHE_DIR as DATA_CACHE_DIR
from qdata.core.config import MARKET_DATA_DIR
from qdata.data_quality._layout import (
    LAKE_LAYERS,
    extract_date_range,
    get_market_data_dir,
    is_internal_or_backup,
    list_table_parquet_files,
)
from qdata.data_quality.freshness import CUTOFF_DAYS as _DAYS_SINCE_CUTOFFS

FACTORS_DIR = DATA_CACHE_DIR / "factors"
REPURCHASE_DIR = DATA_CACHE_DIR / "repurchase"
AI_GEN_DIR = DATA_CACHE_DIR / "ai_gen_plugin_data"

_KNOWN_DIRS = {MARKET_DATA_DIR, FACTORS_DIR, REPURCHASE_DIR, AI_GEN_DIR}


def _size_mb(path: Path) -> float:
    """Compute total size in MB following symlinks (works on mounted/symlinked lakes)."""
    try:
        if not path.exists():
            return 0.0
        if path.is_file():
            return round(path.stat().st_size / (1024 * 1024), 2)
        total_bytes = 0
        for root_dir, _dirs, files in os.walk(path, followlinks=True):
            for fname in files:
                fpath = Path(root_dir) / fname
                try:
                    total_bytes += fpath.stat().st_size
                except OSError:
                    continue
        return round(total_bytes / (1024 * 1024), 2)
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
    if not table_dir.is_dir():
        return []
    for d in table_dir.iterdir():
        if not d.is_dir() or is_internal_or_backup(d):
            continue
        if _is_date_dir(d.name):
            dates.add(_clean_date_str(d.name))
    return sorted(dates)


def _first_last(dates: list[str]) -> tuple[str | None, str | None]:
    if not dates:
        return None, None
    return dates[0], dates[-1]


def _sample_parquet(table_path: Path, max_samples: int = 5) -> tuple[int, set[str], int, int]:
    total_rows = 0
    symbols: set[str] = set()
    samples = 0
    corrupt = 0
    candidates = list_table_parquet_files(table_path)
    for pf in candidates[:max_samples]:
        try:
            df = pd.read_parquet(pf)
            total_rows += len(df)
            samples += 1
            for id_col in ("symbol", "etf_code", "index_code", "industry_code", "concept_code", "bond_code", "fund_code"):
                if id_col in df.columns:
                    symbols.update(df[id_col].dropna().astype(str).unique())
                    break
        except Exception:
            corrupt += 1
    return total_rows, symbols, samples, corrupt


def _days_since(d: str | None) -> int | None:
    if d is None:
        return None
    try:
        return (datetime.now(timezone.utc).date() - date.fromisoformat(d)).days
    except (ValueError, TypeError):
        return None


def scan_partitioned(base: Path, max_samples: int = 5, *, layer: str | None = None) -> dict[str, dict]:
    """Scan a lake layer (daily / event / quarterly / macro / meta), supporting both sharded dirs and single parquet files."""
    tables: dict[str, dict] = {}
    if not base.exists():
        return tables
    inferred_layer = layer or base.name
    pkey = "report_date" if inferred_layer == "quarterly" else "date"

    for entry in sorted(base.iterdir()):
        if is_internal_or_backup(entry):
            continue
        if entry.is_dir():
            tname = entry.name
        elif entry.is_file() and entry.suffix == ".parquet":
            tname = entry.stem
        else:
            continue

        first_d, last_d, n_parts = extract_date_range(entry, partition_key=pkey)
        first = str(first_d) if first_d is not None else None
        last = str(last_d) if last_d is not None else None
        size = _size_mb(entry)

        tr, syms, ns, corrupt = _sample_parquet(entry, max_samples=max_samples)
        est_rows = int(tr / ns * n_parts) if ns > 0 and n_parts > 0 else 0

        tables[tname] = {
            "dates": n_parts,
            "size_mb": size,
            "first_date": first,
            "last_date": last,
            "est_rows": est_rows,
            "est_symbols": len(syms),
            "corrupt_files": corrupt,
        }
    return tables


def scan_factors() -> dict[str, dict]:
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
            total_files += len([p for p in dd.glob("*.parquet") if not is_internal_or_backup(p)])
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
            "parquet": len([p for p in sub.glob("*.parquet") if not is_internal_or_backup(p)]),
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


def scan_other() -> dict[str, Any]:
    details: dict[str, float] = {}
    total_mb = 0.0
    if not DATA_CACHE_DIR.exists():
        return {"total_mb": 0.0, "details": details}
    known = _KNOWN_DIRS | {get_market_data_dir()}
    for d in sorted(DATA_CACHE_DIR.iterdir()):
        if not d.is_dir():
            continue
        if d in known:
            continue
        mb = _size_mb(d)
        details[d.name] = mb
        total_mb += mb
    return {"total_mb": round(total_mb, 1), "details": details}


def _classify_health(info: dict, *, layer: str = "daily") -> str:
    if info.get("corrupt_files", 0) > 0:
        return "corrupt"
    d = info.get("dates", 0)
    if d == 0:
        return "empty"
    if d == 1 and layer not in ("macro", "meta"):
        return "sparse"
    return "ok"


def build_inventory(root: Path | None = None) -> dict[str, Any]:
    market_root = get_market_data_dir(root)

    daily = scan_partitioned(market_root / "daily", layer="daily")
    event = scan_partitioned(market_root / "event", layer="event")
    quarterly = scan_partitioned(market_root / "quarterly", layer="quarterly")
    macro = scan_partitioned(market_root / "macro", layer="macro")
    meta = scan_partitioned(market_root / "meta", layer="meta")
    factors = scan_factors()
    repurchase = scan_repurchase()
    ai_gen = scan_ai_gen()
    other = scan_other()

    all_market: dict[str, dict] = {}
    for layer_name, layer_dict in (
        ("daily", daily),
        ("event", event),
        ("quarterly", quarterly),
        ("macro", macro),
        ("meta", meta),
    ):
        for tname, info in layer_dict.items():
            info["layer"] = layer_name
            all_market[tname] = info

    totals = {
        "daily": {"tables": len(daily), "files": sum(t["dates"] for t in daily.values()), "size_mb": round(sum(t["size_mb"] for t in daily.values()), 1)},
        "event": {"tables": len(event), "files": sum(t["dates"] for t in event.values()), "size_mb": round(sum(t["size_mb"] for t in event.values()), 1)},
        "quarterly": {"tables": len(quarterly), "files": sum(t["dates"] for t in quarterly.values()), "size_mb": round(sum(t["size_mb"] for t in quarterly.values()), 1)},
        "macro": {"tables": len(macro), "files": sum(t["dates"] for t in macro.values()), "size_mb": round(sum(t["size_mb"] for t in macro.values()), 1)},
        "meta": {"tables": len(meta), "files": sum(t["dates"] for t in meta.values()), "size_mb": round(sum(t["size_mb"] for t in meta.values()), 1)},
        "factors": {"years": len(factors), "files": sum(t["file_count"] for t in factors.values()), "size_mb": round(sum(t["size_mb"] for t in factors.values()), 1)},
        "repurchase": {"categories": len(repurchase), "files": sum(t["files"] for t in repurchase.values()), "size_mb": round(sum(t["size_mb"] for t in repurchase.values()), 1)},
        "ai_gen": {"dirs": ai_gen["total_dirs"], "files": ai_gen["file_count"]},
        "other": {"dirs": len(other["details"]), "size_mb": other["total_mb"], "details": other["details"]},
    }

    grand = sum(v["size_mb"] for v in totals.values() if isinstance(v, dict) and "size_mb" in v)
    totals["grand_total_mb"] = round(grand, 1)

    anomalies: list[dict] = []
    for tname, info in all_market.items():
        layer_name = info["layer"]
        h = _classify_health(info, layer=layer_name)
        if h != "ok":
            sev = "high" if h in ("empty", "corrupt") else "medium"
            detail = (
                f"corrupt ({info.get('corrupt_files', 0)} files)"
                if h == "corrupt"
                else f"{h} ({info['dates']} partitions)"
            )
            anomalies.append({"table": tname, "layer": layer_name, "issue": detail, "severity": sev})

    from qdata.data_quality.freshness import FORWARD_LOOKING_TABLES

    for tname, info in all_market.items():
        layer_name = info.get("layer", "daily")
        if layer_name not in _DAYS_SINCE_CUTOFFS:
            continue
        ds = _days_since(info.get("last_date"))
        if ds is None:
            continue
        if ds < 0:
            if tname not in FORWARD_LOOKING_TABLES:
                anomalies.append({
                    "table": tname,
                    "layer": layer_name,
                    "issue": f"future_date ({info['last_date']})",
                    "severity": "medium",
                })
            continue
        cutoff = _DAYS_SINCE_CUTOFFS[layer_name]
        if ds > cutoff and tname not in FORWARD_LOOKING_TABLES:
            anomalies.append({
                "table": tname,
                "layer": layer_name,
                "issue": f"stale ({ds}d since {info['last_date']})",
                "severity": "low",
            })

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
        "macro": macro,
        "meta": meta,
        "factors": factors,
        "repurchase": repurchase,
        "ai_gen": ai_gen,
        "totals": totals,
        "anomalies": sorted(anomalies, key=lambda x: {"high": 0, "medium": 1, "low": 2}.get(x["severity"], 3)),
    }


def _fmt_size_mb(mb: float) -> str:
    return f"{mb:.0f}" if mb >= 1 else "<1"


def to_markdown(inv: dict) -> str:
    now = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M")
    lines: list[str] = []
    p = lines.append

    p("# Data Cache Inventory & Health")
    p("")
    p(f"生成时间: {now}")
    p("")
    p("---")
    p("")

    p("## 概览\n")
    t = inv["totals"]
    p("| 类别 | 数量 | 大小 |")
    p("|------|------|------|")
    p(f"| Market Data Daily | {t['daily']['tables']} 表 ~{t['daily']['files']}+ 文件 | ~{t['daily']['size_mb']:.0f}MB |")
    p(f"| Market Data Event | {t['event']['tables']} 表 ~{t['event']['files']}+ 文件 | ~{t['event']['size_mb']:.0f}MB |")
    p(f"| Market Data Quarterly | {t['quarterly']['tables']} 表 ~{t['quarterly']['files']}+ 文件 | ~{t['quarterly']['size_mb']:.0f}MB |")
    if "macro" in t:
        p(f"| Market Data Macro | {t['macro']['tables']} 表 ~{t['macro']['files']}+ 文件 | ~{t['macro']['size_mb']:.0f}MB |")
    if "meta" in t:
        p(f"| Market Data Meta | {t['meta']['tables']} 表 ~{t['meta']['files']}+ 文件 | ~{t['meta']['size_mb']:.0f}MB |")
    p(f"| Factors | {t['factors']['years']} 年 {t['factors']['files']}+ 文件 | ~{t['factors']['size_mb']:.0f}MB |")
    p(f"| Repurchase | {t['repurchase']['categories']} 类 {t['repurchase']['files']}+ 文件 | ~{t['repurchase']['size_mb']:.0f}MB |")
    p(f"| AI Gen | {t['ai_gen']['dirs']} 目录 {t['ai_gen']['files']} 文件 | — |")
    p(f"| Other | {t['other']['dirs']} 目录 | ~{t['other']['size_mb']:.0f}MB |")
    p("")
    p(f"**缓存总量**: ~{t['grand_total_mb']:.0f}MB (~{t['grand_total_mb']/1024:.1f}GB)\n")
    p("---\n")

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

    p("## 最大表 Top 10\n")
    combined = {}
    for layer in LAKE_LAYERS:
        for tname, info in inv.get(layer, {}).items():
            combined[tname] = {**info, "layer": layer}
    top10 = sorted(combined.items(), key=lambda x: x[1]["size_mb"], reverse=True)[:10]
    p("| 排名 | 表名 | 层 | 大小(MB) | 分片数 |")
    p("|------|------|-----|----------|--------|")
    for i, (tname, info) in enumerate(top10, 1):
        p(f"| {i} | {tname} | {info['layer']} | {info['size_mb']:.0f} | {info['dates']} |")
    p("")

    for layer_label, layer_key in [
        ("Daily", "daily"),
        ("Event", "event"),
        ("Quarterly", "quarterly"),
        ("Macro", "macro"),
        ("Meta", "meta"),
    ]:
        tables = inv.get(layer_key, {})
        if not tables:
            continue
        date_label = "分片/日期数" if layer_key != "quarterly" else "分片/季度数"
        p(f"## {layer_label} 层 ({len(tables)} 表)\n")
        p(f"| 表名 | {date_label} | 大小(MB) | 最新日期 | 滞后天数 |")
        p("|------|--------|----------|----------|----------|")
        for tname in sorted(tables, key=lambda x: tables[x]["size_mb"], reverse=True):
            info = tables[tname]
            ds = _days_since(info.get("last_date"))
            ds_str = f"{ds}d" if ds is not None else "-"
            p(f"| {tname} | {info['dates']} | {_fmt_size_mb(info['size_mb'])} | {info['last_date'] or '-'} | {ds_str} |")
        p("")

    p("## Factors 层\n")
    p("| 年份 | 交易日 | 文件数 | 大小(MB) |")
    p("|------|--------|--------|----------|")
    for yr in sorted(inv["factors"]):
        info = inv["factors"][yr]
        p(f"| {yr} | {info['date_count']} | {info['file_count']} | {info['size_mb']:.0f} |")
    p("")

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
    rows = []
    for layer in LAKE_LAYERS:
        for tname, info in inv.get(layer, {}).items():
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


def run_inventory(output_format: str = "md") -> str:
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
