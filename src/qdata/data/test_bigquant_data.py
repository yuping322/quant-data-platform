from __future__ import annotations

#!/usr/bin/env python
"""
BigQuant 数据获取测试脚本

测试 BigQuant CLI 和适配器是否正常工作。

Usage:
    # 设置 session 文件
    export ANALYSIS_BIGQUANT_SESSION_FILE=/path/to/session.json

    # 本地模式
    python test_bigquant_data.py --session-file /path/to/session.json
"""

import argparse
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent))


def test_cli():
    """测试 CLI 是否可用"""
    import subprocess

    try:
        result = subprocess.run(
            ["node", "--version"],
            check=False,
            capture_output=True,
            text=True,
            timeout=5,
        )
        print(f"✓ Node.js 可用: {result.stdout.strip()}")
        return True
    except Exception as e:
        print(f"✗ Node.js 不可用: {e}")
        return False


def test_adapter():
    """测试 BigQuantDataSource 适配器"""
    try:
        from bigquant_data_adapter import _get_cli_path, _run_cli

        cli_path = _get_cli_path()
        print(f"✓ CLI 路径: {cli_path}")

        # 测试调用
        result = _run_cli("get_industry_list", {"level": "sw_l1"})
        print(f"  get_industry_list: {result}")

        return True
    except Exception as e:
        print(f"✗ 适配器测试失败: {e}")
        return False


def test_get_stock_daily():
    """测试 get_stock_daily"""
    from bigquant_data_adapter import BigQuantDataSource

    ds = BigQuantDataSource()
    if not ds.is_available():
        print("✗ BigQuant 数据源不可用")
        return False

    print("\n测试 get_stock_daily...")
    try:
        df = ds.get_stock_daily("000001.XSHE", count=5)
        print(f"✓ 返回 {len(df)} 行数据")
        print(df.head())
        return True
    except Exception as e:
        print(f"✗ get_stock_daily 失败: {e}")
        return False


def test_get_trading_calendar():
    """测试 get_trading_calendar"""
    from bigquant_data_adapter import BigQuantDataSource

    ds = BigQuantDataSource()
    if not ds.is_available():
        print("✗ BigQuant 数据源不可用")
        return False

    print("\n测试 get_trading_calendar...")
    try:
        cal = ds.get_trading_calendar(count=10)
        print(f"✓ 返回 {len(cal)} 个交易日")
        print(cal[:5].tolist())
        return True
    except Exception as e:
        print(f"✗ get_trading_calendar 失败: {e}")
        return False


def main():
    parser = argparse.ArgumentParser(description="BigQuant 数据获取测试")
    parser.add_argument("--session-file", type=str, help="Session 文件路径")
    args = parser.parse_args()

    if args.session_file:
        import os

        os.environ["ANALYSIS_BIGQUANT_SESSION_FILE"] = args.session_file

    print("=" * 60)
    print("BigQuant 数据获取测试")
    print("=" * 60)

    # 检查 Node.js
    cli_ok = test_cli()

    # 检查适配器
    adapter_ok = test_adapter() if cli_ok else False

    # 测试具体接口
    daily_ok = test_get_stock_daily() if adapter_ok else False
    calendar_ok = test_get_trading_calendar() if adapter_ok else False

    print("\n" + "=" * 60)
    print("测试结果汇总")
    print("=" * 60)
    print(f"  Node.js CLI: {'✓' if cli_ok else '✗'}")
    print(f"  适配器: {'✓' if adapter_ok else '✗'}")
    print(f"  get_stock_daily: {'✓' if daily_ok else '✗'}")
    print(f"  get_trading_calendar: {'✓' if calendar_ok else '✗'}")

    success = cli_ok and adapter_ok and daily_ok
    return 0 if success else 1


if __name__ == "__main__":
    sys.exit(main())
