"""Provider registration and the declared binding set.

A binding declares *identity*: which endpoint, behind which upstream, supplies
which dataset in which role.  Registering a binding does not make a provider
available -- that is :class:`ProviderRegistry`'s job -- so a dataset with a
declared but unimplemented source reports ``UNSUPPORTED`` instead of failing
somewhere deep inside a fetch.
"""

from __future__ import annotations

from collections.abc import Callable, Iterable
from typing import Any

from .spi import Provider, ProviderBinding, ProviderRequest, ProviderResponse

# AKShare is an SDK brand, not an upstream.  Where the real upstream is known it
# is named, so provenance does not claim a source that never served the bytes.
_CORE_BINDINGS: tuple[dict[str, Any], ...] = (
    {
        "dataset": "stock_daily",
        "source_id": "tushare.daily",
        "provider_family": "tushare",
        "upstream": "tushare",
        "endpoint": "daily",
        "role": "authoritative",
        "priority": 10,
    },
    {
        "dataset": "stock_daily",
        "source_id": "akshare.eastmoney.stock_zh_a_hist",
        "provider_family": "akshare",
        "upstream": "eastmoney",
        "endpoint": "stock_zh_a_hist",
        "role": "supplement",
        "priority": 20,
    },
    {
        "dataset": "stock_valuation",
        "source_id": "tushare.daily_basic",
        "provider_family": "tushare",
        "upstream": "tushare",
        "endpoint": "daily_basic",
        "role": "authoritative",
        "priority": 10,
    },
    {
        "dataset": "adj_factor",
        "source_id": "tushare.adj_factor",
        "provider_family": "tushare",
        "upstream": "tushare",
        "endpoint": "adj_factor",
        "role": "authoritative",
        "priority": 10,
    },
    {
        "dataset": "financial_income",
        "source_id": "tushare.income",
        "provider_family": "tushare",
        "upstream": "tushare",
        "endpoint": "income_vip",
        "role": "authoritative",
        "priority": 10,
    },
    {
        "dataset": "financial_balance",
        "source_id": "tushare.balancesheet",
        "provider_family": "tushare",
        "upstream": "tushare",
        "endpoint": "balancesheet_vip",
        "role": "authoritative",
        "priority": 10,
    },
    {
        "dataset": "financial_cashflow",
        "source_id": "tushare.cashflow",
        "provider_family": "tushare",
        "upstream": "tushare",
        "endpoint": "cashflow_vip",
        "role": "authoritative",
        "priority": 10,
    },
    {
        "dataset": "trading_calendar",
        "source_id": "tushare.trade_cal",
        "provider_family": "tushare",
        "upstream": "tushare",
        "endpoint": "trade_cal",
        "role": "authoritative",
        "priority": 10,
    },
    {
        "dataset": "trading_calendar",
        "source_id": "akshare.sse.tool_trade_date_hist_sina",
        "provider_family": "akshare",
        "upstream": "sina",
        "endpoint": "tool_trade_date_hist_sina",
        "role": "verification",
        "priority": 30,
    },
    {
        "dataset": "stock_daily",
        "source_id": "tencent.quote.stock_daily",
        "provider_family": "tencent",
        "upstream": "tencent",
        "endpoint": "ifzq_kline",
        "role": "supplement",
        "priority": 25,
    },
    {
        "dataset": "stock_valuation",
        "source_id": "tencent.quote.stock_valuation",
        "provider_family": "tencent",
        "upstream": "tencent",
        "endpoint": "qt_gtimg",
        "role": "supplement",
        "priority": 25,
    },
    {
        "dataset": "stock_daily",
        "source_id": "sina.quote.stock_daily",
        "provider_family": "sina",
        "upstream": "sina",
        "endpoint": "CN_MarketData.getKLineData",
        "role": "emergency",
        "priority": 40,
    },
    {
        "dataset": "financial_income",
        "source_id": "eastmoney.f10.financial_income",
        "provider_family": "eastmoney",
        "upstream": "eastmoney",
        "endpoint": "RPT_F10_FINANCE_GINCOME",
        "role": "supplement",
        "priority": 20,
    },
    {
        "dataset": "financial_balance",
        "source_id": "eastmoney.f10.financial_balance",
        "provider_family": "eastmoney",
        "upstream": "eastmoney",
        "endpoint": "RPT_F10_FINANCE_GBALANCE",
        "role": "supplement",
        "priority": 20,
    },
    {
        "dataset": "financial_cashflow",
        "source_id": "eastmoney.f10.financial_cashflow",
        "provider_family": "eastmoney",
        "upstream": "eastmoney",
        "endpoint": "RPT_F10_FINANCE_GCASHFLOW",
        "role": "supplement",
        "priority": 20,
    },
    {
        "dataset": "financial_income",
        "source_id": "sina.f10.financial_income",
        "provider_family": "sina",
        "upstream": "sina",
        "endpoint": "vDOWN_ProfitStatement",
        "role": "supplement",
        "priority": 30,
    },
    {
        "dataset": "financial_balance",
        "source_id": "sina.f10.financial_balance",
        "provider_family": "sina",
        "upstream": "sina",
        "endpoint": "vDOWN_BalanceSheet",
        "role": "supplement",
        "priority": 30,
    },
    {
        "dataset": "financial_cashflow",
        "source_id": "sina.f10.financial_cashflow",
        "provider_family": "sina",
        "upstream": "sina",
        "endpoint": "vDOWN_CashFlow",
        "role": "supplement",
        "priority": 30,
    },
    # ETF / Index / Macro / Orthogonal bindings
    {
        "dataset": "etf_hist",
        "source_id": "tencent.quote.etf_hist",
        "provider_family": "tencent",
        "upstream": "tencent",
        "endpoint": "ifzq_kline",
        "role": "authoritative",
        "priority": 15,
    },
    {
        "dataset": "etf_hist",
        "source_id": "eastmoney.kline.etf_hist",
        "provider_family": "eastmoney",
        "upstream": "eastmoney",
        "endpoint": "push2his_kline",
        "role": "supplement",
        "priority": 25,
    },
    {
        "dataset": "index_daily",
        "source_id": "tencent.quote.index_daily",
        "provider_family": "tencent",
        "upstream": "tencent",
        "endpoint": "ifzq_kline",
        "role": "supplement",
        "priority": 25,
    },
    {
        "dataset": "index_daily",
        "source_id": "eastmoney.kline.index_daily",
        "provider_family": "eastmoney",
        "upstream": "eastmoney",
        "endpoint": "push2his_kline",
        "role": "supplement",
        "priority": 30,
    },
    {
        "dataset": "fund_nav",
        "source_id": "eastmoney.fund.fund_nav",
        "provider_family": "eastmoney",
        "upstream": "eastmoney",
        "endpoint": "f10_lsjz",
        "role": "authoritative",
        "priority": 15,
    },
    {
        "dataset": "bond_yield",
        "source_id": "akshare.chinabond.bond_yield",
        "provider_family": "akshare",
        "upstream": "chinabond",
        "endpoint": "bond_zh_us_rate",
        "role": "authoritative",
        "priority": 15,
    },
    {
        "dataset": "bond_yield",
        "source_id": "tushare.us_tycr.bond_yield",
        "provider_family": "tushare",
        "upstream": "tushare",
        "endpoint": "us_tycr",
        "role": "supplement",
        "priority": 20,
    },
    {
        "dataset": "index_valuation",
        "source_id": "akshare.legulegu.index_valuation",
        "provider_family": "akshare",
        "upstream": "legulegu",
        "endpoint": "stock_index_pe_lg",
        "role": "authoritative",
        "priority": 15,
    },
    {
        "dataset": "index_valuation",
        "source_id": "tushare.index_dailybasic.index_valuation",
        "provider_family": "tushare",
        "upstream": "tushare",
        "endpoint": "index_dailybasic",
        "role": "supplement",
        "priority": 20,
    },
    {
        "dataset": "currency_exchange_rate",
        "source_id": "akshare.safe.currency_exchange_rate",
        "provider_family": "akshare",
        "upstream": "safe",
        "endpoint": "currency_boc_safe",
        "role": "authoritative",
        "priority": 15,
    },
    {
        "dataset": "currency_exchange_rate",
        "source_id": "tushare.fx_daily.currency_exchange_rate",
        "provider_family": "tushare",
        "upstream": "tushare",
        "endpoint": "fx_daily",
        "role": "supplement",
        "priority": 20,
    },
    {
        "dataset": "currency_exchange_rate",
        "source_id": "fred.csv.currency_exchange_rate",
        "provider_family": "fred",
        "upstream": "fred",
        "endpoint": "DEXCHUS",
        "role": "supplement",
        "priority": 25,
    },
    {
        "dataset": "etf_share_flow",
        "source_id": "tushare.fund_share.etf_share_flow",
        "provider_family": "tushare",
        "upstream": "tushare",
        "endpoint": "fund_share",
        "role": "authoritative",
        "priority": 10,
    },
    {
        "dataset": "etf_nav_premium",
        "source_id": "tushare.fund_nav.etf_nav_premium",
        "provider_family": "tushare",
        "upstream": "tushare",
        "endpoint": "fund_nav",
        "role": "authoritative",
        "priority": 10,
    },
    {
        "dataset": "etf_option_iv_surface",
        "source_id": "tushare.opt_daily.etf_option_iv_surface",
        "provider_family": "tushare",
        "upstream": "tushare",
        "endpoint": "opt_daily",
        "role": "authoritative",
        "priority": 10,
    },
    # Native TusharePro cross-section / reference / indicator bindings
    {
        "dataset": "stk_limit_price",
        "source_id": "tushare.stk_limit",
        "provider_family": "tushare",
        "upstream": "tushare",
        "endpoint": "stk_limit",
        "role": "authoritative",
        "priority": 10,
    },
    {
        "dataset": "money_flow",
        "source_id": "tushare.moneyflow",
        "provider_family": "tushare",
        "upstream": "tushare",
        "endpoint": "moneyflow",
        "role": "authoritative",
        "priority": 10,
    },
    {
        "dataset": "etf_hist",
        "source_id": "tushare.fund_daily",
        "provider_family": "tushare",
        "upstream": "tushare",
        "endpoint": "fund_daily",
        "role": "authoritative",
        "priority": 10,
    },
    {
        "dataset": "index_daily",
        "source_id": "tushare.index_daily",
        "provider_family": "tushare",
        "upstream": "tushare",
        "endpoint": "index_daily",
        "role": "authoritative",
        "priority": 10,
    },
    {
        "dataset": "margin_trading",
        "source_id": "tushare.margin_detail",
        "provider_family": "tushare",
        "upstream": "tushare",
        "endpoint": "margin_detail",
        "role": "authoritative",
        "priority": 10,
    },
    {
        "dataset": "dragon_tiger",
        "source_id": "tushare.top_list",
        "provider_family": "tushare",
        "upstream": "tushare",
        "endpoint": "top_list",
        "role": "authoritative",
        "priority": 10,
    },
    {
        "dataset": "block_trade",
        "source_id": "tushare.block_trade",
        "provider_family": "tushare",
        "upstream": "tushare",
        "endpoint": "block_trade",
        "role": "authoritative",
        "priority": 10,
    },
    {
        "dataset": "north_money",
        "source_id": "tushare.moneyflow_hsgt",
        "provider_family": "tushare",
        "upstream": "tushare",
        "endpoint": "moneyflow_hsgt",
        "role": "authoritative",
        "priority": 10,
    },
    {
        "dataset": "stock_info",
        "source_id": "tushare.stock_basic",
        "provider_family": "tushare",
        "upstream": "tushare",
        "endpoint": "stock_basic",
        "role": "authoritative",
        "priority": 10,
    },
    {
        "dataset": "fina_indicator",
        "source_id": "tushare.fina_indicator",
        "provider_family": "tushare",
        "upstream": "tushare",
        "endpoint": "fina_indicator_vip",
        "role": "authoritative",
        "priority": 10,
    },
    {
        "dataset": "option_stats",
        "source_id": "akshare.option.option_stats",
        "provider_family": "akshare",
        "upstream": "sse",
        "endpoint": "option_daily_stats_sse",
        "role": "supplement",
        "priority": 20,
    },
)


def default_bindings() -> tuple[ProviderBinding, ...]:
    """Return declared native provider bindings without importing any SDK."""
    from qdata.contracts import DEFAULT_CONTRACTS

    by_key: dict[tuple[str, str], ProviderBinding] = {}
    for spec in _CORE_BINDINGS:
        spec_contract = DEFAULT_CONTRACTS.get_or_none(spec["dataset"])
        if spec_contract is None:
            continue
        binding = ProviderBinding(
            dataset=spec["dataset"],
            source_id=spec["source_id"],
            provider_family=spec["provider_family"],
            upstream=spec["upstream"],
            endpoint=spec["endpoint"],
            role=spec["role"],
            priority=spec["priority"],
            supported_fields=spec_contract.field_names,
            supported_markets=("CN",),
        )
        by_key[(spec["dataset"], spec["source_id"])] = binding
    return tuple(by_key[key] for key in sorted(by_key))


def legacy_bindings() -> tuple[ProviderBinding, ...]:
    """Compatibility alias returning :func:`default_bindings`."""
    return default_bindings()


class ProviderRegistry:
    """Maps a ``source_id`` onto something that can actually fetch it."""

    def __init__(self, providers: dict[str, Provider] | None = None):
        self._providers: dict[str, Provider] = dict(providers or {})
        self._factories: dict[str, Callable[[], Provider]] = {}

    def register(self, source_id: str, provider: Provider) -> None:
        self._providers[source_id] = provider

    def register_factory(self, source_id: str, factory: Callable[[], Provider]) -> None:
        """Defer construction so an SDK is imported only if the source is used."""
        self._factories[source_id] = factory

    def get(self, source_id: str) -> Provider | None:
        if source_id in self._providers:
            return self._providers[source_id]
        factory = self._factories.get(source_id)
        if factory is None:
            return None
        provider = factory()
        self._providers[source_id] = provider
        return provider

    def fetch(self, source_id: str, request: ProviderRequest) -> ProviderResponse:
        """Fetch with explicit provenance. get(source_id).fetch remains strict for raw ingestion."""
        from ._kline import ROUTES, fetch_prices

        provider = self.get(source_id)
        if provider is None:
            return ProviderResponse(error="Unregistered provider")
        if source_id in ROUTES:
            return fetch_prices(self, source_id, request)
        return provider.fetch(request)

    def available(self) -> tuple[str, ...]:
        return tuple(sorted(set(self._providers) | set(self._factories)))

    def register_all(self, providers: Iterable[tuple[str, Provider]]) -> None:
        for source_id, provider in providers:
            self.register(source_id, provider)

    def __contains__(self, source_id: object) -> bool:
        return isinstance(source_id, str) and self.get(source_id) is not None


def register_tushare_provider(
    registry: ProviderRegistry, **kwargs: Any
) -> tuple[ProviderBinding, ...]:
    """Register the native Tushare Pro provider (SDK remains lazily imported on fetch)."""
    from .tushare import TushareProvider

    prov = TushareProvider(**kwargs)
    registered: list[ProviderBinding] = []
    for b in prov.capabilities():
        registry.register(b.source_id, prov)
        registered.append(b)
    return tuple(registered)


def register_free_providers(registry: ProviderRegistry) -> tuple[ProviderBinding, ...]:
    """Register public sources without importing any optional SDK."""
    from ._kline import KlineCooldown
    from .akshare_market import AkShareMarketProvider
    from .eastmoney import EastMoneyF10Provider, EastMoneyMarketProvider
    from .macro import AKSHARE_FX_BINDING, FRED_FX_BINDING, MacroFreeProvider
    from .sina import SinaF10Provider
    from .tencent import TencentQuoteProvider

    cooldown = KlineCooldown()
    providers: tuple[Provider, ...] = (
        EastMoneyF10Provider(),
        EastMoneyMarketProvider(cooldown=cooldown),
        TencentQuoteProvider(),
        SinaF10Provider(),
        MacroFreeProvider(),
        AkShareMarketProvider(cooldown=cooldown),
    )
    registered: list[ProviderBinding] = []
    for prov in providers:
        for b in prov.capabilities():
            if b.source_id == FRED_FX_BINDING.source_id:
                registry.register(b.source_id, MacroFreeProvider(fx_source="fred"))
            elif b.source_id == AKSHARE_FX_BINDING.source_id:
                registry.register(b.source_id, MacroFreeProvider(fx_source="safe"))
            else:
                registry.register(b.source_id, prov)
            registered.append(b)
    from .akshare_option_stats import register_akshare_option_stats_provider

    registered.extend(register_akshare_option_stats_provider(registry))
    return tuple(registered)


def register_etf_macro_providers(
    registry: ProviderRegistry, *, tushare_token: str | None = None
) -> tuple[ProviderBinding, ...]:
    """Register all free ETF/Macro providers plus optional pure-HTTP Tushare ETF provider."""
    return register_free_providers(registry) + register_tushare_etf_provider(
        registry, tushare_token=tushare_token
    )


def register_tushare_etf_provider(
    registry: ProviderRegistry, *, tushare_token: str | None = None
) -> tuple[ProviderBinding, ...]:
    from .tushare_etf import TushareETFProvider

    registered = []
    ts_prov = TushareETFProvider(token=tushare_token)
    for b in ts_prov.capabilities():
        registry.register(b.source_id, ts_prov)
        registered.append(b)
    return tuple(registered)


__all__ = [
    "ProviderRegistry",
    "default_bindings",
    "legacy_bindings",
    "register_etf_macro_providers",
    "register_free_providers",
    "register_tushare_etf_provider",
    "register_tushare_provider",
]
