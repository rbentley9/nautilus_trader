"""
RareEdge Trading Node — NautilusTrader entry point.

Runs Momentum and Mean Reversion strategies with Alpaca as the execution venue.
All profits fund RareAngels rewards.

Usage:
    python -m rareedge.node
    STRATEGY_MODE=both python -m rareedge.node
"""

from __future__ import annotations

import os
import sys
from decimal import Decimal

_FORK_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if _FORK_ROOT not in sys.path:
    sys.path.append(_FORK_ROOT)

from nautilus_trader.adapters.alpaca import ALPACA
from nautilus_trader.adapters.alpaca.config import AlpacaDataClientConfig
from nautilus_trader.adapters.alpaca.config import AlpacaExecClientConfig
from nautilus_trader.adapters.alpaca.config import AlpacaInstrumentProviderConfig
from nautilus_trader.adapters.alpaca.factories import AlpacaLiveDataClientFactory
from nautilus_trader.adapters.alpaca.factories import AlpacaLiveExecClientFactory
from nautilus_trader.config import LiveExecEngineConfig
from nautilus_trader.config import LoggingConfig
from nautilus_trader.config import TradingNodeConfig
from nautilus_trader.live.node import TradingNode
from nautilus_trader.model.data import BarType
from nautilus_trader.model.identifiers import InstrumentId
from nautilus_trader.model.identifiers import TraderId

from rareedge.strategies.momentum import MomentumConfig
from rareedge.strategies.momentum import MomentumStrategy
from rareedge.strategies.mean_reversion import MeanReversionConfig
from rareedge.strategies.mean_reversion import MeanReversionStrategy


def build_node() -> TradingNode:
    """Build and configure the RareEdge TradingNode."""
    api_key = os.environ.get("ALPACA_API_KEY", "")
    api_secret = os.environ.get("ALPACA_API_SECRET", "")
    paper = os.environ.get("ALPACA_PAPER", "true").lower() == "true"
    strategy_mode = os.environ.get("STRATEGY_MODE", "both")

    if not api_key or not api_secret:
        print("ERROR: Set ALPACA_API_KEY and ALPACA_API_SECRET environment variables")
        sys.exit(1)

    mom_symbols = [s.strip() for s in os.environ.get("MOMENTUM_SYMBOLS", "SPY,QQQ,IWM").split(",")]
    mr_symbols = [s.strip() for s in os.environ.get("MR_SYMBOLS", "AAPL,MSFT,GOOGL,AMZN,META").split(",")]

    all_symbols: set[str] = set()
    if strategy_mode in ("momentum", "both"):
        all_symbols.update(mom_symbols)
    if strategy_mode in ("mean_reversion", "both"):
        all_symbols.update(mr_symbols)

    provider_config = AlpacaInstrumentProviderConfig(load_all=False)

    config = TradingNodeConfig(
        trader_id=TraderId("RAREEDGE-001"),
        logging=LoggingConfig(log_level="INFO"),
        exec_engine=LiveExecEngineConfig(
            reconciliation=True,
            reconciliation_lookback_mins=1440,
        ),
        data_clients={
            ALPACA: AlpacaDataClientConfig(
                api_key=api_key,
                api_secret=api_secret,
                paper=paper,
                feed="iex",
                symbols=tuple(sorted(all_symbols)),
                instrument_provider=provider_config,
            ),
        },
        exec_clients={
            ALPACA: AlpacaExecClientConfig(
                api_key=api_key,
                api_secret=api_secret,
                paper=paper,
                instrument_provider=provider_config,
            ),
        },
        timeout_connection=30.0,
        timeout_reconciliation=10.0,
    )

    node = TradingNode(config=config)
    node.add_data_client_factory(ALPACA, AlpacaLiveDataClientFactory)
    node.add_exec_client_factory(ALPACA, AlpacaLiveExecClientFactory)

    if strategy_mode in ("momentum", "both"):
        for sym in mom_symbols:
            instrument_id = InstrumentId.from_str(f"{sym}.ALPACA")
            bar_type = BarType.from_str(f"{sym}.ALPACA-1-MINUTE-LAST-EXTERNAL")
            cfg = MomentumConfig(
                instrument_id=instrument_id,
                bar_type=bar_type,
                trade_size=Decimal(os.environ.get("MOMENTUM_SIZE", "10")),
                fast_period=int(os.environ.get("MOMENTUM_FAST", "10")),
                slow_period=int(os.environ.get("MOMENTUM_SLOW", "30")),
                order_id_tag=f"MOM-{sym}",
            )
            node.trader.add_strategy(MomentumStrategy(cfg))

    if strategy_mode in ("mean_reversion", "both"):
        for sym in mr_symbols:
            instrument_id = InstrumentId.from_str(f"{sym}.ALPACA")
            bar_type = BarType.from_str(f"{sym}.ALPACA-1-MINUTE-LAST-EXTERNAL")
            cfg = MeanReversionConfig(
                instrument_id=instrument_id,
                bar_type=bar_type,
                trade_size=Decimal(os.environ.get("MR_SIZE", "5")),
                lookback_period=int(os.environ.get("MR_LOOKBACK", "20")),
                order_id_tag=f"MR-{sym}",
            )
            node.trader.add_strategy(MeanReversionStrategy(cfg))

    node.build()
    return node


def main():
    print("=" * 60)
    print("  RareEdge Trading Node (NautilusTrader Fork)")
    print("  Purpose: Funding RareAngels rewards")
    print("=" * 60)

    node = build_node()
    try:
        node.run()
    finally:
        node.dispose()


if __name__ == "__main__":
    main()
