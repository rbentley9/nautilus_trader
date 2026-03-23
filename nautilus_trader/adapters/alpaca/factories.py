"""
Factory classes for the Alpaca adapter.

Used by TradingNode to create data and execution client instances.
"""

from __future__ import annotations

import asyncio
import os

from alpaca.trading.client import TradingClient

from nautilus_trader.adapters.alpaca.common import ALPACA_VENUE
from nautilus_trader.adapters.alpaca.config import AlpacaDataClientConfig
from nautilus_trader.adapters.alpaca.config import AlpacaExecClientConfig
from nautilus_trader.adapters.alpaca.data import AlpacaLiveDataClient
from nautilus_trader.adapters.alpaca.execution import AlpacaLiveExecutionClient
from nautilus_trader.adapters.alpaca.providers import AlpacaInstrumentProvider
from nautilus_trader.cache.cache import Cache
from nautilus_trader.common.component import LiveClock
from nautilus_trader.common.component import MessageBus
from nautilus_trader.live.factories import LiveDataClientFactory
from nautilus_trader.live.factories import LiveExecClientFactory
from nautilus_trader.model.identifiers import ClientId


def _resolve_credentials(config) -> tuple[str, str]:
    api_key = config.api_key or os.environ.get("ALPACA_API_KEY", "")
    api_secret = config.api_secret or os.environ.get("ALPACA_API_SECRET", "")
    if not api_key or not api_secret:
        raise ValueError(
            "Alpaca API credentials required. Set ALPACA_API_KEY / "
            "ALPACA_API_SECRET env vars or pass in config."
        )
    return api_key, api_secret


class AlpacaLiveDataClientFactory(LiveDataClientFactory):
    """Creates AlpacaLiveDataClient instances for TradingNode."""

    @staticmethod
    def create(  # type: ignore
        loop: asyncio.AbstractEventLoop,
        name: str,
        config: AlpacaDataClientConfig,
        msgbus: MessageBus,
        cache: Cache,
        clock: LiveClock,
    ) -> AlpacaLiveDataClient:
        api_key, api_secret = _resolve_credentials(config)
        trading_client = TradingClient(api_key, api_secret, paper=config.paper)

        provider = AlpacaInstrumentProvider(
            client=trading_client,
            config=config.instrument_provider,
        )

        if config.symbols:
            provider.load_symbols(list(config.symbols))

        return AlpacaLiveDataClient(
            loop=loop,
            client_id=ClientId(name),
            venue=ALPACA_VENUE,
            instrument_provider=provider,
            msgbus=msgbus,
            cache=cache,
            clock=clock,
            config=config,
        )


class AlpacaLiveExecClientFactory(LiveExecClientFactory):
    """Creates AlpacaLiveExecutionClient instances for TradingNode."""

    @staticmethod
    def create(  # type: ignore
        loop: asyncio.AbstractEventLoop,
        name: str,
        config: AlpacaExecClientConfig,
        msgbus: MessageBus,
        cache: Cache,
        clock: LiveClock,
    ) -> AlpacaLiveExecutionClient:
        api_key, api_secret = _resolve_credentials(config)
        trading_client = TradingClient(api_key, api_secret, paper=config.paper)

        provider = AlpacaInstrumentProvider(
            client=trading_client,
            config=config.instrument_provider,
        )

        return AlpacaLiveExecutionClient(
            loop=loop,
            client_id=ClientId(name),
            venue=ALPACA_VENUE,
            instrument_provider=provider,
            msgbus=msgbus,
            cache=cache,
            clock=clock,
            config=config,
        )
