"""
Alpaca adapter configuration for NautilusTrader.
"""

from __future__ import annotations

from nautilus_trader.config import InstrumentProviderConfig
from nautilus_trader.config import LiveDataClientConfig
from nautilus_trader.config import LiveExecClientConfig


class AlpacaInstrumentProviderConfig(InstrumentProviderConfig, frozen=True):
    """
    Configuration for ``AlpacaInstrumentProvider``.

    Parameters
    ----------
    load_all : bool, default False
        If True, loads all tradable US equities from Alpaca on startup.
    """


class AlpacaDataClientConfig(LiveDataClientConfig, frozen=True):
    """
    Configuration for ``AlpacaLiveDataClient``.

    Parameters
    ----------
    api_key : str, optional
        Alpaca API key. Falls back to ALPACA_API_KEY env var.
    api_secret : str, optional
        Alpaca API secret. Falls back to ALPACA_API_SECRET env var.
    paper : bool, default True
        Whether to use paper trading endpoints.
    feed : str, default "iex"
        Data feed: "iex" (free) or "sip" (paid).
    symbols : tuple[str, ...], default ()
        Symbols to subscribe to on connect.
    subscribe_trades : bool, default True
        Subscribe to trade ticks.
    subscribe_quotes : bool, default True
        Subscribe to quote ticks.
    subscribe_bars : bool, default True
        Subscribe to minute bars.
    """

    instrument_provider: AlpacaInstrumentProviderConfig = AlpacaInstrumentProviderConfig()
    api_key: str | None = None
    api_secret: str | None = None
    paper: bool = True
    feed: str = "iex"
    symbols: tuple[str, ...] = ()
    subscribe_trades: bool = True
    subscribe_quotes: bool = True
    subscribe_bars: bool = True


class AlpacaExecClientConfig(LiveExecClientConfig, frozen=True):
    """
    Configuration for ``AlpacaLiveExecutionClient``.

    Parameters
    ----------
    api_key : str, optional
        Alpaca API key. Falls back to ALPACA_API_KEY env var.
    api_secret : str, optional
        Alpaca API secret. Falls back to ALPACA_API_SECRET env var.
    paper : bool, default True
        Whether to use paper trading endpoints.
    """

    instrument_provider: AlpacaInstrumentProviderConfig = AlpacaInstrumentProviderConfig()
    api_key: str | None = None
    api_secret: str | None = None
    paper: bool = True
