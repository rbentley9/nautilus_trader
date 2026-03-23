"""
Alpaca LiveMarketDataClient for NautilusTrader.

Streams real-time trades, quotes, and bars via Alpaca's WebSocket
and publishes them through NautilusTrader's message bus.
"""

from __future__ import annotations

import asyncio
from datetime import datetime
from datetime import timezone

from alpaca.data.enums import DataFeed
from alpaca.data.historical import StockHistoricalDataClient
from alpaca.data.live import StockDataStream
from alpaca.data.requests import StockBarsRequest
from alpaca.data.requests import StockLatestBarRequest
from alpaca.data.timeframe import TimeFrame

from nautilus_trader.adapters.alpaca.common import ALPACA_VENUE
from nautilus_trader.adapters.alpaca.config import AlpacaDataClientConfig
from nautilus_trader.cache.cache import Cache
from nautilus_trader.common.component import LiveClock
from nautilus_trader.common.component import MessageBus
from nautilus_trader.common.enums import LogColor
from nautilus_trader.core.uuid import UUID4
from nautilus_trader.live.data_client import LiveMarketDataClient
from nautilus_trader.model.data import Bar
from nautilus_trader.model.data import BarType
from nautilus_trader.model.data import QuoteTick
from nautilus_trader.model.data import TradeTick
from nautilus_trader.model.identifiers import ClientId
from nautilus_trader.model.identifiers import InstrumentId
from nautilus_trader.model.identifiers import Venue
from nautilus_trader.model.objects import Price
from nautilus_trader.model.objects import Quantity

BAR_TYPE_CACHE: dict[str, BarType] = {}


class AlpacaLiveDataClient(LiveMarketDataClient):
    """
    NautilusTrader market data client for Alpaca.

    Provides real-time trade, quote, and bar streaming via WebSocket,
    plus historical data via REST.
    """

    def __init__(
        self,
        loop: asyncio.AbstractEventLoop,
        client_id: ClientId,
        venue: Venue,
        instrument_provider,
        msgbus: MessageBus,
        cache: Cache,
        clock: LiveClock,
        config: AlpacaDataClientConfig,
    ):
        super().__init__(
            loop=loop,
            client_id=client_id,
            venue=venue,
            instrument_provider=instrument_provider,
            msgbus=msgbus,
            cache=cache,
            clock=clock,
        )
        self._config = config
        self._feed = DataFeed.IEX if config.feed == "iex" else DataFeed.SIP
        self._stream: StockDataStream | None = None
        self._historical = StockHistoricalDataClient(
            api_key=config.api_key,
            secret_key=config.api_secret,
        )
        self._stream_task: asyncio.Task | None = None

    async def _connect(self) -> None:
        self._stream = StockDataStream(
            api_key=self._config.api_key,
            secret_key=self._config.api_secret,
            feed=self._feed,
        )

        symbols = self._config.symbols
        if not symbols:
            self._log.warning("No symbols configured for data subscription")
            return

        if self._config.subscribe_trades:
            self._stream.subscribe_trades(self._handle_trade, *symbols)
        if self._config.subscribe_quotes:
            self._stream.subscribe_quotes(self._handle_quote, *symbols)
        if self._config.subscribe_bars:
            self._stream.subscribe_bars(self._handle_bar, *symbols)

        self._stream_task = self._loop.create_task(
            self._run_stream(),
            name="alpaca-data-stream",
        )
        self._log.info(
            f"Connected | Subscribed to {symbols} via {self._config.feed.upper()}",
            LogColor.GREEN,
        )

    async def _run_stream(self) -> None:
        try:
            await self._stream._run_forever()
        except asyncio.CancelledError:
            pass
        except Exception as e:
            self._log.error(f"Data stream error: {e}")

    async def _disconnect(self) -> None:
        if self._stream_task and not self._stream_task.done():
            self._stream_task.cancel()
            try:
                await self._stream_task
            except asyncio.CancelledError:
                pass
        if self._stream:
            try:
                await self._stream.stop()
            except Exception:
                pass
        self._log.info("Disconnected from Alpaca data", LogColor.BLUE)

    # -- Stream handlers ---

    async def _handle_trade(self, data) -> None:
        try:
            instrument_id = InstrumentId.from_str(
                f"{data.symbol}.{ALPACA_VENUE.value}"
            )
            tick = TradeTick.from_raw(
                instrument_id=instrument_id,
                price_raw=int(float(data.price) * 1e9),
                price_prec=2,
                size_raw=int(float(data.size) * 1e9),
                size_prec=0,
                aggressor_side=0,
                trade_id=str(data.id) if hasattr(data, "id") else "",
                ts_event=self._clock.timestamp_ns(),
                ts_init=self._clock.timestamp_ns(),
            )
            self._handle_data(tick)
        except Exception as e:
            self._log.error(f"Trade handler error: {e}")

    async def _handle_quote(self, data) -> None:
        try:
            instrument_id = InstrumentId.from_str(
                f"{data.symbol}.{ALPACA_VENUE.value}"
            )
            tick = QuoteTick.from_raw(
                instrument_id=instrument_id,
                bid_price_raw=int(float(data.bid_price) * 1e9),
                ask_price_raw=int(float(data.ask_price) * 1e9),
                bid_price_prec=2,
                ask_price_prec=2,
                bid_size_raw=int(float(data.bid_size) * 1e9),
                ask_size_raw=int(float(data.ask_size) * 1e9),
                bid_size_prec=0,
                ask_size_prec=0,
                ts_event=self._clock.timestamp_ns(),
                ts_init=self._clock.timestamp_ns(),
            )
            self._handle_data(tick)
        except Exception as e:
            self._log.error(f"Quote handler error: {e}")

    async def _handle_bar(self, data) -> None:
        try:
            symbol = data.symbol
            bar_type_key = f"{symbol}.ALPACA-1-MINUTE-LAST-EXTERNAL"
            if bar_type_key not in BAR_TYPE_CACHE:
                BAR_TYPE_CACHE[bar_type_key] = BarType.from_str(bar_type_key)
            bar_type = BAR_TYPE_CACHE[bar_type_key]

            ts = data.timestamp
            if ts.tzinfo is None:
                ts = ts.replace(tzinfo=timezone.utc)
            ts_ns = int(ts.timestamp() * 1e9)

            bar = Bar(
                bar_type=bar_type,
                open=Price.from_str(f"{float(data.open):.2f}"),
                high=Price.from_str(f"{float(data.high):.2f}"),
                low=Price.from_str(f"{float(data.low):.2f}"),
                close=Price.from_str(f"{float(data.close):.2f}"),
                volume=Quantity.from_str(f"{int(data.volume)}"),
                ts_event=ts_ns,
                ts_init=self._clock.timestamp_ns(),
            )
            self._handle_data(bar)
        except Exception as e:
            self._log.error(f"Bar handler error: {e}")

    # -- Subscription stubs (managed via config on connect) ---

    async def _subscribe_trade_ticks(self, command) -> None:
        pass

    async def _subscribe_quote_ticks(self, command) -> None:
        pass

    async def _subscribe_bars(self, command) -> None:
        pass

    async def _subscribe_instrument(self, command) -> None:
        pass

    async def _subscribe_instruments(self, command) -> None:
        pass

    async def _subscribe_order_book_deltas(self, command) -> None:
        self._log.warning("Order book deltas not supported by Alpaca")

    async def _subscribe_order_book_depth(self, command) -> None:
        self._log.warning("Order book depth not supported by Alpaca")

    async def _unsubscribe_trade_ticks(self, command) -> None:
        pass

    async def _unsubscribe_quote_ticks(self, command) -> None:
        pass

    async def _unsubscribe_bars(self, command) -> None:
        pass

    # -- Historical data access ---

    def get_latest_bars(self, symbols: list[str]) -> dict:
        request = StockLatestBarRequest(symbol_or_symbols=symbols, feed=self._feed)
        return self._historical.get_stock_latest_bar(request)

    def get_historical_bars(
        self,
        symbols: list[str],
        timeframe: TimeFrame = TimeFrame.Day,
        start: datetime | None = None,
        end: datetime | None = None,
        limit: int | None = None,
    ) -> dict:
        request = StockBarsRequest(
            symbol_or_symbols=symbols,
            timeframe=timeframe,
            start=start,
            end=end,
            limit=limit,
            feed=self._feed,
        )
        return self._historical.get_stock_bars(request)
