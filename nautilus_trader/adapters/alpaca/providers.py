"""
Alpaca InstrumentProvider for NautilusTrader.

Loads Equity instrument definitions from Alpaca's asset API.
"""

from __future__ import annotations

import asyncio
import logging

from alpaca.trading.client import TradingClient
from alpaca.trading.enums import AssetClass
from alpaca.trading.enums import AssetStatus
from alpaca.trading.requests import GetAssetsRequest

from nautilus_trader.adapters.alpaca.common import ALPACA_VENUE
from nautilus_trader.common.providers import InstrumentProvider
from nautilus_trader.model.currencies import USD
from nautilus_trader.model.identifiers import InstrumentId
from nautilus_trader.model.identifiers import Symbol
from nautilus_trader.model.instruments import Equity
from nautilus_trader.model.objects import Price
from nautilus_trader.model.objects import Quantity

log = logging.getLogger(__name__)

_DEFAULT_PRICE_INCREMENT = Price.from_str("0.01")
_FRACTIONAL_SIZE_INCREMENT = Quantity.from_str("0.001")


class AlpacaInstrumentProvider(InstrumentProvider):
    """Loads instrument definitions from Alpaca's asset API."""

    def __init__(self, client: TradingClient, config=None):
        super().__init__(config)
        self._client = client

    async def load_all_async(self, filters: dict | None = None) -> None:
        loop = asyncio.get_event_loop()
        request = GetAssetsRequest(
            asset_class=AssetClass.US_EQUITY,
            status=AssetStatus.ACTIVE,
        )
        assets = await loop.run_in_executor(None, self._client.get_all_assets, request)
        count = 0
        for asset in assets:
            if asset.tradable:
                self._add_equity(asset)
                count += 1
        log.info(f"Loaded {count} tradable instruments from Alpaca")

    async def load_ids_async(
        self,
        instrument_ids: list[InstrumentId],
        filters: dict | None = None,
    ) -> None:
        for iid in instrument_ids:
            await self.load_async(iid, filters)

    async def load_async(
        self,
        instrument_id: InstrumentId,
        filters: dict | None = None,
    ) -> None:
        symbol_str = instrument_id.symbol.value
        loop = asyncio.get_event_loop()
        try:
            asset = await loop.run_in_executor(None, self._client.get_asset, symbol_str)
            if asset.tradable:
                self._add_equity(asset)
        except Exception as e:
            log.warning(f"Failed to load {symbol_str}: {e}")

    def load_symbols(self, symbols: list[str]) -> None:
        """Synchronous bulk load for specific symbols."""
        for sym in symbols:
            try:
                asset = self._client.get_asset(sym)
                if asset.tradable:
                    self._add_equity(asset)
            except Exception as e:
                log.warning(f"Failed to load asset {sym}: {e}")
        log.info(f"Loaded {len(self.get_all())} instruments")

    def _add_equity(self, asset) -> None:
        instrument_id = InstrumentId(Symbol(asset.symbol), ALPACA_VENUE)
        if self.find(instrument_id) is not None:
            return

        min_qty = (
            _FRACTIONAL_SIZE_INCREMENT if asset.fractionable
            else Quantity.from_str("1")
        )

        equity = Equity(
            instrument_id=instrument_id,
            raw_symbol=Symbol(asset.symbol),
            currency=USD,
            price_precision=2,
            price_increment=_DEFAULT_PRICE_INCREMENT,
            lot_size=Quantity.from_int(1),
            max_quantity=None,
            min_quantity=min_qty,
            ts_event=0,
            ts_init=0,
        )
        self.add(equity)
