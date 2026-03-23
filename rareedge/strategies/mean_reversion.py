"""
Statistical mean reversion strategy for RareEdge.

Buys when price drops significantly below its moving average (oversold via Z-score),
sells when it reverts back. Complementary to momentum for portfolio diversity.
"""

from __future__ import annotations

import math
from collections import deque
from decimal import Decimal

from nautilus_trader.config import StrategyConfig
from nautilus_trader.model.data import Bar
from nautilus_trader.model.data import BarType
from nautilus_trader.model.enums import OrderSide
from nautilus_trader.model.enums import TimeInForce
from nautilus_trader.model.identifiers import InstrumentId
from nautilus_trader.model.instruments import Instrument
from nautilus_trader.trading.strategy import Strategy


class MeanReversionConfig(StrategyConfig, frozen=True):
    instrument_id: InstrumentId
    bar_type: BarType
    trade_size: Decimal = Decimal("5")
    lookback_period: int = 20
    entry_z_score: float = -2.0
    exit_z_score: float = 0.0
    stop_loss_pct: float = 0.03
    close_positions_on_stop: bool = True


class MeanReversionStrategy(Strategy):
    """
    Statistical mean reversion.

    Enters long when price is N standard deviations below the mean.
    Exits when price reverts toward the mean.
    """

    def __init__(self, config: MeanReversionConfig) -> None:
        super().__init__(config)
        self._prices: deque[float] = deque(maxlen=config.lookback_period)
        self._entry_price: float | None = None
        self.instrument: Instrument | None = None

    def on_start(self) -> None:
        self.instrument = self.cache.instrument(self.config.instrument_id)
        if self.instrument is None:
            self.log.error(f"Instrument not found: {self.config.instrument_id}")
            self.stop()
            return
        self.subscribe_bars(self.config.bar_type)

    def on_bar(self, bar: Bar) -> None:
        self._prices.append(float(bar.close))
        prices = list(self._prices)

        if len(prices) < self.config.lookback_period:
            return

        mean = sum(prices) / len(prices)
        std = math.sqrt(sum((p - mean) ** 2 for p in prices) / len(prices))
        if std == 0:
            return

        z_score = (prices[-1] - mean) / std
        current_price = prices[-1]
        is_flat = self.portfolio.is_flat(self.config.instrument_id)

        if z_score <= self.config.entry_z_score and is_flat:
            self._enter_long(current_price, z_score)
        elif z_score >= self.config.exit_z_score and not is_flat:
            self._exit(current_price, z_score)

        if self._entry_price is not None and not is_flat:
            sl = self._entry_price * (1 - self.config.stop_loss_pct)
            if current_price <= sl:
                self._exit(current_price, z_score, reason="stop_loss")

    def _enter_long(self, price: float, z_score: float) -> None:
        order = self.order_factory.market(
            instrument_id=self.config.instrument_id,
            order_side=OrderSide.BUY,
            quantity=self.instrument.make_qty(self.config.trade_size),
            time_in_force=TimeInForce.DAY,
        )
        self.submit_order(order)
        self._entry_price = price
        sl = price * (1 - self.config.stop_loss_pct)
        self.log.info(f"LONG @ {price:.2f} | Z: {z_score:.2f} | SL: {sl:.2f}")

    def _exit(self, price: float, z_score: float, reason: str = "reversion") -> None:
        self.close_all_positions(self.config.instrument_id)
        pnl = 0.0
        if self._entry_price:
            pnl = (price - self._entry_price) * float(self.config.trade_size)
        self.log.info(f"EXIT @ {price:.2f} | Z: {z_score:.2f} | PnL: ${pnl:.2f} | {reason}")
        self._entry_price = None

    def on_stop(self) -> None:
        self.cancel_all_orders(self.config.instrument_id)
        if self.config.close_positions_on_stop:
            self.close_all_positions(self.config.instrument_id)
        self.unsubscribe_bars(self.config.bar_type)

    def on_reset(self) -> None:
        self._prices.clear()
        self._entry_price = None
