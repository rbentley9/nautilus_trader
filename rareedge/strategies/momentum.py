"""
SMA crossover momentum strategy for RareEdge.

Buys when short-term SMA crosses above long-term SMA,
sells when it crosses below. Includes stop-loss and take-profit.
"""

from __future__ import annotations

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


class MomentumConfig(StrategyConfig, frozen=True):
    instrument_id: InstrumentId
    bar_type: BarType
    trade_size: Decimal = Decimal("10")
    fast_period: int = 10
    slow_period: int = 30
    stop_loss_pct: float = 0.02
    take_profit_pct: float = 0.05
    close_positions_on_stop: bool = True


class MomentumStrategy(Strategy):
    """
    SMA crossover momentum strategy.

    Long when fast SMA > slow SMA (upward momentum).
    Exit when fast SMA < slow SMA or stop/target hit.
    """

    def __init__(self, config: MomentumConfig) -> None:
        super().__init__(config)
        self._prices: deque[float] = deque(maxlen=config.slow_period)
        self._prev_signal: str = "neutral"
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

        if len(prices) < self.config.slow_period:
            return

        fast_sma = sum(prices[-self.config.fast_period:]) / self.config.fast_period
        slow_sma = sum(prices) / self.config.slow_period
        current_price = prices[-1]

        signal = "long" if fast_sma > slow_sma else ("short" if fast_sma < slow_sma else "neutral")

        if signal != self._prev_signal:
            self._on_signal_change(self._prev_signal, signal, current_price)
        self._prev_signal = signal

        if self._entry_price is not None:
            self._check_stops(current_price)

    def _on_signal_change(self, prev: str, current: str, price: float) -> None:
        is_flat = self.portfolio.is_flat(self.config.instrument_id)

        if current == "long" and is_flat:
            self._enter_long(price)
        elif current == "short" and not is_flat:
            self._exit(price, reason="signal_reversal")

    def _enter_long(self, price: float) -> None:
        order = self.order_factory.market(
            instrument_id=self.config.instrument_id,
            order_side=OrderSide.BUY,
            quantity=self.instrument.make_qty(self.config.trade_size),
            time_in_force=TimeInForce.DAY,
        )
        self.submit_order(order)
        self._entry_price = price
        sl = price * (1 - self.config.stop_loss_pct)
        tp = price * (1 + self.config.take_profit_pct)
        self.log.info(f"LONG @ {price:.2f} | SL: {sl:.2f} | TP: {tp:.2f}")

    def _exit(self, price: float, reason: str = "") -> None:
        self.close_all_positions(self.config.instrument_id)
        pnl = 0.0
        if self._entry_price:
            pnl = (price - self._entry_price) * float(self.config.trade_size)
        self.log.info(f"EXIT @ {price:.2f} | PnL: ${pnl:.2f} | {reason}")
        self._entry_price = None

    def _check_stops(self, price: float) -> None:
        if self._entry_price is None:
            return
        sl = self._entry_price * (1 - self.config.stop_loss_pct)
        tp = self._entry_price * (1 + self.config.take_profit_pct)
        if price <= sl:
            self._exit(price, reason="stop_loss")
        elif price >= tp:
            self._exit(price, reason="take_profit")

    def on_stop(self) -> None:
        self.cancel_all_orders(self.config.instrument_id)
        if self.config.close_positions_on_stop:
            self.close_all_positions(self.config.instrument_id)
        self.unsubscribe_bars(self.config.bar_type)

    def on_reset(self) -> None:
        self._prices.clear()
        self._prev_signal = "neutral"
        self._entry_price = None
