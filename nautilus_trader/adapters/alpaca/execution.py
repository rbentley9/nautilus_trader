"""
Alpaca LiveExecutionClient for NautilusTrader.

Maps NautilusTrader order lifecycle to Alpaca's Trading API via alpaca-py SDK.
Handles order submission, cancellation, modification, and trade update streaming.
"""

from __future__ import annotations

import asyncio
from decimal import Decimal
from functools import partial
from typing import Any

from alpaca.trading.client import TradingClient
from alpaca.trading.enums import OrderSide as AlpacaOrderSide
from alpaca.trading.enums import OrderStatus as AlpacaOrderStatus
from alpaca.trading.enums import OrderType as AlpacaOrderType
from alpaca.trading.enums import QueryOrderStatus
from alpaca.trading.enums import TimeInForce as AlpacaTIF
from alpaca.trading.requests import GetOrdersRequest
from alpaca.trading.requests import LimitOrderRequest
from alpaca.trading.requests import MarketOrderRequest
from alpaca.trading.requests import ReplaceOrderRequest
from alpaca.trading.requests import StopLimitOrderRequest
from alpaca.trading.requests import StopOrderRequest
from alpaca.trading.requests import TrailingStopOrderRequest
from alpaca.trading.stream import TradingStream

from nautilus_trader.adapters.alpaca.common import ALPACA_VENUE
from nautilus_trader.adapters.alpaca.config import AlpacaExecClientConfig
from nautilus_trader.cache.cache import Cache
from nautilus_trader.common.component import LiveClock
from nautilus_trader.common.component import MessageBus
from nautilus_trader.common.enums import LogColor
from nautilus_trader.core.datetime import dt_to_unix_nanos
from nautilus_trader.core.uuid import UUID4
from nautilus_trader.execution.messages import BatchCancelOrders
from nautilus_trader.execution.messages import CancelAllOrders
from nautilus_trader.execution.messages import CancelOrder
from nautilus_trader.execution.messages import GenerateFillReports
from nautilus_trader.execution.messages import GenerateOrderStatusReport
from nautilus_trader.execution.messages import GenerateOrderStatusReports
from nautilus_trader.execution.messages import GeneratePositionStatusReports
from nautilus_trader.execution.messages import ModifyOrder
from nautilus_trader.execution.messages import SubmitOrder
from nautilus_trader.execution.messages import SubmitOrderList
from nautilus_trader.execution.reports import ExecutionMassStatus
from nautilus_trader.execution.reports import FillReport
from nautilus_trader.execution.reports import OrderStatusReport
from nautilus_trader.execution.reports import PositionStatusReport
from nautilus_trader.live.execution_client import LiveExecutionClient
from nautilus_trader.model.currencies import USD
from nautilus_trader.model.enums import AccountType
from nautilus_trader.model.enums import LiquiditySide
from nautilus_trader.model.enums import OmsType
from nautilus_trader.model.enums import OrderSide
from nautilus_trader.model.enums import OrderStatus
from nautilus_trader.model.enums import OrderType
from nautilus_trader.model.enums import TimeInForce
from nautilus_trader.model.enums import TrailingOffsetType
from nautilus_trader.model.identifiers import AccountId
from nautilus_trader.model.identifiers import ClientId
from nautilus_trader.model.identifiers import ClientOrderId
from nautilus_trader.model.identifiers import InstrumentId
from nautilus_trader.model.identifiers import TradeId
from nautilus_trader.model.identifiers import Venue
from nautilus_trader.model.identifiers import VenueOrderId
from nautilus_trader.model.objects import Money
from nautilus_trader.model.objects import Price
from nautilus_trader.model.objects import Quantity


_NT_TO_ALPACA_SIDE = {
    OrderSide.BUY: AlpacaOrderSide.BUY,
    OrderSide.SELL: AlpacaOrderSide.SELL,
}

_NT_TO_ALPACA_TIF = {
    TimeInForce.DAY: AlpacaTIF.DAY,
    TimeInForce.GTC: AlpacaTIF.GTC,
    TimeInForce.IOC: AlpacaTIF.IOC,
    TimeInForce.FOK: AlpacaTIF.FOK,
    TimeInForce.GTD: AlpacaTIF.GTC,
    TimeInForce.AT_THE_OPEN: AlpacaTIF.OPG,
    TimeInForce.AT_THE_CLOSE: AlpacaTIF.CLS,
}

_ALPACA_TO_NT_SIDE = {
    AlpacaOrderSide.BUY: OrderSide.BUY,
    AlpacaOrderSide.SELL: OrderSide.SELL,
    "buy": OrderSide.BUY,
    "sell": OrderSide.SELL,
}

_ALPACA_TO_NT_TYPE = {
    AlpacaOrderType.MARKET: OrderType.MARKET,
    AlpacaOrderType.LIMIT: OrderType.LIMIT,
    AlpacaOrderType.STOP: OrderType.STOP_MARKET,
    AlpacaOrderType.STOP_LIMIT: OrderType.STOP_LIMIT,
    AlpacaOrderType.TRAILING_STOP: OrderType.TRAILING_STOP_MARKET,
    "market": OrderType.MARKET,
    "limit": OrderType.LIMIT,
    "stop": OrderType.STOP_MARKET,
    "stop_limit": OrderType.STOP_LIMIT,
    "trailing_stop": OrderType.TRAILING_STOP_MARKET,
}

_ALPACA_TO_NT_STATUS = {
    "new": OrderStatus.ACCEPTED,
    "accepted": OrderStatus.ACCEPTED,
    "partially_filled": OrderStatus.PARTIALLY_FILLED,
    "filled": OrderStatus.FILLED,
    "done_for_day": OrderStatus.FILLED,
    "canceled": OrderStatus.CANCELED,
    "expired": OrderStatus.EXPIRED,
    "replaced": OrderStatus.ACCEPTED,
    "pending_new": OrderStatus.SUBMITTED,
    "pending_cancel": OrderStatus.PENDING_CANCEL,
    "pending_replace": OrderStatus.PENDING_UPDATE,
    "rejected": OrderStatus.REJECTED,
    "suspended": OrderStatus.DENIED,
    "held": OrderStatus.ACCEPTED,
}


class AlpacaLiveExecutionClient(LiveExecutionClient):
    """
    NautilusTrader execution client for Alpaca Markets.

    Wraps alpaca-py TradingClient (REST) and TradingStream (WebSocket)
    to provide full order lifecycle management through NautilusTrader's
    event-driven architecture.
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
        config: AlpacaExecClientConfig,
    ):
        super().__init__(
            loop=loop,
            client_id=client_id,
            venue=venue,
            oms_type=OmsType.NETTING,
            instrument_provider=instrument_provider,
            account_type=AccountType.CASH if config.paper else AccountType.MARGIN,
            base_currency=USD,
            msgbus=msgbus,
            cache=cache,
            clock=clock,
        )

        self._config = config
        self._client = TradingClient(
            api_key=config.api_key,
            secret_key=config.api_secret,
            paper=config.paper,
        )
        self._stream = TradingStream(
            api_key=config.api_key,
            secret_key=config.api_secret,
            paper=config.paper,
        )
        self._stream_task: asyncio.Task | None = None

    async def _connect(self) -> None:
        account = await self._loop.run_in_executor(None, self._client.get_account)
        account_id = AccountId(f"{ALPACA_VENUE.value}-{account.account_number}")

        self._log.info(
            f"Connected | Account: {account.account_number} | "
            f"Equity: ${float(account.equity):,.2f} | "
            f"Buying Power: ${float(account.buying_power):,.2f}",
            LogColor.GREEN,
        )

        self.generate_account_state(
            balances=[Money(Decimal(str(account.equity)), USD)],
            margins=[],
            reported=True,
            ts_event=self._clock.timestamp_ns(),
            ts_init=self._clock.timestamp_ns(),
        )

        self._stream.subscribe_trade_updates(self._handle_trade_update)
        self._stream_task = self._loop.create_task(
            self._run_stream(),
            name="alpaca-trade-stream",
        )

    async def _run_stream(self) -> None:
        try:
            await self._stream._run_forever()
        except asyncio.CancelledError:
            pass
        except Exception as e:
            self._log.error(f"Trade stream error: {e}")

    async def _disconnect(self) -> None:
        if self._stream_task and not self._stream_task.done():
            self._stream_task.cancel()
            try:
                await self._stream_task
            except asyncio.CancelledError:
                pass
        try:
            await self._stream.stop()
        except Exception:
            pass
        self._log.info("Disconnected from Alpaca", LogColor.BLUE)

    # -- Order submission ---

    async def _submit_order(self, command: SubmitOrder) -> None:
        order = command.order
        instrument_id = order.instrument_id
        symbol = instrument_id.symbol.value

        try:
            request = self._build_order_request(order, symbol)
        except ValueError as e:
            self.generate_order_rejected(
                strategy_id=order.strategy_id,
                instrument_id=instrument_id,
                client_order_id=order.client_order_id,
                reason=str(e),
                ts_event=self._clock.timestamp_ns(),
            )
            return

        self.generate_order_submitted(
            strategy_id=order.strategy_id,
            instrument_id=instrument_id,
            client_order_id=order.client_order_id,
            ts_event=self._clock.timestamp_ns(),
        )

        try:
            alpaca_order = await self._loop.run_in_executor(
                None,
                partial(self._client.submit_order, request),
            )
        except Exception as e:
            self.generate_order_rejected(
                strategy_id=order.strategy_id,
                instrument_id=instrument_id,
                client_order_id=order.client_order_id,
                reason=str(e),
                ts_event=self._clock.timestamp_ns(),
            )
            self._log.error(f"Order rejected by Alpaca: {e}")
            return

        venue_order_id = VenueOrderId(str(alpaca_order.id))
        self.generate_order_accepted(
            strategy_id=order.strategy_id,
            instrument_id=instrument_id,
            client_order_id=order.client_order_id,
            venue_order_id=venue_order_id,
            ts_event=self._clock.timestamp_ns(),
        )
        self._log.info(
            f"Order accepted: {order.client_order_id} -> {venue_order_id} | "
            f"{order.side.name} {order.quantity} {symbol}",
        )

    def _build_order_request(self, order, symbol: str) -> Any:
        side = _NT_TO_ALPACA_SIDE[order.side]
        tif = _NT_TO_ALPACA_TIF.get(order.time_in_force, AlpacaTIF.DAY)
        qty = float(order.quantity)
        coid = order.client_order_id.value

        if order.order_type == OrderType.MARKET:
            return MarketOrderRequest(
                symbol=symbol, qty=qty, side=side,
                time_in_force=tif, client_order_id=coid,
            )
        elif order.order_type == OrderType.LIMIT:
            return LimitOrderRequest(
                symbol=symbol, qty=qty, side=side,
                time_in_force=tif, limit_price=float(order.price),
                client_order_id=coid,
            )
        elif order.order_type == OrderType.STOP_MARKET:
            return StopOrderRequest(
                symbol=symbol, qty=qty, side=side,
                time_in_force=tif, stop_price=float(order.trigger_price),
                client_order_id=coid,
            )
        elif order.order_type == OrderType.STOP_LIMIT:
            return StopLimitOrderRequest(
                symbol=symbol, qty=qty, side=side,
                time_in_force=tif,
                stop_price=float(order.trigger_price),
                limit_price=float(order.price),
                client_order_id=coid,
            )
        elif order.order_type == OrderType.TRAILING_STOP_MARKET:
            trail_pct = None
            trail_price = None
            if order.trailing_offset_type == TrailingOffsetType.BASIS_POINTS:
                trail_pct = float(order.trailing_offset) / 100.0
            else:
                trail_price = float(order.trailing_offset)
            return TrailingStopOrderRequest(
                symbol=symbol, qty=qty, side=side,
                time_in_force=tif,
                trail_percent=trail_pct, trail_price=trail_price,
                client_order_id=coid,
            )
        else:
            raise ValueError(f"Unsupported order type: {order.order_type}")

    async def _submit_order_list(self, command: SubmitOrderList) -> None:
        for order in command.order_list.orders:
            single = SubmitOrder(
                trader_id=command.trader_id,
                strategy_id=command.strategy_id,
                order=order,
                command_id=UUID4(),
                ts_init=self._clock.timestamp_ns(),
                position_id=command.position_id,
            )
            await self._submit_order(single)

    # -- Order modification ---

    async def _modify_order(self, command: ModifyOrder) -> None:
        venue_order_id = command.venue_order_id
        if venue_order_id is None:
            self._log.warning(f"Cannot modify order without venue_order_id: {command.client_order_id}")
            return

        replace_kwargs: dict[str, Any] = {}
        if command.quantity is not None:
            replace_kwargs["qty"] = float(command.quantity)
        if command.price is not None:
            replace_kwargs["limit_price"] = float(command.price)
        if command.trigger_price is not None:
            replace_kwargs["stop_price"] = float(command.trigger_price)

        if not replace_kwargs:
            return

        request = ReplaceOrderRequest(**replace_kwargs)

        try:
            await self._loop.run_in_executor(
                None,
                partial(self._client.replace_order_by_id, venue_order_id.value, request),
            )
        except Exception as e:
            self._log.error(f"Failed to modify order {venue_order_id}: {e}")

    # -- Order cancellation ---

    async def _cancel_order(self, command: CancelOrder) -> None:
        venue_order_id = command.venue_order_id
        if venue_order_id is None:
            self._log.warning(f"Cannot cancel order without venue_order_id: {command.client_order_id}")
            return

        try:
            await self._loop.run_in_executor(
                None,
                partial(self._client.cancel_order_by_id, venue_order_id.value),
            )
            self._log.info(f"Cancel request sent for {venue_order_id}")
        except Exception as e:
            self._log.error(f"Failed to cancel order {venue_order_id}: {e}")

    async def _cancel_all_orders(self, command: CancelAllOrders) -> None:
        try:
            responses = await self._loop.run_in_executor(
                None,
                self._client.cancel_orders,
            )
            self._log.info(f"Cancelled {len(responses)} orders")
        except Exception as e:
            self._log.error(f"Failed to cancel all orders: {e}")

    async def _batch_cancel_orders(self, command: BatchCancelOrders) -> None:
        for cancel in command.cancels:
            await self._cancel_order(cancel)

    # -- Trade update handler (WebSocket) ---

    async def _handle_trade_update(self, data) -> None:
        try:
            event = data.event
            alpaca_order = data.order

            client_order_id_str = alpaca_order.client_order_id
            if not client_order_id_str:
                self._log.warning(f"Trade update without client_order_id: {event}")
                return

            client_order_id = ClientOrderId(client_order_id_str)
            venue_order_id = VenueOrderId(str(alpaca_order.id))
            symbol = alpaca_order.symbol
            instrument_id = InstrumentId.from_str(f"{symbol}.{ALPACA_VENUE.value}")

            order = self._cache.order(client_order_id)
            if order is None:
                self._log.warning(f"Unknown order {client_order_id} in trade update: {event}")
                return

            if event == "new":
                self.generate_order_accepted(
                    strategy_id=order.strategy_id,
                    instrument_id=instrument_id,
                    client_order_id=client_order_id,
                    venue_order_id=venue_order_id,
                    ts_event=self._clock.timestamp_ns(),
                )

            elif event in ("fill", "partial_fill"):
                fill_qty = Decimal(str(alpaca_order.filled_qty))
                fill_price_raw = alpaca_order.filled_avg_price
                if fill_price_raw is None:
                    self._log.warning(f"Fill without price for {client_order_id}")
                    return

                fill_price = Price.from_str(str(fill_price_raw))
                trade_id = TradeId(str(alpaca_order.id) + f"-{fill_qty}")

                self.generate_order_filled(
                    strategy_id=order.strategy_id,
                    instrument_id=instrument_id,
                    client_order_id=client_order_id,
                    venue_order_id=venue_order_id,
                    trade_id=trade_id,
                    order_side=order.side,
                    order_type=order.order_type,
                    last_qty=Quantity.from_str(str(fill_qty)),
                    last_px=fill_price,
                    quote_currency=USD,
                    commission=Money(Decimal("0"), USD),
                    liquidity_side=LiquiditySide.TAKER,
                    ts_event=self._clock.timestamp_ns(),
                )
                self._log.info(
                    f"Fill: {client_order_id} | {fill_qty} @ {fill_price}",
                    LogColor.GREEN,
                )

            elif event == "canceled":
                self.generate_order_canceled(
                    strategy_id=order.strategy_id,
                    instrument_id=instrument_id,
                    client_order_id=client_order_id,
                    venue_order_id=venue_order_id,
                    ts_event=self._clock.timestamp_ns(),
                )

            elif event == "expired":
                self.generate_order_expired(
                    strategy_id=order.strategy_id,
                    instrument_id=instrument_id,
                    client_order_id=client_order_id,
                    venue_order_id=venue_order_id,
                    ts_event=self._clock.timestamp_ns(),
                )

            elif event == "rejected":
                self.generate_order_rejected(
                    strategy_id=order.strategy_id,
                    instrument_id=instrument_id,
                    client_order_id=client_order_id,
                    reason=f"Rejected by Alpaca: {event}",
                    ts_event=self._clock.timestamp_ns(),
                )

            elif event == "replaced":
                self.generate_order_accepted(
                    strategy_id=order.strategy_id,
                    instrument_id=instrument_id,
                    client_order_id=client_order_id,
                    venue_order_id=venue_order_id,
                    ts_event=self._clock.timestamp_ns(),
                )

            else:
                self._log.debug(f"Unhandled trade update event: {event}")

        except Exception as e:
            self._log.error(f"Error processing trade update: {e}")

    # -- Reports ---

    async def generate_order_status_report(
        self,
        command: GenerateOrderStatusReport,
    ) -> OrderStatusReport | None:
        venue_order_id = command.venue_order_id
        if venue_order_id is None:
            return None

        try:
            alpaca_order = await self._loop.run_in_executor(
                None,
                partial(self._client.get_order_by_id, venue_order_id.value),
            )
            return self._parse_order_status_report(alpaca_order)
        except Exception as e:
            self._log.error(f"Failed to get order status: {e}")
            return None

    async def generate_order_status_reports(
        self,
        command: GenerateOrderStatusReports,
    ) -> list[OrderStatusReport]:
        try:
            request = GetOrdersRequest(status=QueryOrderStatus.ALL)
            orders = await self._loop.run_in_executor(
                None,
                partial(self._client.get_orders, request),
            )
            return [self._parse_order_status_report(o) for o in orders if o is not None]
        except Exception as e:
            self._log.error(f"Failed to generate order status reports: {e}")
            return []

    async def generate_fill_reports(
        self,
        command: GenerateFillReports,
    ) -> list[FillReport]:
        try:
            request = GetOrdersRequest(status=QueryOrderStatus.CLOSED)
            orders = await self._loop.run_in_executor(
                None,
                partial(self._client.get_orders, request),
            )
            reports = []
            for o in orders:
                if o.filled_qty and float(o.filled_qty) > 0:
                    report = self._parse_fill_report(o)
                    if report:
                        reports.append(report)
            return reports
        except Exception as e:
            self._log.error(f"Failed to generate fill reports: {e}")
            return []

    async def generate_position_status_reports(
        self,
        command: GeneratePositionStatusReports,
    ) -> list[PositionStatusReport]:
        try:
            positions = await self._loop.run_in_executor(
                None,
                self._client.get_all_positions,
            )
            reports = []
            for pos in positions:
                instrument_id = InstrumentId.from_str(
                    f"{pos.symbol}.{ALPACA_VENUE.value}"
                )
                side = OrderSide.BUY if float(pos.qty) > 0 else OrderSide.SELL
                reports.append(
                    PositionStatusReport(
                        account_id=self.account_id,
                        instrument_id=instrument_id,
                        position_side=side,
                        quantity=Quantity.from_str(str(abs(float(pos.qty)))),
                        ts_last=self._clock.timestamp_ns(),
                        ts_init=self._clock.timestamp_ns(),
                        report_id=UUID4(),
                    )
                )
            return reports
        except Exception as e:
            self._log.error(f"Failed to generate position reports: {e}")
            return []

    async def generate_mass_status(
        self,
        lookback_mins: int | None = None,
    ) -> ExecutionMassStatus | None:
        return None

    # -- Report parsing helpers ---

    def _parse_order_status_report(self, alpaca_order) -> OrderStatusReport | None:
        try:
            symbol = alpaca_order.symbol
            instrument_id = InstrumentId.from_str(f"{symbol}.{ALPACA_VENUE.value}")

            status_str = str(
                alpaca_order.status.value
                if hasattr(alpaca_order.status, "value")
                else alpaca_order.status
            )
            nt_status = _ALPACA_TO_NT_STATUS.get(status_str, OrderStatus.ACCEPTED)

            side_val = alpaca_order.side
            nt_side = _ALPACA_TO_NT_SIDE.get(side_val, OrderSide.BUY)

            type_val = alpaca_order.type
            nt_type = _ALPACA_TO_NT_TYPE.get(type_val, OrderType.MARKET)

            price = None
            if alpaca_order.limit_price is not None:
                price = Price.from_str(str(alpaca_order.limit_price))

            trigger_price = None
            if alpaca_order.stop_price is not None:
                trigger_price = Price.from_str(str(alpaca_order.stop_price))

            filled_qty = Quantity.from_str(str(alpaca_order.filled_qty or "0"))
            avg_px = None
            if alpaca_order.filled_avg_price is not None:
                avg_px = Price.from_str(str(alpaca_order.filled_avg_price))

            ts_accepted = self._clock.timestamp_ns()
            if alpaca_order.created_at:
                ts_accepted = dt_to_unix_nanos(alpaca_order.created_at)

            client_order_id = None
            if alpaca_order.client_order_id:
                client_order_id = ClientOrderId(alpaca_order.client_order_id)

            return OrderStatusReport(
                account_id=self.account_id,
                instrument_id=instrument_id,
                client_order_id=client_order_id,
                venue_order_id=VenueOrderId(str(alpaca_order.id)),
                order_side=nt_side,
                order_type=nt_type,
                time_in_force=TimeInForce.DAY,
                order_status=nt_status,
                quantity=Quantity.from_str(str(alpaca_order.qty)),
                filled_qty=filled_qty,
                avg_px=avg_px,
                price=price,
                trigger_price=trigger_price,
                ts_accepted=ts_accepted,
                ts_last=self._clock.timestamp_ns(),
                ts_init=self._clock.timestamp_ns(),
                report_id=UUID4(),
            )
        except Exception as e:
            self._log.error(f"Failed to parse order report: {e}")
            return None

    def _parse_fill_report(self, alpaca_order) -> FillReport | None:
        try:
            symbol = alpaca_order.symbol
            instrument_id = InstrumentId.from_str(f"{symbol}.{ALPACA_VENUE.value}")

            side_val = alpaca_order.side
            nt_side = _ALPACA_TO_NT_SIDE.get(side_val, OrderSide.BUY)

            client_order_id = None
            if alpaca_order.client_order_id:
                client_order_id = ClientOrderId(alpaca_order.client_order_id)

            return FillReport(
                account_id=self.account_id,
                instrument_id=instrument_id,
                client_order_id=client_order_id,
                venue_order_id=VenueOrderId(str(alpaca_order.id)),
                trade_id=TradeId(str(alpaca_order.id)),
                order_side=nt_side,
                last_qty=Quantity.from_str(str(alpaca_order.filled_qty)),
                last_px=Price.from_str(str(alpaca_order.filled_avg_price)),
                commission=Money(Decimal("0"), USD),
                liquidity_side=LiquiditySide.NO_LIQUIDITY_SIDE,
                ts_event=self._clock.timestamp_ns(),
                ts_init=self._clock.timestamp_ns(),
                report_id=UUID4(),
            )
        except Exception as e:
            self._log.error(f"Failed to parse fill report: {e}")
            return None
