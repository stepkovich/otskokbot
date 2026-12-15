"""Исполнитель решений движка: ордера, комиссии, записи сделок, телеграм.

Каждая сделка логируется (время, монета, причина входа, цена входа, причина
выхода, результат в %) и отправляется в Telegram.
"""

import logging
import time
from datetime import datetime, timezone
from decimal import Decimal
from typing import Callable, Dict

from binance_common.errors import Error as BinanceError

from .exchange import BinanceFutures
from .models import (
    EngineAction,
    SymbolFilters,
    TradeRecord,
    compute_result_pct,
    quantize_qty_up,
)
from .strategy import StrategyEngine
from .telegram import TelegramNotifier

logger = logging.getLogger(__name__)


class Executor:
    """Превращает действия движка в ордера и фиксирует результаты."""

    def __init__(
        self,
        exchange: BinanceFutures,
        notifier: TelegramNotifier,
        engines: Dict[str, StrategyEngine],
        filters: Dict[str, SymbolFilters],
        on_state_change: Callable[[], None],
    ) -> None:
        self.exchange = exchange
        self.notifier = notifier
        self.engines = engines
        self.filters = filters
        self.on_state_change = on_state_change

    # ------------------------------------------------------------------ #

    def execute(self, symbol: str, action: EngineAction) -> None:
        """Выполнить действие (вход или выход). Ошибки не роняют бота."""
        try:
            if action.is_entry:
                self._enter(symbol, action)
            else:
                self._exit(symbol, action)
        except Exception:
            logger.exception("Ошибка исполнения действия %s %s", symbol, action)
        finally:
            self.on_state_change()

    # ------------------------------------------------------------------ #
    #  Вход
    # ------------------------------------------------------------------ #

    def _entry_qty(self, symbol: str, price: Decimal) -> Decimal:
        """Минимальная сумма ордера по монете (ответ биржи), округление по шагу."""
        f = self.filters[symbol]
        return quantize_qty_up(f.min_notional / price, f.step_size, f.min_qty)

    def _enter(self, symbol: str, action: EngineAction) -> None:
        engine = self.engines[symbol]
        placed_at = int(time.time() * 1000)
        price_hint = action.ref_price
        qty = self._entry_qty(symbol, price_hint)

        resp = None
        for attempt in (1, 2):
            try:
                resp = self.exchange.market_buy(symbol, qty)
                break
            except BinanceError as e:
                if attempt == 1 and self.exchange.is_notional_error(e):
                    # цена ушла вверх — пересчитать количество по текущей цене
                    price_hint = self.exchange.current_price(symbol)
                    qty = self._entry_qty(symbol, price_hint)
                    continue
                engine.on_order_failed(action.kind)
                logger.error("Вход %s %s отклонён биржей: %s", symbol, action.kind.value, e)
                self.notifier.send(f"⚠️ {symbol}: вход ({action.kind.value}) отклонён биржей: {e}")
                return

        if resp is None:  # не исполнен
            return

        fill = self.exchange.query_fill(symbol, int(resp.order_id))
        if fill.avg_price <= 0 or fill.qty <= 0:
            engine.on_order_failed(action.kind)
            logger.error("%s: пустое исполнение входа", symbol)
            return
        fill.fee = self.exchange.income_commission(symbol, placed_at)
        engine.on_fill(action.kind, fill, entry_candle_close_time=action.candle_close_time)

        self.notifier.send(self._entry_text(symbol, action, fill))
        logger.info(
            "%s: ВХОД %s qty=%s avgPrice=%s fee=%s",
            symbol, action.kind.value, fill.qty, fill.avg_price, fill.fee,
        )

    # ------------------------------------------------------------------ #
    #  Выход
    # ------------------------------------------------------------------ #

    def _exit(self, symbol: str, action: EngineAction) -> None:
        engine = self.engines[symbol]
        deal = action.deal
        placed_at = int(time.time() * 1000)
        try:
            resp = self.exchange.market_sell(symbol, deal.qty)
        except BinanceError as e:
            logger.error("Выход %s %s отклонён биржей: %s", symbol, action.kind.value, e)
            self.notifier.send(f"⚠️ {symbol}: выход ({action.exit_reason.value}) отклонён биржей: {e}")
            # вернуть сделку: выход повторится на следующей свече
            engine.state.deals[action.kind.value] = action.deal
            return

        fill = self.exchange.query_fill(symbol, int(resp.order_id))
        if fill.qty <= 0 or fill.avg_price <= 0:
            logger.error("%s: пустое исполнение выхода — повтор на следующей свече", symbol)
            engine.state.deals[action.kind.value] = action.deal
            return

        total_fees = self.exchange.income_commission(symbol, placed_at - 30_000_000)
        exit_fee = max(total_fees - deal.entry_fee, Decimal("0"))
        record = TradeRecord(
            symbol=symbol,
            kind=deal.kind,
            exit_reason=action.exit_reason,
            entry_price=deal.entry_price,
            exit_price=fill.avg_price,
            qty=fill.qty,
            entry_fee=deal.entry_fee,
            exit_fee=exit_fee,
            result_pct=compute_result_pct(
                deal.entry_price, fill.avg_price, fill.qty, deal.entry_fee, exit_fee
            ),
        )
        engine.on_exit_fill(action.kind, action.candle_close_time)
        self.notifier.send(record.telegram_text())
        logger.info(
            "%s: ВЫХОД (%s) qty=%s avgPrice=%s вход=%s результат=%s%%",
            symbol, action.exit_reason.value, fill.qty, fill.avg_price,
            deal.entry_price, record.result_pct,
        )

    # ------------------------------------------------------------------ #

    @staticmethod
    def _entry_text(symbol: str, action: EngineAction, fill) -> str:
        ts = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S")
        return (
            f"{ts} UTC\n"
            f"{symbol}: ВХОД {action.kind.value}\n"
            f"цена входа: {fill.avg_price}, qty: {fill.qty}"
        )
