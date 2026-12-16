"""Исполнитель решений движка: ордера, комиссии, записи сделок, телеграм.

Размер позиции — доля баланса кошелька (по умолчанию 1/10, как в
оригинале исследования и в бектесте: equity * fraction), но не меньше
минимальной суммы ордера биржи.

Комиссии — точные, по каждому ордеру отдельно (userTrades с orderId):
комиссия ордера не зависит от соседних ордеров той же монеты.

Каждая сделка логируется (время, монета, причина входа, цена входа,
причина выхода, результат в %) и отправляется в Telegram.

Работает в выделенном потоке обработки: REST-вызовы SDK блокирующие,
на цикл событий WebSocket они влиять не должны.
"""

import logging
from datetime import datetime, timezone
from decimal import Decimal
from typing import Callable, Dict, Optional

from binance_common.errors import Error as BinanceError

from .exchange import BinanceFutures
from .models import (
    Deal,
    EngineAction,
    SymbolFilters,
    TradeRecord,
    compute_result_pct,
    quantize_qty_floor,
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
        position_fraction: Decimal,
        on_state_change: Callable[[], None],
    ) -> None:
        self.exchange = exchange
        self.notifier = notifier
        self.engines = engines
        self.filters = filters
        self.position_fraction = position_fraction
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

    def _entry_qty(self, symbol: str, price: Decimal) -> Optional[Decimal]:
        """Количество для входа: доля баланса кошелька, вниз по шагу.

        Баланс кошелька (balance), а не available_balance: (1) по ТЗ и
        бектесту каждая позиция — 1/10 капитала, одинаковая для первого
        и каскадного входа; (2) в cross-марже при открытой позиции
        available_balance API может отдавать 0 (весь кошелёк — общий
        залог), и каскадные входы были бы пропущены.
        None — если после округления позиция меньше минимальной суммы
        ордера биржи (входить нет смысла, биржа его отклонит).
        """
        f = self.filters[symbol]
        notional = self.exchange.usdt_balance() * self.position_fraction
        qty = quantize_qty_floor(notional / price, f.step_size)
        if qty < f.min_qty or qty * price < f.min_notional:
            return None
        return qty

    def _enter(self, symbol: str, action: EngineAction) -> None:
        engine = self.engines[symbol]
        price_hint = action.ref_price
        qty = self._entry_qty(symbol, price_hint)

        if qty is None:
            engine.on_order_failed(action.kind)
            logger.error(
                "%s: вход (%s) пропущен — доля капитала ниже минимального ордера",
                symbol, action.kind.value,
            )
            self.notifier.send(
                f"⚠️ {symbol}: вход ({action.kind.value}) пропущен — размер позиции "
                f"ниже минимального ордера биржи"
            )
            return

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
                    if qty is None:
                        engine.on_order_failed(action.kind)
                        logger.error("%s: вход пропущен — пересчёт ниже минимума", symbol)
                        return
                    continue
                engine.on_order_failed(action.kind)
                logger.error("Вход %s %s отклонён биржей: %s", symbol, action.kind.value, e)
                self.notifier.send(
                    f"⚠️ {symbol}: вход ({action.kind.value}) отклонён биржей: {e}"
                )
                return

        if resp is None:  # не исполнен
            return

        fill = self.exchange.query_fill(symbol, int(resp.order_id))
        if fill.avg_price <= 0 or fill.qty <= 0:
            engine.on_order_failed(action.kind)
            logger.error("%s: пустое исполнение входа", symbol)
            return
        fill.fee = self.exchange.order_commission(symbol, int(resp.order_id))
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
        try:
            resp = self.exchange.market_sell(symbol, deal.qty)
        except BinanceError as e:
            if self.exchange.is_reduce_only_rejected(e):
                # Позиции сокращать нечего — закрыта вне бота (вручную/ликвидация).
                # Сделку снимаем, ставим паузу, не повторяем (иначе бесконечный цикл -2022).
                logger.warning("%s: выход отклонён (-2022) — позиции нет, снимаю сделку (внешнее закрытие)", symbol)
                self.notifier.send(
                    f"⚠️ {symbol}: позиция закрыта вне бота — сделка снята, 20-минутная пауза"
                )
                engine.on_exit_fill(action.kind, action.candle_close_time)
                return
            logger.error("Выход %s %s отклонён биржей: %s", symbol, action.kind.value, e)
            self.notifier.send(
                f"⚠️ {symbol}: выход ({action.exit_reason.value}) отклонён биржей: {e}"
            )
            # вернуть сделку: выход повторится по следующей свече или таймеру
            engine.state.deals[action.kind.value] = action.deal
            return

        fill = self.exchange.query_fill(symbol, int(resp.order_id))
        if fill.qty <= 0 or fill.avg_price <= 0:
            logger.error("%s: пустое исполнение выхода — повтор позже", symbol)
            engine.state.deals[action.kind.value] = action.deal
            return

        exit_fee = self.exchange.order_commission(symbol, int(resp.order_id))

        if fill.qty < deal.qty:
            # Частичное исполнение выхода (тонкий стакан: демонет, свежие
            # листинги): рыночный ордер исполняется не полностью, остаток
            # гасится биржей. Найдено на GUAUSDT 2026-12-16 — выход первого
            # входа исполнился на 60950 из 183543, остаток 122593 остался
            # бы позицией без контроля. Исполненную часть фиксируем, из
            # остатка собираем ту же сделку (уровни те же) — выход
            # повторится по следующей свече или таймером тайм-аута.
            self._exit_partial(symbol, action, deal, fill, exit_fee)
            return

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

    def _exit_partial(self, symbol: str, action: EngineAction,
                      deal: Deal, fill, exit_fee: Decimal) -> None:
        """Выход исполнен частично — исполненная часть в отчёт,
        остаток обратно в сделку (выход повторится).

        Комиссия входа делится пропорционально между исполненной частью
        и остатком, чтобы суммарный отчёт не задваивал и не терял её.
        Остаток меньше минимального ордера биржи не возвращается
        (пыль — о ней только предупреждение).
        """
        engine = self.engines[symbol]
        ratio = fill.qty / deal.qty
        filled_fee = (deal.entry_fee * ratio).quantize(Decimal("0.00000001"))
        record = TradeRecord(
            symbol=symbol,
            kind=deal.kind,
            exit_reason=action.exit_reason,
            entry_price=deal.entry_price,
            exit_price=fill.avg_price,
            qty=fill.qty,
            entry_fee=filled_fee,
            exit_fee=exit_fee,
            result_pct=compute_result_pct(
                deal.entry_price, fill.avg_price, fill.qty, filled_fee, exit_fee
            ),
        )
        residual_qty = deal.qty - fill.qty
        f = self.filters[symbol]
        if residual_qty < f.min_qty or residual_qty * fill.avg_price < f.min_notional:
            logger.warning(
                "%s: выход исполнен на %s из %s, остаток %s ниже минимума биржи — "
                "оставляем как есть (пыль)", symbol, fill.qty, deal.qty, residual_qty,
            )
            engine.on_exit_fill(action.kind, action.candle_close_time)
            return

        residual = deal.model_copy(update={
            "qty": residual_qty,
            "entry_fee": deal.entry_fee - filled_fee,
        })
        engine.state.deals[action.kind.value] = residual
        engine.on_exit_fill(action.kind, action.candle_close_time)
        self.notifier.send(record.telegram_text())
        self.notifier.send(
            f"⚠️ {symbol}: выход исполнен частично {fill.qty}/{deal.qty} — "
            f"остаток {residual_qty} остаётся в сделке, выход повторится"
        )
        logger.warning(
            "%s: ВЫХОД ЧАСТИЧНО (%s) qty=%s из %s avgPrice=%s, остаток %s в сделке",
            symbol, action.exit_reason.value, fill.qty, deal.qty,
            fill.avg_price, residual_qty,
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
