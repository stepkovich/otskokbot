"""Тесты исполнения выходов на инцидентах демонета 2026-12-16.

1. Частичное исполнение выхода (GUAUSDT 08:56 UTC): рыночный выход
   исполнился на 60950 из 183543 — раньше остаток 122593 оставался
   позицией без контроля. Теперь остаток возвращается в сделку, а
   комиссия входа делится пропорционально.
2. Отказ выхода -2022 ReduceOnly rejected: позиция закрыта вне бота —
   сделка снимается, ставится пауза, цикл повторов не зацикливается
   (правка владельца, коммит 0dd3371 — фиксируем тестом).
"""

import sys
from decimal import Decimal

sys.path.insert(0, "/home/z/my-project")

from binance_common.errors import Error as BinanceError

from otskokbot.enums import DealKind, ExitReason
from otskokbot.executor import Executor
from otskokbot.models import Deal, EngineAction, Fill, SymbolFilters
from otskokbot.strategy import StrategyEngine

D = Decimal


class FakeExchange:
    """Биржа-заглушка: исполнение задаётся сценарием теста."""

    def __init__(self, balance, responses=None, sell_error=None, fill_qty=None):
        self.balance = balance
        self.responses = responses or {}   # order_id -> (avg_price, fee)
        self.sell_error = sell_error       # исключение market_sell
        self.fill_qty = fill_qty           # частичное исполнение выхода
        self._next_id = 101
        self.sold = []                      # (symbol, qty) продано по факту

    def usdt_balance(self):
        return self.balance

    def _place(self, symbol, qty):
        oid = self._next_id
        self._next_id += 1
        self._placed = (symbol, qty)
        return type("R", (), {"order_id": oid})()

    def market_buy(self, symbol, qty, reduce_only=False):
        return self._place(symbol, qty)

    def market_sell(self, symbol, qty):
        if self.sell_error is not None:
            raise self.sell_error
        self.sold.append((symbol, qty))
        return self._place(symbol, qty)

    def query_fill(self, symbol, order_id):
        qty = self.fill_qty if self.fill_qty is not None else self._placed[1]
        price = self.responses[order_id][0]
        return Fill(order_id=order_id, qty=qty, avg_price=price)

    def order_commission(self, symbol, order_id):
        return self.responses[order_id][1]

    @staticmethod
    def is_reduce_only_rejected(e):
        return "-2022" in str(getattr(e, "error_message", "")) or \
            "reduceonly" in str(getattr(e, "error_message", "")).lower()


class FakeNotifier:
    def __init__(self):
        self.messages = []

    def send(self, text):
        self.messages.append(text)


def _mk(symbol="GUA"):
    filters = {symbol: SymbolFilters(
        symbol=symbol, tickSize="0.0000001", stepSize="1", minQty="1", minNotional="5",
    )}
    engine = StrategyEngine(symbol)
    deal = Deal(
        kind=DealKind.FIRST, entry_price=D("0.0027500"), qty=D("183543"),
        entry_order_id=100, entry_candle_close_time=1_797_412_000_000,
        profit_level=D("0.00279125"), loss_level=D("0.00273075"),
        entry_fee=D("0.25237162"),
    )
    engine.state.deals[DealKind.FIRST.value] = deal
    return filters, engine, deal


def _exit_action(deal, t):
    return EngineAction(
        kind=DealKind.FIRST, is_entry=False, ref_price=D("0.0031500"),
        candle_close_time=t, exit_reason=ExitReason.PROFIT, deal=deal,
    )


def test_partial_exit_keeps_residual_deal():
    """Выход исполнился на 60950 из 183543 — остаток в сделке, комиссии пропорционально."""
    filters, engine, deal = _mk()
    ex = FakeExchange(
        D("5000"),
        responses={101: (D("0.0031500"), D("0.34836787"))},
        fill_qty=D("60950"),
    )
    notifier = FakeNotifier()
    executor = Executor(
        exchange=ex, notifier=notifier, engines={"GUA": engine},
        filters=filters, position_fraction=D("0.1"), on_state_change=lambda: None,
    )
    t = 1_797_412_700_000
    engine.state.deals.pop(DealKind.FIRST.value)  # движок снял при решении
    executor.execute("GUA", _exit_action(deal, t))

    residual = engine.state.deals[DealKind.FIRST.value]
    assert residual.qty == D("122593")
    # комиссия входа разделена: 60950/183543 и 122593/183543, сумма — исходная
    assert residual.entry_fee + D("0.08380625") == D("0.25237162")
    # уровни от той же цены входа — не пересчитаны
    assert residual.profit_level == deal.profit_level
    assert residual.loss_level == deal.loss_level
    assert residual.entry_candle_close_time == deal.entry_candle_close_time
    # пауза 20 минут поставлена
    assert residual is not None
    assert engine.state.pause_until >= t + 20 * 60 * 1000
    # отчёт по исполненной части ушёл
    assert any("выход — прибыль" in m for m in notifier.messages)
    assert any("частично 60950/183543" in m for m in notifier.messages)


def test_partial_exit_dust_residual_dropped():
    """Остаток ниже минимума биржи — сделка закрывается целиком (пыль)."""
    filters, engine, deal = _mk()
    ex = FakeExchange(
        D("5000"),
        responses={101: (D("0.0031500"), D("0.10"))},
        fill_qty=D("183542"),  # остаток 1 шт × 0.00315 = ниже minNotional 5
    )
    executor = Executor(
        exchange=ex, notifier=FakeNotifier(), engines={"GUA": engine},
        filters=filters, position_fraction=D("0.1"), on_state_change=lambda: None,
    )
    t = 1_797_412_700_000
    engine.state.deals.pop(DealKind.FIRST.value)
    executor.execute("GUA", _exit_action(deal, t))
    assert engine.state.deals == {}
    assert engine.state.pause_until >= t + 20 * 60 * 1000


def test_exit_reduce_only_rejected_removes_deal_and_pauses():
    """-2022 (закрыто вне бота): сделка снята, пауза, повторов нет."""
    filters, engine, deal = _mk()
    err = BinanceError("(-2022, 'ReduceOnly Order is rejected.')")
    setattr(err, "error_message", "(-2022, 'ReduceOnly Order is rejected.')")
    ex = FakeExchange(D("5000"), sell_error=err)
    notifier = FakeNotifier()
    executor = Executor(
        exchange=ex, notifier=notifier, engines={"GUA": engine},
        filters=filters, position_fraction=D("0.1"), on_state_change=lambda: None,
    )
    t = 1_797_412_700_000
    engine.state.deals.pop(DealKind.FIRST.value)
    executor.execute("GUA", _exit_action(deal, t))

    assert engine.state.deals == {}                      # сделка снята
    assert engine.state.pause_until >= t + 20 * 60 * 1000  # пауза 20 минут
    assert ex.sold == []                                 # повторов продажи не было
    assert any("вне бота" in m for m in notifier.messages)
