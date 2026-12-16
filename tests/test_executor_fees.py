"""Тесты комиссий исполнителя: точная привязка к ордеру (userTrades).

Регресс найден на логах демонета 2026-12-16 (CATIUSDT): комиссии
считались окнами income history — каскадный вход через секунду после
первого подтягивал комиссию первого входа, а выход — вообще все
комиссии монеты за 8 часов. В отчётах обеих сделок комиссии были
завышены (0.752 вместо 0.502 и 1.007 вместо 0.505 USDT), результаты
занижены. Теперь комиссия каждого ордера — свой запрос к бирже
(userTrades, фильтр по orderId), числа ниже — реальные из тех логов.
"""

import sys
from decimal import Decimal
from types import SimpleNamespace

sys.path.insert(0, "/home/z/my-project")

from otskokbot.enums import DealKind, ExitReason
from otskokbot.executor import Executor
from otskokbot.exchange import BinanceFutures
from otskokbot.models import EngineAction, Fill, SymbolFilters
from otskokbot.strategy import StrategyEngine

D = Decimal

# Реальные комиссии четырёх ордеров CATIUSDT из логов 2026-12-16 06:02 UTC
FEE_E1 = D("0.24998872")  # первый вход
FEE_E2 = D("0.24981528")  # каскадный вход
FEE_X1 = D("0.25214451")  # выход первого
FEE_X2 = D("0.25520638")  # выход каскада


class FakeExchange:
    """Биржа-заглушка: исполнение и комиссия по ордеру заданы заранее."""

    def __init__(self, balance, responses):
        self.balance = balance
        self.responses = responses  # order_id -> (avg_price, fee)
        self._next_id = 101
        self.qty_by_order = {}

    def usdt_balance(self):
        return self.balance

    def _place(self, qty):
        oid = self._next_id
        self._next_id += 1
        self.qty_by_order[oid] = qty
        return SimpleNamespace(order_id=oid)

    def market_buy(self, symbol, qty, reduce_only=False):
        return self._place(qty)

    def market_sell(self, symbol, qty):
        return self._place(qty)

    def query_fill(self, symbol, order_id):
        price, _ = self.responses[order_id]
        return Fill(order_id=order_id, qty=self.qty_by_order[order_id], avg_price=price)

    def order_commission(self, symbol, order_id):
        return self.responses[order_id][1]


class FakeNotifier:
    def __init__(self):
        self.messages = []

    def send(self, text):
        self.messages.append(text)


def _executor(symbol="TST"):
    filters = {symbol: SymbolFilters(
        symbol=symbol, tickSize="0.0001", stepSize="1", minQty="1", minNotional="5",
    )}
    engine = StrategyEngine(symbol)
    exchange = FakeExchange(D("5000"), {
        101: (D("0.0301500"), FEE_E1),  # первый вход
        102: (D("0.0301200"), FEE_E2),  # каскадный вход (через секунду)
        103: (D("0.0304100"), FEE_X1),  # выход первого
        104: (D("0.0307700"), FEE_X2),  # выход каскада
    })
    notifier = FakeNotifier()
    executor = Executor(
        exchange=exchange, notifier=notifier, engines={symbol: engine},
        filters=filters, position_fraction=D("0.1"),
        on_state_change=lambda: None,
    )
    return executor, engine, notifier


def test_fees_are_per_order_not_income_windows():
    """Каскад и выходы: комиссия каждой сделки — только свои ордера."""
    executor, engine, notifier = _executor()
    symbol = "TST"
    t = 1_797_400_000_000

    executor.execute(symbol, EngineAction(
        kind=DealKind.FIRST, is_entry=True,
        ref_price=D("0.0302"), candle_close_time=t,
    ))
    d1 = engine.state.deals[DealKind.FIRST.value]
    assert d1.entry_fee == FEE_E1  # окно входа чистое
    assert d1.qty == D("16556")   # 0.1 * 5000 / 0.0302, вниз по шагу 1

    # каскад через секунду: раньше income-окно захватывало комиссию входа 1
    executor.execute(symbol, EngineAction(
        kind=DealKind.CASCADE, is_entry=True,
        ref_price=D("0.0301"), candle_close_time=t + 1000,
    ))
    d2 = engine.state.deals[DealKind.CASCADE.value]
    assert d2.entry_fee == FEE_E2  # ровно своя комиссия, без FEE_E1

    executor.execute(symbol, EngineAction(
        kind=DealKind.FIRST, is_entry=False, ref_price=D("0.0304"),
        candle_close_time=t + 30_000, exit_reason=ExitReason.PROFIT, deal=d1,
    ))
    executor.execute(symbol, EngineAction(
        kind=DealKind.CASCADE, is_entry=False, ref_price=D("0.0308"),
        candle_close_time=t + 70_000, exit_reason=ExitReason.PROFIT, deal=d2,
    ))

    exits = [m for m in notifier.messages if "выход" in m]
    # сделка 1: комиссии = свой вход + свой выход (0.50213323, а не 0.75194851)
    assert f"комиссии: {FEE_E1 + FEE_X1} USDT" in exits[0]
    # сделка 2: только свои комиссии (0.50502166, а не 1.00715489)
    assert f"комиссии: {FEE_E2 + FEE_X2} USDT" in exits[1]


def test_order_commission_sums_usdt_trades_only():
    """userTrades: сумма commission USDT-сделок ордера, не-USDT пропускается."""
    ex = BinanceFutures.__new__(BinanceFutures)

    class Resp:
        def __init__(self, rows):
            self._rows = rows

        def data(self):
            return self._rows

    class Rest:
        def account_trade_list(self, symbol, order_id, limit):
            assert (symbol, order_id, limit) == ("TST", 5, 1000)
            return Resp([
                SimpleNamespace(commission="0.10", commission_asset="USDT"),
                SimpleNamespace(commission="0.15", commission_asset="USDT"),
                SimpleNamespace(commission="3.00", commission_asset="BNB"),
            ])

    ex._rest = Rest()
    assert ex.order_commission("TST", 5) == D("0.25")


def test_order_commission_empty_after_retries_is_zero():
    """Пустой userTrades после 3 попыток — комиссия 0 (не роняет сделку)."""
    ex = BinanceFutures.__new__(BinanceFutures)
    calls = []

    class Resp:
        def data(self):
            return []

    class Rest:
        def account_trade_list(self, symbol, order_id, limit):
            calls.append(order_id)
            return Resp()

    ex._rest = Rest()
    assert ex.order_commission("TST", 7) == D("0")
    assert len(calls) == 3
