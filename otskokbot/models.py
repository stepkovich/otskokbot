"""Модели бота (стиль — по образцу models модуля SDK).

Все цены и количества — Decimal (строки из ответов биржи конвертируются
без потерь).
"""

from decimal import Decimal
from typing import Dict, Optional

from pydantic import BaseModel, Field

from .enums import DealKind, ExitReason


class Candle:
    """Закрытая секундная свеча, собранная из aggTrade.

    Лёгкий класс со слотами: таких свечей тысячи в секунду, pydantic тут
    не нужен. Используется и бектестом (там свечи минутные, но той же формы).
    """

    __slots__ = ("open_time", "open", "high", "low", "close", "close_time")

    def __init__(
        self,
        open_time: int,
        open: Decimal,
        high: Decimal,
        low: Decimal,
        close: Decimal,
        close_time: int,
    ) -> None:
        self.open_time = open_time
        self.open = open
        self.high = high
        self.low = low
        self.close = close
        self.close_time = close_time

    def __repr__(self) -> str:  # pragma: no cover - отладка
        return (
            f"Candle({self.open_time}, o={self.open}, h={self.high}, "
            f"l={self.low}, c={self.close})"
        )


class SymbolFilters(BaseModel):
    """Торговые фильтры символа с биржи (exchangeInfo)."""

    symbol: str
    tick_size: Decimal = Field(alias="tickSize")
    step_size: Decimal = Field(alias="stepSize")
    min_qty: Decimal = Field(alias="minQty")
    min_notional: Decimal = Field(alias="minNotional")

    model_config = {"populate_by_name": True}


class Fill(BaseModel):
    """Исполненный ордер по ответу биржи."""

    order_id: int
    qty: Decimal
    avg_price: Decimal
    fee: Decimal = Decimal("0")


class Deal(BaseModel):
    """Активная сделка (вход). Границы выхода — по оригиналу, у каждой свои."""

    kind: DealKind
    entry_price: Decimal  # фактическая средняя цена входа (ответ биржи)
    qty: Decimal
    entry_order_id: int
    entry_candle_close_time: int  # время закрытия свечи входа (мс)
    profit_level: Decimal  # первый вход: +1,5%; каскад: +2%
    loss_level: Decimal  # первый вход: -0,7%; каскад: -1%
    entry_fee: Decimal = Decimal("0")


class EngineAction(BaseModel):
    """Решение движка по закрытой свече (или по таймеру тайм-аута)."""

    kind: DealKind  # первый / второй вход
    is_entry: bool  # True — вход, False — выход
    ref_price: Decimal  # цена закрытия свечи, по которой принимается решение
    candle_close_time: int  # время закрытия свечи, породившей действие (мс)
    exit_reason: Optional[ExitReason] = None
    deal: Optional[Deal] = None  # для выхода — данные закрываемой сделки


class CoinState(BaseModel):
    """Полное состояние монеты для персиста (state.json)."""

    first_signal_time: Optional[int] = None  # close time сигнальной свечи первого входа цикла
    cascade_done: bool = False  # второй вход в текущем цикле уже сделан
    deals: Dict[str, Deal] = Field(default_factory=dict)  # kind.value -> Deal
    pause_until: int = 0  # пауза входов до этого времени (мс, время выхода + 20 мин)


class TradeRecord(BaseModel):
    """Запись о сделке для лога/телеграма (после выхода)."""

    symbol: str
    kind: DealKind
    exit_reason: ExitReason
    entry_price: Decimal
    exit_price: Decimal
    qty: Decimal
    entry_fee: Decimal
    exit_fee: Decimal
    result_pct: Decimal  # чистый результат в % с комиссиями биржи

    def telegram_text(self) -> str:
        return (
            f"{self.symbol}: {self.kind.value} вход, выход — {self.exit_reason.value}\n"
            f"вход {self.entry_price} / выход {self.exit_price} "
            f"(qty {self.qty})\n"
            f"комиссии: {self.entry_fee + self.exit_fee} USDT\n"
            f"результат: {self.result_pct}%"
        )


def quantize_qty_floor(qty_raw: Decimal, step: Decimal) -> Decimal:
    """Округление количества ВНИЗ до шага биржи (не больше расчётного)."""
    steps = (qty_raw / step).to_integral_value(rounding="ROUND_FLOOR")
    return steps * step


def compute_result_pct(
    entry_price: Decimal,
    exit_price: Decimal,
    qty: Decimal,
    entry_fee: Decimal,
    exit_fee: Decimal,
) -> Decimal:
    """Чистый результат сделки в % (с комиссиями по ответу биржи).

    result = (выручка - комиссия_выхода - затраты - комиссия_входа)
             / (затраты + комиссия_входа) * 100
    """
    entry_cost = entry_price * qty
    exit_proceeds = exit_price * qty
    net = exit_proceeds - exit_fee - entry_cost - entry_fee
    return (net / (entry_cost + entry_fee) * Decimal(100)).quantize(Decimal("0.01"))
