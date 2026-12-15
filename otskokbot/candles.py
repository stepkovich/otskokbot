"""Хранилище закрытых минутных свечей: последние 24 часа на каждую монету.

Хранит дек закрытых свечей (не более 1440 = 24 часа).
Дно суток считается по минимуму low за хранимые свечи.
Сигнал — по закрытиям: close[-1] против close[-6] (5 минут назад).
"""

from collections import deque
from decimal import Decimal
from typing import Deque, List, Optional, Tuple

from .models import Candle

MAX_CANDLES = 1440  # 24 часа минутных свечей


class CandleStore:
    """Кольцевой буфер закрытых свечей одного символа."""

    def __init__(self, symbol: str) -> None:
        self.symbol = symbol
        self._candles: Deque[Candle] = deque(maxlen=MAX_CANDLES)

    def __len__(self) -> int:
        return len(self._candles)

    @property
    def last(self) -> Optional[Candle]:
        return self._candles[-1] if self._candles else None

    def append_closed(self, candle: Candle) -> bool:
        """Добавить закрытую свечу из WebSocket. Дубликаты пропускаются.

        Возвращает True, если свеча новая.
        """
        if self._candles and candle.open_time <= self._candles[-1].open_time:
            return False
        self._candles.append(candle)
        return True

    def merge_history(self, candles: List[Candle]) -> None:
        """Влить историю из REST (тёплый старт): отсортировать, убрать дубликаты.

        Вызывается на старте до начала обработки стратегией.
        """
        if not candles:
            return
        by_time = {c.open_time: c for c in self._candles}
        for c in candles:
            by_time[c.open_time] = c
        ordered = [by_time[t] for t in sorted(by_time)]
        self._candles.clear()
        self._candles.extend(ordered[-MAX_CANDLES:])

    def context(self, candle: Candle) -> Tuple[Optional[Decimal], Optional[Decimal]]:
        """Контекст только что закрытой свечи: (prev_close, low_24h).

        Свеча должна быть уже добавлена. prev_close — закрытие предыдущей свечи
        (для определения зелёной). low_24h — минимум low за хранимые 24 часа
        включая текущую свечу.
        """
        low_24h = min((c.low for c in self._candles), default=None)
        prev_close = None
        if len(self._candles) >= 2 and self._candles[-1].open_time == candle.open_time:
            prev_close = self._candles[-2].close
        return prev_close, low_24h

    def close_5m_ago(self) -> Optional[Decimal]:
        """Закрытие свечи 5 минут назад (6-я с конца), либо None."""
        if len(self._candles) < 6:
            return None
        return self._candles[-6].close
