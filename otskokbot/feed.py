"""Питание стратегии: секундные свечи из aggTrade по WebSocket.

Оригинальное исследование работало на секундных свечах, а у Binance
фьючерсные 1s-свечи не публикуются (ни REST, ни WS) — поэтому бот строит
их сам из тиков aggTrade: каждый тик даёт цену, секунда — свечу.
Это та же гранулярность, что была в исследовании; при необходимости
(«даже мельче можно») решения принимаются в момент закрытия секунды.

Секунды без сделок свечи не образуют (как в архивах Binance): цена
не двигалась, проверять нечего. Ссылка «закрытие 5 минут назад» —
последнее известное закрытие не позже (текущее время − 5 минут),
т.е. по паузам в торговле цена просто переносится вперёд.

Тёплый старт: REST-минутки (закрытия последних минут) засеиваются как
опорные точки, чтобы сигнал был возможен сразу после запуска.
"""

from collections import deque
from decimal import Decimal
from typing import Deque, List, Optional, Tuple

from .models import Candle
from .strategy import LOOKBACK_MS

# Держим чуть больше 5 минут истории: 330 секунд с запасом
KEEP_SECONDS = 330


class _Bucket:
    """Формирующаяся свеча текущей секунды (последний тик = close)."""

    __slots__ = ("sec", "open", "high", "low", "close")

    def __init__(self, sec: int, price: Decimal) -> None:
        self.sec = sec
        self.open = self.high = self.low = self.close = price

    def update(self, price: Decimal) -> None:
        if price > self.high:
            self.high = price
        elif price < self.low:
            self.low = price
        self.close = price

    def to_candle(self) -> Candle:
        return Candle(
            open_time=self.sec * 1000,
            open=self.open,
            high=self.high,
            low=self.low,
            close=self.close,
            close_time=self.sec * 1000 + 999,
        )


class SecondFeed:
    """Секундные свечи одного символа + опора «5 минут назад».

    on_trade вызывается из колбэка WS-стрима (единственный писатель),
    ref_close_5m_ago / seed — при старте; последнее известное закрытие
    читается таймером бота из любого потока (атомарное чтение атрибута).
    """

    def __init__(self, symbol: str) -> None:
        self.symbol = symbol
        self._candles: Deque[Candle] = deque(maxlen=KEEP_SECONDS)
        self._bucket: Optional[_Bucket] = None
        self.last_close: Optional[Decimal] = None

    def __len__(self) -> int:
        return len(self._candles)

    def on_trade(self, price: Decimal, ts_ms: int) -> Optional[Candle]:
        """Тик aggTrade. Если секунда сменилась — закрыть прошлую свечу.

        Возвращает закрытую свечу (или None). Тики с временем старше
        текущей секунды игнорируются (дубликаты после переподключения).
        """
        sec = ts_ms // 1000
        closed: Optional[Candle] = None

        if self._bucket is None:
            self._bucket = _Bucket(sec, price)
        elif sec > self._bucket.sec:
            closed = self._bucket.to_candle()
            self._candles.append(closed)
            self._bucket = _Bucket(sec, price)
        elif sec < self._bucket.sec:
            return None  # устаревший тик

        self._bucket.update(price)
        self.last_close = price
        return closed

    def ref_close_5m_ago(self, now_close_time_ms: int) -> Optional[Decimal]:
        """Последнее закрытие не позже (now − 5 минут), либо None.

        Свечи в деке упорядочены по времени, идём с конца и берём
        первую, попавшую в окно. Текущая (только что закрытая) свеча
        в окно не попадает: она ровно на 5 минут позже опоры.
        """
        threshold = now_close_time_ms - LOOKBACK_MS
        for candle in reversed(self._candles):
            if candle.close_time <= threshold:
                return candle.close
        return None

    def seed(self, closes: List[Tuple[int, Decimal]]) -> None:
        """Тёплый старт: засеять опорные закрытия (REST-минутки).

        Каждой минутной точке соответствует псевдосвеча o=h=l=c=close.
        Вызывается до подключения WS, конкурентного доступа нет.
        """
        self._candles.clear()
        for close_time_ms, close in closes:
            self._candles.append(Candle(
                open_time=close_time_ms - 999,
                open=close,
                high=close,
                low=close,
                close=close,
                close_time=close_time_ms,
            ))
        if closes and self.last_close is None:
            self.last_close = closes[-1][1]
