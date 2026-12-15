"""Движок стратегии «Отскок» — автомат состояния на каждую монету.

Конфигурация — ОРИГИНАЛЬНАЯ из исследования (docs/промт_бот_отскок_оригинал_из_чата.md),
выбрана владельцем 2026-12-16: «делаем всё как в оригинале», единственное
отклонение — монеты (все фьючерсы USDT-M Binance, а не 10 из исследования).
Фильтры «зелёная свеча» и «дно суток» НЕ используются — по замерам именно они
давали 0 входов (см. ПАМЯТЬ_ПРОЕКТА.md); прибыльной в исследовании была
конфигурация с входом сразу по сигналу.

Логика работает на СВЕТЯХ ЛЮБОЙ ГРАНУЛЯРНОСТИ (секундные из aggTrade в бою,
минутные в бектесте): все тайминги — по времени закрытия свечей, а не по
их счёту.

Сигнал: закрытие текущей свечи упало на 4% и больше относительно закрытия
5 минут назад (по закрытиям, не по максимумам/минимумам).

Вход — СРАЗУ по сигнальной свече (первый вход). Час сигнала (UTC) не 12,
14, 15, 21. Пауза 20 минут после выхода блокирует только новые первые
входы.

Второй вход (каскад): повторный сигнал в течение 30 минут от СИГНАЛА
первого входа — второй вход в тот же обвал (в том числе после закрытия
первой сделки; пауза каскад не блокирует). Один первый вход и один
второй в монете за цикл.

Выход (у каждой сделки свои границы, проверка по каждой закрытой свече):
- первый вход: +1,5% прибыль / -0,7% убыток, 15 минут;
- каскад: +2% / -1%, 15 минут;
- максимум свечи >= уровень прибыли — прибыль; минимум свечи <= уровень
  убытка — убыток; оба касания в одной свече — убыток (пессимистично);
- ни того ни другого за 15 минут — выход по закрытию свечи, на которой
  истёк тайм-аут (в бою дублируется таймером, если сделки не торгуются).

Уровни выхода считаются от ФАКТИЧЕСКОЙ цены входа (ответ биржи —
единственный источник правды).
"""

import logging
from decimal import Decimal
from typing import List, Optional

from .enums import CoinPhase, DealKind, ExitReason
from .models import Candle, CoinState, Deal, EngineAction

logger = logging.getLogger(__name__)

# Константы оригинала исследования
DROP_PCT = Decimal("4")                  # падение 4% и больше за 5 минут
LOOKBACK_MS = 5 * 60 * 1000              # окно сигнала — 5 минут
CASCADE_WINDOW_MS = 30 * 60 * 1000        # второй сигнал в течение 30 минут от первого
EXIT_TIMEOUT_MS = 15 * 60 * 1000         # выход по времени через 15 минут
EXIT_PAUSE_MS = 20 * 60 * 1000           # пауза после выхода — 20 минут
BLOCKED_HOURS_UTC = {12, 14, 15, 21}      # часы без отскока

# Границы выхода
PROFIT_FIRST = Decimal("1.015")   # первый вход: +1,5%
LOSS_FIRST = Decimal("0.993")     # первый вход: -0,7%
PROFIT_CASCADE = Decimal("1.02")   # каскад: +2%
LOSS_CASCADE = Decimal("0.99")    # каскад: -1%


class StrategyEngine:
    """Автомат состояния одной монеты. Чистая логика без I/O.

    Обрабатывает закрытые свечи (и таймер) и возвращает действия
    (вход/выход). Исполнитель превращает действия в ордера и сообщает
    результаты через on_fill / on_exit_fill / on_order_failed.
    """

    def __init__(self, symbol: str, state: Optional[CoinState] = None) -> None:
        self.symbol = symbol
        self.state = state or CoinState()

    # ------------------------------------------------------------------ #
    #  Фаза — вычисляемая (активные сделки + пауза)
    # ------------------------------------------------------------------ #

    @property
    def phase(self) -> CoinPhase:
        st = self.state
        first = DealKind.FIRST.value in st.deals
        cascade = DealKind.CASCADE.value in st.deals
        if first and cascade:
            return CoinPhase.ACTIVE_FIRST_AND_CASCADE
        if first:
            return CoinPhase.ACTIVE_FIRST
        if cascade:
            return CoinPhase.ACTIVE_CASCADE
        if st.pause_until > 0:
            return CoinPhase.PAUSED
        return CoinPhase.IDLE

    # ------------------------------------------------------------------ #
    #  Проверки
    # ------------------------------------------------------------------ #

    @staticmethod
    def _hour_ok(candle_close_time_ms: int) -> bool:
        """Час сигнала (UTC) не 12, 14, 15, 21."""
        return (candle_close_time_ms // 3_600_000) % 24 not in BLOCKED_HOURS_UTC

    @staticmethod
    def _is_drop_signal(close: Decimal, close_5m_ago: Decimal) -> bool:
        """Падение 4% и больше за 5 минут по ценам закрытия."""
        return close <= close_5m_ago * (Decimal(1) - DROP_PCT / Decimal(100))

    @staticmethod
    def _exit_reason(deal: Deal, candle: Candle) -> Optional[ExitReason]:
        """Границы выхода по закрытой свече + тайм-аут по времени.

        Пессимистично при двойном касании, тайм-аут — по часам
        (close_time - entry_close_time >= 15 минут).
        """
        profit_hit = candle.high >= deal.profit_level
        loss_hit = candle.low <= deal.loss_level
        if profit_hit and loss_hit:
            return ExitReason.LOSS
        if profit_hit:
            return ExitReason.PROFIT
        if loss_hit:
            return ExitReason.LOSS
        if candle.close_time - deal.entry_candle_close_time >= EXIT_TIMEOUT_MS:
            return ExitReason.TIMEOUT
        return None

    # ------------------------------------------------------------------ #
    #  Главная точка: закрытая свеча
    # ------------------------------------------------------------------ #

    def process_closed_candle(
        self,
        candle: Candle,
        close_5m_ago: Optional[Decimal],
    ) -> List[EngineAction]:
        """Обработать закрытую свечу, вернуть список действий.

        Сначала выходы (по этой свече), затем сигнал (вход сразу).
        """
        actions: List[EngineAction] = []
        st = self.state
        now = candle.close_time

        # 1) Выходы по активным сделкам (свеча входа не проверяется:
        #    её максимум/минимум были до входа)
        for kind_value in list(st.deals.keys()):
            deal = st.deals[kind_value]
            if candle.close_time <= deal.entry_candle_close_time:
                continue
            reason = self._exit_reason(deal, candle)
            if reason is not None:
                actions.append(EngineAction(
                    kind=deal.kind, is_entry=False, ref_price=candle.close,
                    candle_close_time=now, exit_reason=reason, deal=deal,
                ))
                st.deals.pop(kind_value, None)
                st.pause_until = max(st.pause_until, now + EXIT_PAUSE_MS)

        # 2) Сигнал падения 4% за 5 минут
        if close_5m_ago is not None and self._is_drop_signal(candle.close, close_5m_ago):
            actions.extend(self._on_signal(candle))

        return actions

    # ------------------------------------------------------------------ #
    #  Таймер тайм-аута (нет сделок по монете — свеча не закрывается)
    # ------------------------------------------------------------------ #

    def process_timeout(self, now_ms: int, ref_price: Optional[Decimal]) -> List[EngineAction]:
        """Выход по времени для сделок, чей 15-минутный срок истёк.

        Вызывается таймером бота (например, когда по монете нет сделок
        и секундные свечи не закрываются). Цена — последнее известное
        закрытие; фактическая цена выхода — ответ биржи.
        """
        actions: List[EngineAction] = []
        st = self.state
        for kind_value in list(st.deals.keys()):
            deal = st.deals[kind_value]
            if now_ms - deal.entry_candle_close_time < EXIT_TIMEOUT_MS:
                continue
            actions.append(EngineAction(
                kind=deal.kind, is_entry=False,
                ref_price=ref_price if ref_price is not None else deal.entry_price,
                candle_close_time=now_ms, exit_reason=ExitReason.TIMEOUT, deal=deal,
            ))
            st.deals.pop(kind_value, None)
            st.pause_until = max(st.pause_until, now_ms + EXIT_PAUSE_MS)
        return actions

    # ------------------------------------------------------------------ #
    #  Сигнал — вход сразу
    # ------------------------------------------------------------------ #

    def _on_signal(self, candle: Candle) -> List[EngineAction]:
        st = self.state
        now = candle.close_time
        in_window = (
            st.first_signal_time is not None
            and now <= st.first_signal_time + CASCADE_WINDOW_MS
        )

        if st.deals:
            # Активные сделки: возможен только каскад (первая ещё открыта,
            # второй вход ещё не делался, сигнал в 30-минутном окне).
            if (
                in_window
                and not st.cascade_done
                and DealKind.FIRST.value in st.deals
                and self._hour_ok(now)
            ):
                st.cascade_done = True
                logger.info("%s: каскадный сигнал — второй вход сразу", self.symbol)
                return [EngineAction(
                    kind=DealKind.CASCADE, is_entry=True,
                    ref_price=candle.close, candle_close_time=now,
                )]
            return []

        # Сделок нет. Второй вход того же обвала (первая сделка закрыта,
        # окно 30 минут ещё живо, каскад ещё не делался) — пауза не блокирует.
        if in_window and not st.cascade_done:
            if self._hour_ok(now):
                st.cascade_done = True
                logger.info("%s: каскадный сигнал после выхода первой — второй вход", self.symbol)
                return [EngineAction(
                    kind=DealKind.CASCADE, is_entry=True,
                    ref_price=candle.close, candle_close_time=now,
                )]
            return []

        # Новый цикл — первый вход (не в паузе, час разрешён).
        if now < st.pause_until:
            return []
        if not self._hour_ok(now):
            logger.info("%s: сигнал в запрещённый час UTC — пропуск", self.symbol)
            return []
        st.first_signal_time = now
        st.cascade_done = False
        logger.info("%s: сигнал падения 4%%/5мин — первый вход сразу", self.symbol)
        return [EngineAction(
            kind=DealKind.FIRST, is_entry=True,
            ref_price=candle.close, candle_close_time=now,
        )]

    # ------------------------------------------------------------------ #
    #  Обратные вызовы исполнителя
    # ------------------------------------------------------------------ #

    @staticmethod
    def build_deal(kind: DealKind, fill, entry_candle_close_time: int) -> Deal:
        """Создать сделку по фактическому исполнению (цена входа — ответ биржи)."""
        profit_k, loss_k = (
            (PROFIT_FIRST, LOSS_FIRST) if kind is DealKind.FIRST else (PROFIT_CASCADE, LOSS_CASCADE)
        )
        return Deal(
            kind=kind,
            entry_price=fill.avg_price,
            qty=fill.qty,
            entry_order_id=fill.order_id,
            entry_candle_close_time=entry_candle_close_time,
            profit_level=fill.avg_price * profit_k,
            loss_level=fill.avg_price * loss_k,
            entry_fee=fill.fee,
        )

    def on_fill(self, kind: DealKind, fill, entry_candle_close_time: int) -> None:
        """Вход исполнен — создать сделку по фактической цене."""
        self.state.deals[kind.value] = self.build_deal(kind, fill, entry_candle_close_time)
        logger.info(
            "%s: %s вход исполнен, цена=%s qty=%s",
            self.symbol, kind.value, fill.avg_price, fill.qty,
        )

    def on_exit_fill(self, kind: DealKind, exit_candle_close_time: int) -> None:
        """Выход исполнен — зафиксировать паузу 20 минут."""
        st = self.state
        st.pause_until = max(st.pause_until, exit_candle_close_time + EXIT_PAUSE_MS)
        logger.info("%s: выход %s исполнен, пауза до %s", self.symbol, kind.value, st.pause_until)

    def on_order_failed(self, kind: DealKind) -> None:
        """Вход не исполнен (отказ биржи).

        Первый: цикл сбрасывается — новый сигнал начнёт новый цикл.
        Каскад: сбрасываем cascade_done — сигнал может прийти снова.
        """
        if kind is DealKind.FIRST:
            self.state.first_signal_time = None
            self.state.cascade_done = False
        else:
            self.state.cascade_done = False
        logger.warning("%s: вход (%s) не исполнен", self.symbol, kind.value)
