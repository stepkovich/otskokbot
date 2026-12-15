"""Движок стратегии «Отскок» — автомат состояния на каждую монету.

Логика строго по ТЗ (docs/промт_бот_отскок.md), без индикаторов и усовершенствований.

Сигнал: закрытие текущей минутной свечи упало на 4% и больше относительно
закрытия свечи 5 минут назад (по закрытиям, не по максимумам/минимумам).

Три обязательных фильтра входа:
1. Час сигнала (UTC) не 12, 14, 15, 21.
2. Цена на дне суток: цена закрытия зелёной свечи не выше минимума
   за 24 часа более чем на 0,2%.
3. Подтверждение: не покупать сразу, ждать до 10 минут первую зелёную
   свечу (закрытие выше предыдущего закрытия). Вход по цене закрытия
   этой свечи. Нет зелёной за 10 минут — сделка отменяется.

Второй вход (каскад): повторный сигнал в течение 30 минут от первого
СИГНАЛА — второй вход в тот же обвал тем же способом, границы шире.
Один первый вход и один второй в одной монете.

Выход (у каждой сделки свои границы, проверка по каждой закрытой свече):
- первый вход: +1,5% прибыль / -0,7% убыток, 15 минут;
- каскад: +2% / -1%, 15 минут;
- максимум свечи >= уровень прибыли — прибыль; минимум свечи <= уровень
  убытка — убыток; оба касания в одной свече — убыток (пессимистично);
- ни того ни другого за 15 минут — выход по закрытию 15-й минуты.

После выхода — пауза 20 минут по монете (никаких входов).

Уровни выхода считаются от ФАКТИЧЕСКОЙ цены входа (ответ биржи — единственный
источник правды). К тик-сайзу приводятся величины, отправляемые на биржу.
"""

import logging
from decimal import Decimal
from typing import List, Optional

from .enums import CoinPhase, DealKind, ExitReason
from .models import Candle, CoinState, Deal, EngineAction

logger = logging.getLogger(__name__)

# Константы ТЗ
DROP_PCT = Decimal("4")               # падение 4% и больше
CONFIRM_WINDOW_MS = 10 * 60 * 1000    # ждать зелёную свечу до 10 минут
CASCADE_WINDOW_MS = 30 * 60 * 1000    # второй сигнал в течение 30 минут от первого сигнала
EXIT_TIMEOUT_CANDLES = 15             # выход по времени через 15 минут
EXIT_PAUSE_MS = 20 * 60 * 1000        # пауза после выхода — 20 минут
DAY_LOW_TOLERANCE = Decimal("1.002")  # не выше дна суток более чем на 0,2%
BLOCKED_HOURS_UTC = {12, 14, 15, 21}  # часы без отскока

# Границы выхода
PROFIT_FIRST = Decimal("1.015")   # первый вход: +1,5%
LOSS_FIRST = Decimal("0.993")     # первый вход: -0,7%
PROFIT_CASCADE = Decimal("1.02")   # каскад: +2%
LOSS_CASCADE = Decimal("0.99")    # каскад: -1%


class StrategyEngine:
    """Автомат состояния одной монеты. Чистая логика без I/O.

    Обрабатывает закрытые свечи и возвращает действия (вход/выход).
    Исполнитель превращает действия в ордера и сообщает результаты
    через on_fill / on_exit_fill / on_order_failed.
    """

    def __init__(self, symbol: str, state: Optional[CoinState] = None) -> None:
        self.symbol = symbol
        self.state = state or CoinState()

    # ------------------------------------------------------------------ #
    #  Фаза — вычисляемая (ожидания подтверждения + активные сделки + пауза)
    # ------------------------------------------------------------------ #

    @property
    def phase(self) -> CoinPhase:
        st = self.state
        if st.cascade_wait_deadline is not None:
            return CoinPhase.WAIT_CASCADE
        if st.wait_deadline is not None:
            return CoinPhase.WAIT_FIRST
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
    #  Проверки ТЗ
    # ------------------------------------------------------------------ #

    @staticmethod
    def _hour_ok(candle_close_time_ms: int) -> bool:
        """Фильтр 1: время сигнала не 12:00, 14:00, 15:00, 21:00 UTC."""
        return (candle_close_time_ms // 3_600_000) % 24 not in BLOCKED_HOURS_UTC

    @staticmethod
    def _is_drop_signal(close: Decimal, close_5m_ago: Decimal) -> bool:
        """Падение 4% и больше за 5 минут по ценам закрытия."""
        return close <= close_5m_ago * (Decimal(1) - DROP_PCT / Decimal(100))

    @staticmethod
    def _is_green(candle: Candle, prev_close: Decimal) -> bool:
        """Зелёная свеча: закрытие выше предыдущего закрытия."""
        return candle.close > prev_close

    @staticmethod
    def _at_day_low(price: Decimal, low_24h: Decimal) -> bool:
        """Фильтр 2: цена не выше минимума 24 часов более чем на 0,2%."""
        return price <= low_24h * DAY_LOW_TOLERANCE

    def _is_paused(self, now_ms: int) -> bool:
        return now_ms < self.state.pause_until

    @staticmethod
    def _exit_reason(deal: Deal, candle: Candle) -> Optional[ExitReason]:
        """Границы выхода по закрытой свече (пессимистично при двойном касании)."""
        profit_hit = candle.high >= deal.profit_level
        loss_hit = candle.low <= deal.loss_level
        if profit_hit and loss_hit:
            return ExitReason.LOSS
        if profit_hit:
            return ExitReason.PROFIT
        if loss_hit:
            return ExitReason.LOSS
        if deal.candles_seen >= EXIT_TIMEOUT_CANDLES:
            return ExitReason.TIMEOUT
        return None

    # ------------------------------------------------------------------ #
    #  Главная точка: закрытая свеча
    # ------------------------------------------------------------------ #

    def process_closed_candle(
        self,
        candle: Candle,
        prev_close: Optional[Decimal],
        low_24h: Optional[Decimal],
        close_5m_ago: Optional[Decimal],
    ) -> List[EngineAction]:
        """Обработать закрытую свечу, вернуть список действий."""
        actions: List[EngineAction] = []
        st = self.state
        now = candle.close_time

        # 1) Дедлайны подтверждений: зелёной свечи нет за 10 минут — отмена
        if st.wait_deadline is not None and now > st.wait_deadline:
            st.wait_deadline = None
            st.first_signal_time = None
            logger.info("%s: зелёной свечи за 10 минут нет — вход отменён", self.symbol)
        if st.cascade_wait_deadline is not None and now > st.cascade_wait_deadline:
            st.cascade_wait_deadline = None
            logger.info("%s: каскадного подтверждения за 10 минут нет — отмена", self.symbol)

        # 2) Сигнал падения 4% за 5 минут
        if close_5m_ago is not None and self._is_drop_signal(candle.close, close_5m_ago):
            self._on_signal(candle)

        # 3) Подтверждение зелёной свечей (вход):
        #    — первый вход только вне паузы;
        #    — каскадный вход — это продолжение ТЕКУЩЕГО обвала, пауза его не
        #      блокирует (иначе второй вход по ТЗ был бы невозможен: при
        #      продолжении падения первая сделка всегда закрывается по стопу,
        #      включая паузу 20 минут, и подтверждение каскада умерло бы в паузе).
        if (
            prev_close is not None
            and low_24h is not None
            and self._is_green(candle, prev_close)
            and self._at_day_low(candle.close, low_24h)
        ):
            if (
                st.wait_deadline is not None
                and now > st.wait_deadline - CONFIRM_WINDOW_MS
                and not self._is_paused(now)
            ):
                actions.append(EngineAction(
                    kind=DealKind.FIRST, is_entry=True, ref_price=candle.close,
                    candle_close_time=now,
                ))
                st.wait_deadline = None
            elif (
                st.cascade_wait_deadline is not None
                and now > st.cascade_wait_deadline - CONFIRM_WINDOW_MS
            ):
                actions.append(EngineAction(
                    kind=DealKind.CASCADE, is_entry=True, ref_price=candle.close,
                    candle_close_time=now,
                ))
                st.cascade_wait_deadline = None
                st.cascade_done = True

        # 4) Выходы по активным сделкам
        for kind_value in list(st.deals.keys()):
            deal = st.deals[kind_value]
            if candle.close_time > deal.entry_candle_close_time:
                deal.candles_seen += 1
                reason = self._exit_reason(deal, candle)
                if reason is not None:
                    actions.append(EngineAction(
                        kind=deal.kind, is_entry=False, ref_price=candle.close,
                        candle_close_time=now, exit_reason=reason, deal=deal,
                    ))
                    st.deals.pop(kind_value, None)
                    st.pause_until = max(st.pause_until, candle.close_time + EXIT_PAUSE_MS)

        return actions

    # ------------------------------------------------------------------ #
    #  Сигнал
    # ------------------------------------------------------------------ #

    def _on_signal(self, candle: Candle) -> None:
        """Обработка сигнала «падение 4% за 5 минут» по закрытой свече.

        Пауза после выхода блокирует только НОВЫЕ первые входы (новые циклы);
        каскадный сигнал текущего обвала паузой не блокируется (см. комментарий
        в process_closed_candle).
        """
        st = self.state
        now = candle.close_time

        if st.wait_deadline is not None:
            return  # уже ждём подтверждение первого сигнала этого обвала

        if st.cascade_wait_deadline is not None:
            return  # уже ждём каскадное подтверждение

        in_window = (
            st.first_signal_time is not None
            and now <= st.first_signal_time + CASCADE_WINDOW_MS
        )

        if st.deals:
            # Есть активные сделки: каскад возможен, только если второй вход ещё
            # не делался и сигнал пришёл в течение 30 минут от первого сигнала.
            if in_window and not st.cascade_done and DealKind.FIRST.value in st.deals:
                if not self._hour_ok(now):
                    logger.info("%s: каскадный сигнал в запрещённый час UTC — пропуск", self.symbol)
                    return
                st.cascade_wait_deadline = now + CONFIRM_WINDOW_MS
                logger.info("%s: каскадный сигнал (30 мин от первого) — ждём зелёную свечу", self.symbol)
            return  # прочие сигналы при активных сделках ничего не создают

        # Сделок нет. Внутри 30-минутного окна каскада второй вход ещё возможен —
        # по ТЗ сигнал в течение 30 минут от первого сигнала и есть второй вход
        # (даже если первая сделка уже закрылась — обвал продолжается).
        if in_window and not st.cascade_done and st.first_signal_time is not None:
            if not self._hour_ok(now):
                return
            st.cascade_wait_deadline = now + CONFIRM_WINDOW_MS
            logger.info("%s: каскадный сигнал после выхода первой сделки — ждём зелёную свечу", self.symbol)
            return

        # Новый цикл: первый сигнал (в паузе после выхода — не входить снова сразу)
        if self._is_paused(now):
            return
        if not self._hour_ok(now):
            logger.info("%s: сигнал в запрещённый час UTC — пропуск", self.symbol)
            return
        st.first_signal_time = now
        st.wait_deadline = now + CONFIRM_WINDOW_MS
        st.cascade_done = False
        logger.info("%s: сигнал падения 4%%/5мин — ждём зелёную свечу до 10 минут", self.symbol)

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
        """Вход не исполнен (отказ биржи) — цикл сможет повториться новым сигналом."""
        if kind is DealKind.CASCADE:
            self.state.cascade_done = False  # каскадный сигнал может прийти снова
        logger.warning("%s: вход (%s) не исполнен", self.symbol, kind.value)
