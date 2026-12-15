"""Юнит-тесты логики стратегии «Отскок» (чистая логика, без сети).

Покрывают все правила ТЗ: сигнал, три фильтра, каскад, границы выхода,
паузу, округления и расчёт результата с комиссиями.
"""

import sys
from decimal import Decimal

sys.path.insert(0, "/home/z/my-project")

from otskokbot.candles import CandleStore
from otskokbot.enums import CoinPhase, DealKind, ExitReason
from otskokbot.models import Candle, CoinState, Deal, quantize_qty_up, compute_result_pct
from otskokbot.strategy import (
    CASCADE_WINDOW_MS,
    CONFIRM_WINDOW_MS,
    EXIT_PAUSE_MS,
    StrategyEngine,
)

BASE = 1_700_000_000_000  # выровнено на минуту


def mk(minute, close, high=None, low=None, prev_close_hint=None):
    """Свеча на условной минуте minute с ценой close."""
    t = BASE + minute * 60_000
    c = Decimal(str(close))
    return Candle(
        open_time=t,
        open=Decimal(str(prev_close_hint if prev_close_hint is not None else close)),
        high=Decimal(str(high if high is not None else close)),
        low=Decimal(str(low if low is not None else close)),
        close=c,
        close_time=t + 59_999,
    )


def run(engine, candles, prev_closes, lows, closes5):
    """Прогнать свечи через движок, вернуть все действия."""
    acts = []
    for c, pc, lo, c5 in zip(candles, prev_closes, lows, closes5):
        acts.extend(engine.process_closed_candle(c, pc, lo, c5))
    return acts


# --------------------------------------------------------------------------- #
#  Сигнал
# --------------------------------------------------------------------------- #

def test_signal_4pct_creates_wait():
    eng = StrategyEngine("T")
    c = mk(10, "95.9")  # 100 -> 95.9 = -4.1% за 5 минут
    eng.process_closed_candle(c, prev_close=Decimal("96"), low_24h=Decimal("95"), close_5m_ago=Decimal("100"))
    assert eng.state.wait_deadline is not None
    assert eng.phase == CoinPhase.WAIT_FIRST


def test_no_signal_below_4pct():
    eng = StrategyEngine("T")
    c = mk(10, "96.1")  # -3.9% — не сигнал
    eng.process_closed_candle(c, prev_close=Decimal("96"), low_24h=Decimal("95"), close_5m_ago=Decimal("100"))
    assert eng.state.wait_deadline is None
    assert eng.phase == CoinPhase.IDLE


def test_signal_at_exactly_4pct():
    eng = StrategyEngine("T")
    c = mk(10, "96")  # ровно -4% — сигнал ("4% и больше")
    eng.process_closed_candle(c, prev_close=Decimal("96.5"), low_24h=Decimal("95"), close_5m_ago=Decimal("100"))
    assert eng.state.wait_deadline is not None


# --------------------------------------------------------------------------- #
#  Фильтр 1: часы 12, 14, 15, 21 UTC
# --------------------------------------------------------------------------- #

def test_blocked_hours():
    for hour in (12, 14, 15, 21):
        day = 1_700_000_000_000 // 86_400_000 * 86_400_000  # полночь UTC
        base = day + hour * 3_600_000
        eng = StrategyEngine("T")
        t = base + 10 * 60_000
        c = Candle(open_time=t, open=Decimal("96"), high=Decimal("96"), low=Decimal("96"),
                   close=Decimal("95.9"), close_time=t + 59_999)
        eng.process_closed_candle(c, prev_close=Decimal("96"), low_24h=Decimal("95"),
                                  close_5m_ago=Decimal("100"))
        assert eng.state.wait_deadline is None, f"час {hour} должен блокировать"


def test_allowed_hours():
    for hour in (13, 16, 22, 23):
        day = 1_700_000_000_000 // 86_400_000 * 86_400_000
        base = day + hour * 3_600_000
        eng = StrategyEngine("T")
        t = base + 10 * 60_000
        c = Candle(open_time=t, open=Decimal("96"), high=Decimal("96"), low=Decimal("96"),
                   close=Decimal("95.9"), close_time=t + 59_999)
        eng.process_closed_candle(c, prev_close=Decimal("96"), low_24h=Decimal("95"),
                                  close_5m_ago=Decimal("100"))
        assert eng.state.wait_deadline is not None, f"час {hour} должен быть разрешён"


# --------------------------------------------------------------------------- #
#  Фильтры 2-3: дно суток + зелёная свеча, вход после сигнала
# --------------------------------------------------------------------------- #

def _armed_engine(minute=10):
    eng = StrategyEngine("T")
    c = mk(minute, "95.9")
    eng.process_closed_candle(c, prev_close=Decimal("96"), low_24h=Decimal("95"),
                              close_5m_ago=Decimal("100"))
    assert eng.state.wait_deadline is not None
    return eng


def test_green_candle_at_day_low_enters():
    eng = _armed_engine()
    green = mk(11, "95.5")  # закрытие выше предыдущего закрытия 95.9? нет -> 95.5 < 95.9
    acts = eng.process_closed_candle(green, prev_close=Decimal("95.9"), low_24h=Decimal("95"),
                                     close_5m_ago=Decimal("100"))
    assert acts == []  # 95.5 < 95.9 — свеча не зелёная
    green = mk(12, "96.0")  # зелёная: 96.0 > 95.9, и на дне: 96 <= 95*1.002=95.19? НЕТ
    acts = eng.process_closed_candle(green, prev_close=Decimal("95.9"), low_24h=Decimal("95"),
                                     close_5m_ago=Decimal("100"))
    assert acts == []  # 96 > 95.19 — не на дне суток
    green = mk(13, "95.1")  # зелёная и на дне: 95.1 > 95.0? нет — 95.1 > 95.0 да! зелёная; 95.1 <= 95.19
    acts = eng.process_closed_candle(green, prev_close=Decimal("95.0"), low_24h=Decimal("95"),
                                     close_5m_ago=Decimal("100"))
    assert len(acts) == 1 and acts[0].is_entry and acts[0].kind is DealKind.FIRST


def test_signal_candle_itself_does_not_enter_immediately():
    """Сигнальная свеча зелёная — вход всё равно нельзя: «не покупать сразу»."""
    eng = StrategyEngine("T")
    # падение -4.1%, но закрытие выше предыдущего (96.5 -> 95.9 зелёная в микроотскоке)
    c = mk(10, "95.9")
    acts = eng.process_closed_candle(c, prev_close=Decimal("96.5"), low_24h=Decimal("95"),
                                     close_5m_ago=Decimal("100"))
    assert acts == []  # ждём свечу ПОСЛЕ сигнала
    assert eng.state.wait_deadline is not None


def test_no_green_in_10min_cancels():
    """Красные (и не сигнальные) свечи 10 минут — вход отменяется."""
    eng = _armed_engine()
    # минуты 11..20: красные, без повторного сигнала (94 > 95.9*0.96=92.06)
    for m in range(11, 21):
        c = mk(m, "94.0")
        eng.process_closed_candle(c, prev_close=Decimal("95.9"), low_24h=Decimal("93"),
                                  close_5m_ago=Decimal("95.9"))
    # минута 21: свеча закрывается после дедлайна — ожидание снято
    c = mk(21, "94.0")
    acts = eng.process_closed_candle(c, prev_close=Decimal("94.0"), low_24h=Decimal("93"),
                                     close_5m_ago=Decimal("95.9"))
    assert eng.state.wait_deadline is None
    # зелёная свеча после отмены не даёт входа (ожидание снято)
    assert acts == []
    g = mk(22, "94.5")
    acts = eng.process_closed_candle(g, prev_close=Decimal("94.0"), low_24h=Decimal("94.4"),
                                     close_5m_ago=Decimal("95.9"))
    assert acts == []


def test_green_on_10th_minute_still_enters():
    """Зелёная свеча на 10-й минуте (граничный случай) даёт вход."""
    eng = _armed_engine()
    for m in range(11, 20):
        c = mk(m, "94.0")
        eng.process_closed_candle(c, prev_close=Decimal("95.9"), low_24h=Decimal("93"),
                                  close_5m_ago=Decimal("95.9"))
    # минута 20 = ровно сигнал+10 минут
    c = mk(20, "94.5")
    acts = eng.process_closed_candle(c, prev_close=Decimal("94.0"), low_24h=Decimal("94.4"),
                                     close_5m_ago=Decimal("95.9"))
    assert len(acts) == 1 and acts[0].is_entry


# --------------------------------------------------------------------------- #
#  Выходы: границы первого входа
# --------------------------------------------------------------------------- #

def _engine_with_first_deal(entry_price="95.1", minute=13):
    eng = _armed_engine(minute=10)
    green = mk(minute, entry_price)
    eng.process_closed_candle(green, prev_close=Decimal("95.0"), low_24h=Decimal("95"),
                               close_5m_ago=Decimal("100"))
    fill = type("F", (), {"avg_price": Decimal(entry_price), "qty": Decimal("10"), "order_id": 1, "fee": Decimal("0")})()
    eng.on_fill(DealKind.FIRST, fill, entry_candle_close_time=green.close_time)
    return eng, green


def test_exit_profit_first():
    eng, green = _engine_with_first_deal("95.1")
    # уровень прибыли: 95.1*1.015 = 96.5265
    c = mk(14, "96.6", high="96.7")
    acts = eng.process_closed_candle(c, prev_close=Decimal("95.1"), low_24h=Decimal("95"),
                                     close_5m_ago=Decimal("100"))
    assert len(acts) == 1 and not acts[0].is_entry
    assert acts[0].exit_reason is ExitReason.PROFIT
    assert eng.state.pause_until == green.close_time + EXIT_PAUSE_MS + 60_000  # выход минутой позже


def test_exit_loss_first():
    eng, _ = _engine_with_first_deal("95.1")
    # уровень убытка: 95.1*0.993 = 94.4343
    c = mk(14, "94.4", low="94.3")
    acts = eng.process_closed_candle(c, prev_close=Decimal("95.1"), low_24h=Decimal("94"),
                                     close_5m_ago=Decimal("100"))
    assert acts[0].exit_reason is ExitReason.LOSS


def test_exit_both_touch_is_loss_pessimistic():
    eng, _ = _engine_with_first_deal("95.1")
    c = mk(14, "95.0", high="96.6", low="94.3")  # обе границы в одной свече
    acts = eng.process_closed_candle(c, prev_close=Decimal("95.1"), low_24h=Decimal("94"),
                                     close_5m_ago=Decimal("100"))
    assert acts[0].exit_reason is ExitReason.LOSS


def test_exit_timeout_15_candles():
    eng, _ = _engine_with_first_deal("95.1")
    # 14 свечей внутри границ — без выхода
    for m in range(14, 28):
        c = mk(m, "95.2", high="95.3", low="95.0")
        acts = eng.process_closed_candle(c, prev_close=Decimal("95.2"), low_24h=Decimal("95"),
                                         close_5m_ago=Decimal("100"))
        assert acts == [], f"минута {m} не должна давать выход"
    # 15-я свеча после входа (минута 28) — выход по времени
    c = mk(28, "95.2", high="95.3", low="95.0")
    acts = eng.process_closed_candle(c, prev_close=Decimal("95.2"), low_24h=Decimal("95"),
                                     close_5m_ago=Decimal("100"))
    assert len(acts) == 1 and acts[0].exit_reason is ExitReason.TIMEOUT


def test_entry_candle_not_counted_for_exit():
    """Свеча входа не проверяется на выход (хай до входа)."""
    eng, green = _engine_with_first_deal("95.1")
    # первая свеча ПОСЛЕ входа — уже считается (candles_seen=1)
    c = mk(14, "96.6", high="96.7")
    acts = eng.process_closed_candle(c, prev_close=Decimal("95.1"), low_24h=Decimal("95"),
                                     close_5m_ago=Decimal("100"))
    assert acts and acts[0].exit_reason is ExitReason.PROFIT


# --------------------------------------------------------------------------- #
#  Каскад
# --------------------------------------------------------------------------- #

def test_cascade_entry_and_wider_bounds():
    eng, green = _engine_with_first_deal("95.1")
    # каскадный сигнал в течение 30 минут от первого сигнала
    sig = mk(16, "90.0")
    eng.process_closed_candle(sig, prev_close=Decimal("95"), low_24h=Decimal("90"),
                              close_5m_ago=Decimal("94.5"))  # 90 <= 94.5*0.96=90.72 — сигнал
    assert eng.state.cascade_wait_deadline is not None
    # зелёная свеча на дне — второй вход (90.1 > 90.0 и 90.1 <= 90*1.002=90.18)
    green2 = mk(17, "90.1")
    acts = eng.process_closed_candle(green2, prev_close=Decimal("90.0"), low_24h=Decimal("90"),
                                     close_5m_ago=Decimal("95"))
    assert len(acts) == 1 and acts[0].kind is DealKind.CASCADE and acts[0].is_entry
    fill = type("F", (), {"avg_price": Decimal("90.1"), "qty": Decimal("10"), "order_id": 2, "fee": Decimal("0")})()
    eng.on_fill(DealKind.CASCADE, fill, entry_candle_close_time=green2.close_time)
    # первая сделка закрыта по стопу на сигнальной свече каскада (реалистичный поток)
    assert DealKind.FIRST.value not in eng.state.deals
    d2 = eng.state.deals[DealKind.CASCADE.value]
    assert d2.profit_level == Decimal("90.1") * Decimal("1.02")  # +2%
    assert d2.loss_level == Decimal("90.1") * Decimal("0.99")   # -1%


def test_cascade_only_once_per_cycle():
    eng, green = _engine_with_first_deal("95.1")
    sig = mk(16, "90.0")
    eng.process_closed_candle(sig, prev_close=Decimal("95"), low_24h=Decimal("90"),
                              close_5m_ago=Decimal("94.5"))
    green2 = mk(17, "90.1")
    eng.process_closed_candle(green2, prev_close=Decimal("90.0"), low_24h=Decimal("90"),
                              close_5m_ago=Decimal("95"))
    assert eng.state.cascade_done is True
    # третий сигнал внутри окна — каскада больше нет
    sig3 = mk(18, "85.0")
    eng.process_closed_candle(sig3, prev_close=Decimal("90.1"), low_24h=Decimal("84"),
                              close_5m_ago=Decimal("89"))
    assert eng.state.cascade_wait_deadline is None


def test_cascade_window_30min():
    """Сигнал вне 30-минутного окна при активной сделке не создаёт ни каскада, ни нового цикла."""
    eng, green = _engine_with_first_deal("95.1")
    late = BASE + 41 * 60_000
    c = Candle(open_time=late, open=Decimal("90"), high=Decimal("90"), low=Decimal("90"),
               close=Decimal("86"), close_time=late + 59_999)
    eng.process_closed_candle(c, prev_close=Decimal("91"), low_24h=Decimal("86"),
                              close_5m_ago=Decimal("90.5"))
    assert eng.state.cascade_wait_deadline is None  # не каскад
    assert eng.state.wait_deadline is None  # и не новый цикл — сделка ещё активна


# --------------------------------------------------------------------------- #
#  Пауза 20 минут
# --------------------------------------------------------------------------- #

def test_pause_blocks_new_entry():
    eng, _ = _engine_with_first_deal("95.1")
    # выход по прибыли
    c = mk(14, "96.6", high="96.7")
    eng.process_closed_candle(c, prev_close=Decimal("95.1"), low_24h=Decimal("95"),
                              close_5m_ago=Decimal("100"))
    eng.on_exit_fill(DealKind.FIRST, c.close_time)
    assert eng._is_paused(c.close_time)
    # сигнал в паузе, но внутри 30-минутного окна от первого сигнала —
    # классифицируется как каскадный (второй вход того же обвала)
    sig = mk(16, "90.0")
    eng.process_closed_candle(sig, prev_close=Decimal("96.6"), low_24h=Decimal("90"),
                              close_5m_ago=Decimal("94.5"))
    assert eng.state.wait_deadline is None  # новый первый вход в паузе не стартует
    assert eng.state.cascade_wait_deadline is not None  # каскадный сигнал жив
    # после паузы (выход+20м = минута 34) сигнал на 36-й минуте ещё внутри 30-минутного
    # окна от первого сигнала — по ТЗ это второй вход (каскад)
    sig2 = mk(36, "89.0")
    eng.process_closed_candle(sig2, prev_close=Decimal("90"), low_24h=Decimal("88"),
                              close_5m_ago=Decimal("93.5"))
    assert eng.state.cascade_wait_deadline is not None
    # каскадное ожидание истекает без зелёной свечи (дедлайн 46-я минута),
    # а сигнал на 48-й минуте (38 минут от первого сигнала) вне окна каскада —
    # пауза с 34-й минуты уже кончилась — это новый цикл (первый вход)
    sig3 = mk(48, "84.0")
    eng.process_closed_candle(sig3, prev_close=Decimal("88.0"), low_24h=Decimal("83"),
                              close_5m_ago=Decimal("88.5"))
    assert eng.state.cascade_wait_deadline is None
    assert eng.state.wait_deadline is not None


# --------------------------------------------------------------------------- #
#  Хранилище свечей
# --------------------------------------------------------------------------- #

def test_store_context_and_dedupe():
    st = CandleStore("T")
    for m in range(6):
        st.append_closed(mk(m, 100 - m, low=100 - m - 1))
    assert len(st) == 6
    prev, low = st.context(mk(5, 95, low=94))  # последняя — минута 5
    assert prev == Decimal("96")  # закрытие свечи 4
    assert low == Decimal("94")
    assert st.close_5m_ago() == Decimal("100")
    assert st.append_closed(mk(5, 95)) is False  # дубликат
    assert st.append_closed(mk(4, 95)) is False  # в прошлое


def test_store_merge_history():
    st = CandleStore("T")
    st.append_closed(mk(10, 90))
    st.merge_history([mk(i, 100 + i) for i in range(0, 10)])
    assert len(st) == 11
    assert st.last.close == Decimal("90")  # свеча из WS не потерялась
    assert st._candles[0].close == Decimal("100")  # история слита до неё


# --------------------------------------------------------------------------- #
#  Округления и результат с комиссиями
# --------------------------------------------------------------------------- #

def test_quantize_qty_up():
    assert quantize_qty_up(Decimal("49.31"), Decimal("0.1"), Decimal("0.001")) == Decimal("49.4")
    assert quantize_qty_up(Decimal("49.0"), Decimal("0.1"), Decimal("0.2")) == Decimal("49.0")
    assert quantize_qty_up(Decimal("0.01"), Decimal("0.001"), Decimal("0.5")) == Decimal("0.5")


def test_result_pct_with_fees():
    # вход 100, выход 101.5, qty 1, комиссии вход 0.02 выход 0.0203
    r = compute_result_pct(
        Decimal("100"), Decimal("101.5"), Decimal("1"),
        Decimal("0.02"), Decimal("0.0203"),
    )
    # чисто: 101.5-0.0203-100-0.02 = 1.4597; затраты 100.02
    assert r == Decimal("1.46")


def test_result_pct_negative():
    r = compute_result_pct(
        Decimal("100"), Decimal("99.3"), Decimal("1"),
        Decimal("0.02"), Decimal("0.0199"),
    )
    # чисто: 99.3-0.0199-100-0.02 = -0.7399
    assert r == Decimal("-0.74")


# --------------------------------------------------------------------------- #
#  Персист состояния
# --------------------------------------------------------------------------- #

def test_state_roundtrip():
    st = CoinState()
    st.wait_deadline = 123
    st.deals[DealKind.FIRST.value] = Deal(
        kind=DealKind.FIRST, entry_price=Decimal("95.1"), qty=Decimal("10"),
        entry_order_id=1, entry_candle_close_time=1000,
        profit_level=Decimal("96.5"), loss_level=Decimal("94.4"),
    )
    data = st.model_dump()
    st2 = CoinState.model_validate(data)
    assert st2.deals[DealKind.FIRST.value].profit_level == Decimal("96.5")
    assert st2.wait_deadline == 123
