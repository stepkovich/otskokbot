"""Юнит-тесты логики «Отскок» (оригинальная конфигурация).

Чистая логика без сети: движок на свечах произвольной гранулярности
(здесь — секундные), сборщик секундных свечей из тиков, округления,
результат с комиссиями, персист состояния.
"""

import sys
from datetime import datetime, timezone
from decimal import Decimal

sys.path.insert(0, "/home/z/my-project")

from otskokbot.enums import CoinPhase, DealKind, ExitReason
from otskokbot.feed import SecondFeed
from otskokbot.models import (
    Candle,
    CoinState,
    Deal,
    Fill,
    compute_result_pct,
    quantize_qty_floor,
)
from otskokbot.persistence import load_state, save_state
from otskokbot.strategy import (
    CASCADE_WINDOW_MS,
    EXIT_PAUSE_MS,
    EXIT_TIMEOUT_MS,
    StrategyEngine,
)

# 2026-12-15 10:00:00 UTC — разрешённый час (не 12/14/15/21)
BASE = int(datetime(2026, 12, 15, 10, 0, tzinfo=timezone.utc).timestamp() * 1000)


def sec(offset_s, close, high=None, low=None):
    """Секундная свеча со сдвигом от BASE (открытие секунды)."""
    t = BASE + offset_s * 1000
    c = Decimal(str(close))
    return Candle(
        open_time=t,
        open=c,
        high=Decimal(str(high if high is not None else close)),
        low=Decimal(str(low if low is not None else close)),
        close=c,
        close_time=t + 999,
    )


def fill_engine(symbol="T", state=None):
    return StrategyEngine(symbol, state=state)


def apply_fill(engine, kind, price, close_time):
    fill = Fill(order_id=1, qty=Decimal("10"), avg_price=Decimal(str(price)), fee=Decimal("0.1"))
    engine.on_fill(kind, fill, entry_candle_close_time=close_time)


# --------------------------------------------------------------------------- #
#  Сигнал: вход сразу (первый)
# --------------------------------------------------------------------------- #

def test_signal_enters_immediately():
    eng = fill_engine()
    c = sec(600, "95.9")  # 95.9 против 100 = -4.1% за 5 минут
    actions = eng.process_closed_candle(c, Decimal("100"))
    assert len(actions) == 1 and actions[0].is_entry
    assert actions[0].kind is DealKind.FIRST
    assert actions[0].ref_price == Decimal("95.9")
    assert eng.state.first_signal_time == c.close_time
    assert eng.state.cascade_done is False
    assert eng.phase == CoinPhase.IDLE  # сделок ещё нет


def test_no_signal_below_4pct():
    eng = fill_engine()
    assert eng.process_closed_candle(sec(600, "96.1"), Decimal("100")) == []


def test_signal_at_exactly_4pct():
    eng = fill_engine()
    actions = eng.process_closed_candle(sec(600, "96"), Decimal("100"))
    assert len(actions) == 1 and actions[0].kind is DealKind.FIRST


def test_no_ref_no_signal():
    eng = fill_engine()
    assert eng.process_closed_candle(sec(600, "95.9"), None) == []


# --------------------------------------------------------------------------- #
#  Фильтр часов 12/14/15/21 UTC
# --------------------------------------------------------------------------- #

def _at_hour(hour):
    return int(datetime(2026, 12, 15, hour, 0, 30, tzinfo=timezone.utc).timestamp() * 1000)


def test_blocked_hours():
    for hour in (12, 14, 15, 21):
        base = _at_hour(hour)
        eng = fill_engine()
        t = base + 10 * 1000
        candle = Candle(open_time=t, open=Decimal("95.9"), high=Decimal("95.9"),
                         low=Decimal("95.9"), close=Decimal("95.9"), close_time=t + 999)
        assert eng.process_closed_candle(candle, Decimal("100")) == [], f"час {hour}"
        assert eng.state.first_signal_time is None


def test_allowed_hours():
    for hour in (11, 13, 16, 22):
        base = _at_hour(hour)
        eng = fill_engine()
        t = base + 10 * 1000
        candle = Candle(open_time=t, open=Decimal("95.9"), high=Decimal("95.9"),
                         low=Decimal("95.9"), close=Decimal("95.9"), close_time=t + 999)
        actions = eng.process_closed_candle(candle, Decimal("100"))
        assert len(actions) == 1, f"час {hour}"


# --------------------------------------------------------------------------- #
#  Выходы первого входа: 1,5% / 0,7% / 15 минут
# --------------------------------------------------------------------------- #

def _engine_with_first(entry_price="95.9", offset=600):
    eng = fill_engine()
    entry = sec(offset, entry_price)
    actions = eng.process_closed_candle(entry, Decimal("100"))
    assert len(actions) == 1
    apply_fill(eng, DealKind.FIRST, entry_price, entry.close_time)
    return eng, entry


def test_exit_profit_touch():
    eng, entry = _engine_with_first()
    # уровень прибыли: 95.9 * 1.015 = 97.3385
    c = sec(610, "97.4", high="97.5")
    actions = eng.process_closed_candle(c, Decimal("99"))
    assert len(actions) == 1 and not actions[0].is_entry
    assert actions[0].exit_reason is ExitReason.PROFIT
    assert eng.state.pause_until == c.close_time + EXIT_PAUSE_MS
    assert eng.state.deals == {}


def test_exit_loss_touch():
    eng, entry = _engine_with_first()
    # уровень убытка: 95.9 * 0.993 = 95.2287
    c = sec(610, "95.1", low="95.0")
    actions = eng.process_closed_candle(c, Decimal("99"))
    assert actions[0].exit_reason is ExitReason.LOSS


def test_exit_both_touch_is_loss():
    eng, entry = _engine_with_first()
    c = sec(610, "96", high="97.5", low="95.0")
    actions = eng.process_closed_candle(c, Decimal("99"))
    assert actions[0].exit_reason is ExitReason.LOSS


def test_exit_timeout_by_wall_clock():
    eng, entry = _engine_with_first()
    # 14 минут внутри границ — без выхода (референс нейтральный: не сигнал)
    for i in range(1, 15):
        c = sec(600 + i * 60, "95.5", high="96", low="95.3")
        assert eng.process_closed_candle(c, Decimal("99")) == []
    # 15-я минута — тайм-аут
    c = sec(600 + 15 * 60, "95.5", high="96", low="95.3")
    actions = eng.process_closed_candle(c, Decimal("99"))
    assert len(actions) == 1 and actions[0].exit_reason is ExitReason.TIMEOUT


def test_entry_candle_not_counted_for_exit():
    eng, entry = _engine_with_first()
    # свеча с тем же временем, что и вход — не проверяется
    assert eng.process_closed_candle(entry, Decimal("99")) == []


def test_process_timeout_timer():
    eng, entry = _engine_with_first()
    # до истечения 15 минут — ничего
    assert eng.process_timeout(entry.close_time + EXIT_TIMEOUT_MS - 1, Decimal("95")) == []
    # в срок — выход по времени по последней известной цене
    actions = eng.process_timeout(entry.close_time + EXIT_TIMEOUT_MS, Decimal("94.5"))
    assert len(actions) == 1
    assert actions[0].exit_reason is ExitReason.TIMEOUT
    assert actions[0].ref_price == Decimal("94.5")
    assert eng.state.deals == {}
    assert eng.state.pause_until == entry.close_time + EXIT_TIMEOUT_MS + EXIT_PAUSE_MS


# --------------------------------------------------------------------------- #
#  Каскад: второй вход в тот же обвал
# --------------------------------------------------------------------------- #

def test_cascade_while_first_exits_on_signal():
    """Повторный сигнал пробивает стоп первой — выход первой + вход каскада."""
    eng, entry = _engine_with_first()
    # повторный сигнал через 5 минут: 91.0 <= 95.0*0.96=91.2
    sig = sec(900, "91.0")
    actions = eng.process_closed_candle(sig, Decimal("95.0"))
    assert len(actions) == 2
    # выходы обрабатываются раньше сигнала: первая закрыта по стопу
    assert not actions[0].is_entry and actions[0].kind is DealKind.FIRST
    assert actions[0].exit_reason is ExitReason.LOSS
    # и тут же второй вход в тот же обвал
    assert actions[1].is_entry and actions[1].kind is DealKind.CASCADE
    assert eng.state.cascade_done is True
    apply_fill(eng, DealKind.CASCADE, "91.0", sig.close_time)
    d = eng.state.deals[DealKind.CASCADE.value]
    # каскад берёт широкие границы: 2% вверх / 1% вниз
    assert d.profit_level == Decimal("91.0") * Decimal("1.02")
    assert d.loss_level == Decimal("91.0") * Decimal("0.99")


def test_no_new_entry_when_only_cascade_open():
    """Открыта только каскадная сделка — новый сигнал новых входов не даёт."""
    eng, entry = _engine_with_first()
    sig = sec(900, "91.0")
    actions = eng.process_closed_candle(sig, Decimal("95.0"))
    apply_fill(eng, DealKind.CASCADE, "91.0", sig.close_time)
    assert list(eng.state.deals) == [DealKind.CASCADE.value]
    # сигнал позже в окне: новых ВХОДОВ нет (каскад уже сделан)
    sig2 = sec(1200, "85.0")
    actions = eng.process_closed_candle(sig2, Decimal("90"))
    assert all(not a.is_entry for a in actions)


def test_only_one_cascade_per_cycle():
    eng, entry = _engine_with_first()
    sig = sec(900, "91.0")
    eng.process_closed_candle(sig, Decimal("95.0"))
    apply_fill(eng, DealKind.CASCADE, "91.0", sig.close_time)
    sig2 = sec(1200, "85.0")
    actions = eng.process_closed_candle(sig2, Decimal("90"))
    assert all(not a.is_entry for a in actions)


def test_cascade_after_first_closed_and_pause():
    """Первая закрыта по тайм-ауту, пауза 20 минут — сигнал в окне 30 минут всё же каскад."""
    eng, entry = _engine_with_first()
    # первая закрыта по тайм-ауту через 15 минут (референс нейтральный)
    out = sec(600 + 15 * 60, "95.5")
    eng.process_closed_candle(out, Decimal("99"))
    assert eng.state.deals == {}
    # сигнал через 3 минуты после выхода — пауза ещё жива, окно каскада тоже
    sig = sec(600 + 15 * 60 + 180, "90.0")
    actions = eng.process_closed_candle(sig, Decimal("94.5"))
    assert len(actions) == 1 and actions[0].kind is DealKind.CASCADE
    # а новый первый вход в паузе невозможен: каскад сделан, вне окна — тишина
    assert eng.state.pause_until > sig.close_time


def test_new_cycle_after_pause_and_window():
    eng, entry = _engine_with_first()
    # каскад через 5 минут, затем его тайм-аут через 15 минут
    sig = sec(900, "91.0")
    eng.process_closed_candle(sig, Decimal("95.0"))
    apply_fill(eng, DealKind.CASCADE, "91.0", sig.close_time)
    out2 = sec(900 + 15 * 60, "90.5", high="91.0", low="90.2")
    eng.process_closed_candle(out2, Decimal("94"))
    assert eng.state.deals == {}
    # пауза до 900+15м+20м; окно каскада до 600+30м — оба истекли к 600+45м
    later = sec(600 + 45 * 60, "85.0")
    actions = eng.process_closed_candle(later, Decimal("89"))
    assert len(actions) == 1 and actions[0].kind is DealKind.FIRST
    assert eng.state.first_signal_time == later.close_time


def test_pause_blocks_new_first_entry():
    eng, entry = _engine_with_first()
    out = sec(600 + 15 * 60, "95.5")
    eng.process_closed_candle(out, Decimal("99"))  # выход -> пауза 20 минут
    sig = sec(600 + 32 * 60, "85.0")  # вне окна каскада, но ещё в паузе
    assert eng.process_closed_candle(sig, Decimal("89")) == []


# --------------------------------------------------------------------------- #
#  Отказ биржи
# --------------------------------------------------------------------------- #

def test_order_failed_resets_cycle():
    eng, entry = _engine_with_first()
    eng.on_order_failed(DealKind.FIRST)
    assert eng.state.first_signal_time is None
    assert eng.state.cascade_done is False


# --------------------------------------------------------------------------- #
#  Сборщик секундных свечей
# --------------------------------------------------------------------------- #

def test_feed_bucket_and_rollover():
    f = SecondFeed("T")
    assert f.on_trade(Decimal("100"), 1_000) is None
    assert f.on_trade(Decimal("101"), 1_500) is None
    assert f.on_trade(Decimal("99"), 1_900) is None
    c = f.on_trade(Decimal("98"), 2_100)  # закрывает секунду 1
    assert c is not None
    assert (c.open, c.high, c.low, c.close) == (
        Decimal("100"), Decimal("101"), Decimal("99"), Decimal("99"))
    assert c.close_time == 1999
    # устаревший тик игнорируется
    assert f.on_trade(Decimal("50"), 1_200) is None
    assert f.last_close == Decimal("98")


def test_feed_ref_5m_ago():
    f = SecondFeed("T")
    base = 1_700_000_000_000 // 1000 * 1000
    f.seed([
        (base - 400_000, Decimal("100")),
        (base - 340_000, Decimal("101")),
    ])
    assert f.ref_close_5m_ago(base - 40_000) == Decimal("101")
    assert f.ref_close_5m_ago(base - 120_000) is None


def test_feed_carry_forward_over_quiet_seconds():
    """Тик после паузы: свеча тихих секунд не создаётся, опора — старое закрытие."""
    f = SecondFeed("T")
    f.on_trade(Decimal("100"), 60_000)  # секунда 60
    # тишина до секунды 400 — закрытие секунды 60 при тике секунды 400
    c = f.on_trade(Decimal("90"), 400_100)
    assert c is not None and c.close_time == 60_999
    assert c.open == c.high == c.low == c.close == Decimal("100")


# --------------------------------------------------------------------------- #
#  Округления и результат
# --------------------------------------------------------------------------- #

def test_quantize_qty_floor():
    assert quantize_qty_floor(Decimal("49.31"), Decimal("0.1")) == Decimal("49.3")
    assert quantize_qty_floor(Decimal("49.0"), Decimal("0.1")) == Decimal("49")
    assert quantize_qty_floor(Decimal("0.01"), Decimal("0.1")) == Decimal("0")


def test_result_pct_with_fees():
    r = compute_result_pct(
        Decimal("100"), Decimal("101.5"), Decimal("1"),
        Decimal("0.02"), Decimal("0.0203"),
    )
    assert r == Decimal("1.46")


def test_result_pct_negative():
    r = compute_result_pct(
        Decimal("100"), Decimal("99.3"), Decimal("1"),
        Decimal("0.02"), Decimal("0.0199"),
    )
    assert r == Decimal("-0.74")


# --------------------------------------------------------------------------- #
#  Персист состояния
# --------------------------------------------------------------------------- #

def test_state_roundtrip(tmp_path):
    eng = fill_engine()
    apply_fill(eng, DealKind.FIRST, "95.9", BASE + 600_999)
    eng.state.first_signal_time = BASE + 600_999
    eng.state.pause_until = BASE + 2_000_000
    path = str(tmp_path / "state.json")
    save_state({"T": eng}, path)
    loaded = load_state(path)
    assert "T" in loaded
    st = loaded["T"]
    assert st.deals[DealKind.FIRST.value].profit_level == Decimal("95.9") * Decimal("1.015")
    assert st.first_signal_time == BASE + 600_999
    assert st.pause_until == BASE + 2_000_000
