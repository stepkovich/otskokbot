"""Сверка FastStore (бектест) с CandleStore (бот): контекст и дно суток."""

import random
import sys
from decimal import Decimal
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(ROOT / "backtest"))

from otskokbot.candles import CandleStore
from otskokbot.models import Candle
from run_backtest import FastStore

random.seed(42)


def rnd_candle(open_time_ms: int, last_close: Decimal) -> Candle:
    o = last_close
    c = o * Decimal(str(1 + random.uniform(-0.05, 0.05)))
    hi = max(o, c) * Decimal(str(1 + random.uniform(0, 0.01)))
    lo = min(o, c) * Decimal(str(1 - random.uniform(0, 0.01)))
    return Candle(
        open_time=open_time_ms, open=o, high=hi, low=lo, close=c,
        close_time=open_time_ms + 59_999,
    )


a = CandleStore("TEST")
b = FastStore("TEST")
price = Decimal("100")
# тёплый старт: 1440 свечей
warm = []
for i in range(1440):
    price = price * Decimal(str(1 + random.uniform(-0.002, 0.002)))
    warm.append(rnd_candle(i * 60_000, price))
    price = warm[-1].close
a.merge_history(warm)
b.merge_history(warm)
assert a.context(warm[-1]) == b.context(warm[-1]), "context после merge_history разошёлся"
assert a.close_5m_ago() == b.close_5m_ago()

# поток 5000 свечей, сверяем на каждой
for i in range(1440, 1440 + 5000):
    c = rnd_candle(i * 60_000, price)
    price = c.close
    ra, rb = a.append_closed(c), b.append_closed(c)
    assert ra == rb, f"append_closed разошёлся на {i}"
    ca, cb = a.context(c), b.context(c)
    assert ca == cb, f"context разошёлся на {i}: {ca} != {cb}"
    assert a.close_5m_ago() == b.close_5m_ago(), f"close_5m_ago разошёлся на {i}"
    ref_min_close = min(x.close for x in a._candles)
    assert b.min_close() == ref_min_close, f"min_close разошёлся на {i}"

print("OK: FastStore эквивалентен CandleStore на 5000 свечах (low, close, prev, 5m)")
