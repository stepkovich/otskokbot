"""Диагностика воронки фильтров ТЗ: почему при 3403 сигналах 0 сделок.

Стадии (строго по движку):
1) сырой сигнал: close <= close_5m_ago * 0.96
2) час сигнала не 12/14/15/21 UTC
3) в течение 10 минут есть зелёная свеча (close > prev close), закрывшаяся
   ПОСЛЕ сигнальной
4) закрытие зелёной свечи не выше дна суток x 1.002 (0,2%)
"""

import datetime
import zipfile
from collections import Counter
from decimal import Decimal
from pathlib import Path

BASE = Path(__file__).resolve().parent.parent / "backtest"
DATA = BASE / "data" / "klines"
WARMUP_DAY = "2026-12-07"
EVAL_DAYS = ["2026-12-08", "2026-12-09", "2026-12-10", "2026-12-11",
             "2026-12-12", "2026-12-13", "2026-12-14"]
BLOCKED = {12, 14, 15, 21}

stages = Counter()
low_gaps = []  # насколько закрытие зелёной свечи выше дна суток (в %)


def load(sym):
    rows = []
    for date in [WARMUP_DAY] + EVAL_DAYS:
        path = DATA / sym / f"{sym}-1m-{date}.zip"
        with zipfile.ZipFile(path) as z:
            text = z.read(z.namelist()[0]).decode("ascii")
        for line in text.splitlines():
            p = line.split(",")
            if p and p[0].isdigit():
                rows.append((int(p[0]), Decimal(p[1]), Decimal(p[2]),
                             Decimal(p[3]), Decimal(p[4])))
    rows.sort(key=lambda r: r[0])
    return rows


for sym_dir in sorted(DATA.iterdir()):
    sym = sym_dir.name
    if not (sym_dir / f"{sym}-1m-{WARMUP_DAY}.zip").exists():
        continue
    rows = load(sym)
    if len(rows) < 1446:
        continue
    # окно 1440 для дна суток (скользящее), старт с индекса 1440
    lows = [r[3] for r in rows]
    for i in range(1440, len(rows)):
        close, close_5m = rows[i][4], rows[i - 5][4]
        if not (close_5m and close <= close_5m * Decimal("0.96")):
            continue
        stages["1. сырой сигнал"] += 1
        hour = (rows[i][0] // 3_600_000) % 24
        if hour in BLOCKED:
            stages["2. отсечён часом UTC"] += 1
            continue
        # ищем зелёную-на-дне свечу в течение 10 минут ПОСЛЕ сигнальной
        # (движок ждёт ЛЮБУЮ зелёную на дне, не только первую зелёную)
        green_seen = False
        entered = False
        best_gap = None
        for j in range(i + 1, min(i + 11, len(rows))):
            if rows[j][4] <= rows[j - 1][4]:
                continue  # не зелёная
            green_seen = True
            low24 = min(lows[j - 1439: j + 1])
            gap_pct = (rows[j][4] - low24) / low24 * 100
            if best_gap is None or gap_pct < best_gap:
                best_gap = gap_pct
            if rows[j][4] <= low24 * Decimal("1.002"):
                entered = True
                break
        if entered:
            stages["4. ПРОШЛОВЕСЬ все фильтры -> вход"] += 1
            low_gaps.append((Decimal(0), sym, rows[i][0]))
        elif green_seen:
            stages["3. зелёные были, но ни одна не на дне"] += 1
            low_gaps.append((best_gap, sym, rows[i][0]))
        else:
            stages["3. зелёной за 10 минут нет"] += 1

print("Воронка сигнала -> вход (первый вход, без учёта пауз/каскадов):")
for k in sorted(stages):
    print(f"  {k}: {stages[k]}")

low_gaps.sort()
if low_gaps:
    import statistics
    print(f"\nРасстояние закрытия первой зелёной свечи до дна суток (после сигнала):")
    print(f"  медиана: {statistics.median(g[0] for g in low_gaps):.2f}%")
    print(f"  25-й перцентиль ~ {low_gaps[len(low_gaps)//4][0]:.2f}%")
    print(f"  минимум: {low_gaps[0][0]:.2f}%")
    for tol in (0.2, 0.5, 1.0, 2.0, 5.0):
        cnt = sum(1 for g in low_gaps if g[0] <= tol)
        print(f"  прошли бы допуск дна {tol}%: {cnt} входов за 7 дней ({cnt/7:.1f}/день)")
