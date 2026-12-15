"""Диагностика: самые большие падения close-to-close за 5 минут в окне бектеста."""

import sys
import zipfile
from decimal import Decimal
from pathlib import Path

BASE = Path(__file__).resolve().parent.parent / "backtest"
DATA = BASE / "data" / "klines"
WARMUP_DAY = "2026-12-07"
EVAL_DAYS = ["2026-12-08", "2026-12-09", "2026-12-10", "2026-12-11",
             "2026-12-12", "2026-12-13", "2026-12-14"]

worst = []  # (drop_pct, symbol, when)
closes_by_symbol = {}
for sym_dir in sorted(DATA.iterdir()):
    sym = sym_dir.name
    if not (sym_dir / f"{sym}-1m-{WARMUP_DAY}.zip").exists():
        continue
    rows = []
    for date in [WARMUP_DAY] + EVAL_DAYS:
        with zipfile.ZipFile(sym_dir / f"{sym}-1m-{date}.zip") as z:
            text = z.read(z.namelist()[0]).decode("ascii")
        for line in text.splitlines():
            p = line.split(",")
            if p and p[0].isdigit():
                rows.append((int(p[0]), Decimal(p[4])))
    rows.sort()
    closes_by_symbol[sym] = len(rows)
    for i in range(5, len(rows)):
        drop = (Decimal(1) - rows[i][1] / rows[i - 5][1]) * 100
        if drop > 0:  # падение
            worst.append((drop, sym, rows[i][0]))
    # ещё: сколько сырых сигналов >= 4%
    sig = sum(1 for i in range(5, len(rows)) if rows[i][1] <= rows[i-5][1] * Decimal("0.96"))
    if sig:
        print(f"{sym}: сырых сигналов 4%/5мин = {sig}")

worst.sort(reverse=True)
print("\nТоп-15 падений за 5 минут (close->close) за 7 дней:")
for drop, sym, ts in worst[:15]:
    import datetime
    when = datetime.datetime.fromtimestamp(ts / 1000, tz=datetime.timezone.utc)
    print(f"  {sym}: -{drop:.2f}% в {when:%Y-%m-%d %H:%M} UTC")
print(f"\nВсего монет: {len(closes_by_symbol)}, свечей всего: {sum(closes_by_symbol.values())}")
print(f"Падений >=4% за 5 мин: {sum(1 for d, _, _ in worst if d >= 4)}")
print(f"Падений >=3% за 5 мин: {sum(1 for d, _, _ in worst if d >= 3)}")
print(f"Падений >=2% за 5 мин: {sum(1 for d, _, _ in worst if d >= 2)}")
