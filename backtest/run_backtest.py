"""Бектест «Отскок» (оригинальная конфигурация) на официальных архивах Binance.

Использует ТЕ ЖЕ модули, что и живой бот (otskokbot.strategy.StrategyEngine),
поэтому проверяется ровно та логика, что крутится в бою. Отличия от бота
только в источнике свечей и исполнителе:

- свечи МИНУТНЫЕ из архивов data.binance.vision (живой бот собирает
  секундные из aggTrade — секундных архивов у фьючерсов нет);
- исполнение: --fill close — по закрытию триггерной свечи (как живой бот
  на секундных данных), --fill open — по open следующей свечи
  (консервативная модель для минутной гранулярности);
- комиссия тейкера 0.05% за сторону (VIP0 USDT-M), позиция — доля 1/10
  доступного капитала, как в оригинале исследования.

Вход — сразу по сигналу (без зелёной свечи и дна суток — конфигурация
владельца от 2026-12-16), часы 12/14/15/21 UTC не торгуем, каскад —
повторный сигнал в течение 30 минут от первого, пауза 20 минут,
выходы 1,5/0,7 и 2/1, тайм-аут 15 минут по часам.

Запуск:
  python backtest/run_backtest.py                     # корзина всех скачанных символов
  python backtest/run_backtest.py --tag research \
      --data backtest/data/research --start 2024-11-01 --end 2026-12-01
"""

import argparse
import csv
import json
import logging
import statistics
import sys
import zipfile
from collections import Counter, deque
from datetime import datetime, timezone
from decimal import Decimal
from pathlib import Path

BASE = Path(__file__).resolve().parent
ROOT = BASE.parent
sys.path.insert(0, str(ROOT))

from otskokbot.models import Candle, Fill, compute_result_pct  # noqa: E402
from otskokbot.strategy import (  # noqa: E402
    BLOCKED_HOURS_UTC,
    StrategyEngine,
)

DATA = BASE / "data" / "klines"
RESULTS = BASE / "results" / "basket"

TAKER_FEE = Decimal("0.0005")   # 0.05% за сторону
DROP_K = Decimal("0.96")
POSITION_FRACTION = Decimal("0.1")  # 1/10 капитала, как в оригинале
START_EQUITY = Decimal("1000")


# --------------------------------------------------------------------- #
#  Данные
# --------------------------------------------------------------------- #

def iter_rows(symbol: str, data_dir: Path):
    """Все минутные свечи символа по порядку: (ot, open, high, low, close, ct).

    Поддерживает и дневные, и месячные архивы (<SYM>-1m-YYYY-MM-DD.zip и
    <SYM>-1m-YYYY-MM.zip) — файлы читаются по имени, дубли открытого
    времени отбрасываются.
    """
    files = sorted(data_dir.glob(f"{symbol}/{symbol}-1m-*.zip"))
    if not files:
        return
    seen_last = None
    for path in files:
        with zipfile.ZipFile(path) as z:
            text = z.read(z.namelist()[0]).decode("ascii")
        for row in text.splitlines():
            parts = row.split(",")
            if not parts or not parts[0].isdigit():
                continue  # заголовок или пустая строка
            ot = int(parts[0])
            ct = int(parts[6])
            if ot > 10 ** 14:  # часть архивов в микросекундах
                ot //= 1000
                ct //= 1000
            if seen_last is not None and ot <= seen_last:
                continue
            seen_last = ot
            yield ot, Decimal(parts[1]), Decimal(parts[2]), Decimal(
                parts[3]), Decimal(parts[4]), ct


def ms_utc(ms: int) -> str:
    return datetime.fromtimestamp(ms / 1000, tz=timezone.utc).strftime("%Y-%m-%d %H:%M")


# --------------------------------------------------------------------- #
#  Прогон
# --------------------------------------------------------------------- #

def run_symbol(symbol: str, data_dir: Path, start_ms: int, end_ms: int,
               fill_mode: str, trades: list, funnel: Counter,
               stats: dict) -> None:
    """Прогон одного символа. equity — список для мутации из замыканий."""
    engine = StrategyEngine(symbol)
    # закрытия предыдущих свечей (ct, close): опора «5 минут назад» —
    # по ВРЕМЕНИ, как в живом фиде (SecondFeed.ref_close_5m_ago),
    # а не по счёту свечей: пропуски минут не искажают окно
    closes: deque = deque(maxlen=8)
    seq = 0
    equity = [float(START_EQUITY)]    # капитал в USDT (позиция = 1/10)

    def enter(kind, price, ct):
        nonlocal seq
        seq += 1
        qty = Decimal(str(equity[0] * float(POSITION_FRACTION))) / price
        engine.on_fill(
            kind,
            Fill(order_id=seq, qty=qty, avg_price=price, fee=price * qty * TAKER_FEE),
            entry_candle_close_time=ct,
        )

    def exit_deal(act, price):
        deal = act.deal
        exit_fee = price * deal.qty * TAKER_FEE
        net = compute_result_pct(deal.entry_price, price, deal.qty,
                                 deal.entry_fee, exit_fee)
        equity[0] += (float(price) - float(deal.entry_price)) * float(deal.qty) \
            - float(deal.entry_fee) - float(exit_fee)
        trades.append({
            "symbol": symbol, "kind": act.kind.value,
            "entry_time": ms_utc(deal.entry_candle_close_time),
            "exit_time": ms_utc(act.candle_close_time),
            "entry_price": str(deal.entry_price), "exit_price": str(price),
            "exit_reason": act.exit_reason.value,
            "hold_min": (act.candle_close_time - deal.entry_candle_close_time) / 60000,
            "net_pct": str(net),
        })
        engine.on_exit_fill(act.kind, act.candle_close_time)

    for ot, o, h, l, c, ct in iter_rows(symbol, data_dir):
        stats["candles"] += 1
        if stats["first_ct"] is None or ct < stats["first_ct"]:
            stats["first_ct"] = ct
        if stats["last_ct"] is None or ct > stats["last_ct"]:
            stats["last_ct"] = ct
        if ct >= end_ms:
            break
        if ct < start_ms:
            closes.append((ct, c))
            continue

        # 1) отложенное исполнение по open ЭТОЙ свечи (режим open)
        if fill_mode == "open" and stats["pending"]:
            for act in stats["pending"]:
                if act.is_entry:
                    enter(act.kind, o, act.candle_close_time)
                else:
                    exit_deal(act, o)
            stats["pending"] = []

        # 2) опора «5 минут назад» (по времени, как в живом фиде)
        #    и сырой сигнал (для воронки)
        ref = None
        for prev_ct, prev_close in reversed(closes):
            if prev_ct <= ct - 300_000:
                ref = prev_close
                break
        if ref is not None and c <= ref * DROP_K:
            funnel["raw"] += 1
            if (ct // 3_600_000) % 24 in BLOCKED_HOURS_UTC:
                funnel["hour_block"] += 1

        # 3) решение движка по этой свече
        candle = Candle(open_time=ot, open=o, high=h, low=l, close=c, close_time=ct)
        actions = engine.process_closed_candle(candle, ref)
        for act in actions:
            if fill_mode == "close":
                if act.is_entry:
                    enter(act.kind, c, act.candle_close_time)
                else:
                    exit_deal(act, c)
            else:
                stats["pending"].append(act)

        closes.append((ct, c))

    # хвостовые отложенные выходы (режим open) — по цене закрытия триггера
    if fill_mode == "open":
        for act in stats["pending"]:
            if not act.is_entry:
                exit_deal(act, act.ref_price)
        stats["pending"] = []


# --------------------------------------------------------------------- #
#  Отчёт
# --------------------------------------------------------------------- #

def build_report(trades: list, funnel: Counter, meta: dict) -> str:
    lines = []
    p = lines.append
    p("=" * 68)
    p("БЕКТЕСТ «Отскок» — оригинальная конфигурация (вход сразу по сигналу)")
    p(f"Окно: {meta['start']} .. {meta['end']} UTC, исполнение: {meta['fill']}")
    p(f"Символов: {meta['symbols']}, свечей: {meta['candles']}, "
      f"прогон {meta['seconds']} c")
    p("=" * 68)

    if not trades:
        p("СДЕЛОК НЕТ.")
        p(f"Сырых сигналов 4%/5мин: {funnel['raw']} "
          f"(отсечено запрещёнными часами: {funnel['hour_block']})")
        return "\n".join(lines)

    nets = [Decimal(t["net_pct"]) for t in trades]
    n_first = sum(1 for t in trades if t["kind"] == "первый")
    n_casc = sum(1 for t in trades if t["kind"] != "первый")
    wins = sum(1 for x in nets if x > 0)
    days = meta["days"]

    p(f"Сделок: {len(trades)}  =>  в среднем {len(trades)/days:.1f} в день")
    p(f"  первый вход: {n_first}, каскад: {n_casc}")
    p(f"Winrate (net): {wins*100//len(trades)}%  ({wins}/{len(trades)})")
    p(f"Средняя net: {sum(nets)/len(nets):+.3f}%   медиана: {statistics.median(nets):+.2f}%   "
      f"лучшая: {max(nets):+.2f}%   худшая: {min(nets):+.2f}%")
    p(f"Сумма на мин-номинал: {sum(nets):+.1f} п.п. за {days:.0f} дн.")

    # на капитал: позиция 1/10, сложный процент
    equity, peak, dd = float(START_EQUITY), float(START_EQUITY), 0.0
    for x in nets:
        equity *= 1 + float(x) / 100 * float(POSITION_FRACTION)
        peak = max(peak, equity)
        dd = max(dd, peak - equity)
    p(f"На капитал (позиция 1/10, сложный %): {(equity/float(START_EQUITY)-1)*100:+.1f}% "
      f"за {days:.0f} дн., макс. просадка {dd/float(START_EQUITY)*100:.1f} п.п.")

    p("")
    p("Причины выхода: " + ", ".join(
        f"{k} {v}" for k, v in Counter(t["exit_reason"] for t in trades).most_common()))
    p(f"Среднее удержание: {sum(t['hold_min'] for t in trades)/len(trades):.1f} мин")

    # параллельность
    events = []
    for t in trades:
        events.append((t["entry_time"], 1))
        events.append((t["exit_time"], -1))
    events.sort()
    cur = mx = 0
    for _, delta in events:
        cur += delta
        mx = max(mx, cur)
    p(f"Максимум позиций одновременно: {mx}")

    # по дням
    p("")
    p("Сделок по дням (топ-10):")
    by_day = Counter(t["entry_time"][:10] for t in trades)
    for d, cnt in by_day.most_common(10):
        p(f"  {d}: {cnt}")

    # топ монет
    p("")
    p("Топ-10 монет по числу сделок:")
    for sym, cnt in Counter(t["symbol"] for t in trades).most_common(10):
        sym_nets = [Decimal(t["net_pct"]) for t in trades if t["symbol"] == sym]
        p(f"  {sym:16s} {cnt:3d} сделок, средняя {sum(sym_nets)/cnt:+.2f}%, "
          f"сумма {sum(sym_nets):+.1f}")

    p("")
    p(f"Воронка: сырых сигналов {funnel['raw']}, "
      f"отсечено часами 12/14/15/21 UTC {funnel['hour_block']}, "
      f"входов {len(trades)}")
    return "\n".join(lines)


def main() -> None:
    logging.getLogger("otskokbot").setLevel(logging.WARNING)
    ap = argparse.ArgumentParser()
    ap.add_argument("--data", default=str(DATA), help="каталог с зипами по символам")
    ap.add_argument("--start", default=None, help="ISO-дата начала оценки (UTC)")
    ap.add_argument("--end", default=None, help="ISO-дата конца оценки (UTC)")
    ap.add_argument("--fill", choices=["close", "open"], default="close")
    ap.add_argument("--tag", default="basket", help="имя подпапки результатов")
    args = ap.parse_args()

    data_dir = Path(args.data)
    out_dir = RESULTS.parent / args.tag if args.tag != "basket" else RESULTS
    out_dir.mkdir(parents=True, exist_ok=True)

    def to_ms(s):
        if not s:
            return None
        return int(datetime.strptime(s, "%Y-%m-%d").replace(
            tzinfo=timezone.utc).timestamp() * 1000)

    start_ms = to_ms(args.start)
    end_ms = to_ms(args.end)

    symbols = sorted(d.name for d in data_dir.iterdir() if d.is_dir()
                     and any(d.glob(f"{d.name}-1m-*.zip")))
    if not symbols:
        print(f"В {data_dir} нет данных", file=sys.stderr)
        return
    print(f"Символов к прогону: {len(symbols)}, данные: {data_dir}, "
          f"исполнение: {args.fill}")

    trades: list = []
    funnel: Counter = Counter()
    stats = {"first_ct": None, "last_ct": None, "candles": 0, "pending": []}
    import time as _time
    t0 = _time.time()

    for i, sym in enumerate(symbols):
        run_symbol(sym, data_dir, start_ms or 0, end_ms or (1 << 62),
                   args.fill, trades, funnel, stats)
        if (i + 1) % 100 == 0:
            print(f"  {i+1}/{len(symbols)}, сделок: {len(trades)}")

    first_ct, last_ct, candles = stats["first_ct"], stats["last_ct"], stats["candles"]

    # окно оценки по данным (для дней оценки)
    win_start = datetime.fromtimestamp(
        (start_ms or first_ct) / 1000, tz=timezone.utc)
    win_end = datetime.fromtimestamp(
        (end_ms or last_ct) / 1000, tz=timezone.utc)
    days = max((win_end - win_start).total_seconds() / 86400, 1e-9)

    meta = {
        "start": win_start.strftime("%Y-%m-%d %H:%M"),
        "end": win_end.strftime("%Y-%m-%d %H:%M"),
        "fill": args.fill,
        "symbols": len(symbols),
        "candles": candles,
        "days": days,
        "seconds": round(_time.time() - t0, 1),
    }
    report = build_report(trades, funnel, meta)
    print(report)
    (out_dir / "summary.txt").write_text(report + "\n", encoding="utf-8")

    with open(out_dir / "trades.csv", "w", newline="", encoding="utf-8") as f:
        if trades:
            w = csv.DictWriter(f, fieldnames=list(trades[0].keys()))
            w.writeheader()
            w.writerows(trades)

    with open(out_dir / "stats.json", "w", encoding="utf-8") as f:
        json.dump({
            "window": meta, "funnel": dict(funnel),
            "n_trades": len(trades),
            "n_first": sum(1 for t in trades if t["kind"] == "первый"),
            "n_cascade": sum(1 for t in trades if t["kind"] != "первый"),
            "trades": trades,
        }, f, ensure_ascii=False)
    print(f"\nРезультаты: {out_dir}")


if __name__ == "__main__":
    main()
