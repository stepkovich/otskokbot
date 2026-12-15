"""Полный бектест «Отскок» по ВСЕЙ истории DOGEUSDT (USDT-M фьючерс).

Данные: официальные архивы data.binance.vision с листинга контракта
(2020-07-10) до последнего закрытого дня. Качаются backtest/fetch_doge_history.py.

Честность:
- движок — ТЕ ЖЕ модули, что в бою (otskokbot.strategy.StrategyEngine,
  otskokbot.candles через FastStore из run_backtest.py);
- исполнение: вход/выход рыночным ордером сразу после закрытия свечи
  решения -> цена = open СЛЕДУЮЩЕЙ свечи (как в run_backtest.py);
- комиссия тейкера 0.05% за сторону (VIP0 USDT-M) — flat на всю историю;
- фандинг: реальные ставки из архива, платит лонг при положительной ставке,
  если событие фандинга попало в удержание сделки;
- проскальзывание: сценарии 0 и 1 bp за сторону (DOGEUSDT — спред обычно
  1 тик ~ 0.5 bp, 1 bp — с запасом);
- оба прочтения фильтра «дно суток»: минимум LOW (как в боте сейчас)
  и минимум CLOSE (альтернатива; вопрос открыт с бектеста 08-14.12).

Обработка потоковая (в песочнице 3 ГБ RAM): свечи не хранятся в памяти
целиком, после свечи с действием исполнение разрешается open-ом следующей.

Запуск (каждый сценарий отдельно, ~2-4 мин):
  python backtest/run_doge_backtest.py --low-mode=low   --slip-bp=0
  python backtest/run_doge_backtest.py --low-mode=close --slip-bp=0
  python backtest/run_doge_backtest.py --low-mode=low   --slip-bp=1
  python backtest/run_doge_backtest.py --low-mode=close --slip-bp=1
"""

import argparse
import csv
import logging
import statistics
import sys
import time
import zipfile
from collections import Counter
from datetime import datetime, timezone
from decimal import Decimal
from pathlib import Path

BASE = Path(__file__).resolve().parent
ROOT = BASE.parent
sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(BASE))

from otskokbot.models import Candle, Fill, compute_result_pct  # noqa: E402
from otskokbot.strategy import StrategyEngine  # noqa: E402
from run_backtest import FastStore, Funnel  # noqa: E402

DATA = BASE / "data" / "doge"
KLINES = DATA / "klines"
FUNDING = DATA / "funding"
RESULTS = BASE / "results" / "doge"

SYMBOL = "DOGEUSDT"
NOTIONAL = Decimal("100")     # размер позиции для абсолютных комиссий (на % не влияет)
TAKER_FEE = Decimal("0.0005")  # 0.05% за сторону, flat
DROP_K = Decimal("0.96")      # сигнал: падение 4%+ за 5 минут
WARMUP = 1440                 # прогрев: 24 часа истории для дна суток


# ------------------------------------------------------------------ #
#  Данные: потоковая выдача строк из зипов по порядку
# ------------------------------------------------------------------ #

def iter_rows(limit: int = 0):
    """Все минутные свечи DOGEUSDT по порядку: (ot, open, high, low, close, ct)."""
    files = sorted(KLINES.glob(f"{SYMBOL}-1m-*.zip"))
    if not files:
        raise SystemExit(f"Нет данных: {KLINES}. Сначала python backtest/fetch_doge_history.py")
    n = 0
    for path in files:
        with zipfile.ZipFile(path) as z:
            text = z.read(z.namelist()[0]).decode("ascii")
        for row in text.splitlines():
            parts = row.split(",")
            if not parts or not parts[0].isdigit():
                continue  # заголовок / пустая строка
            ot = int(parts[0])
            ct = int(parts[6])
            if ot > 10 ** 14:  # микросекунды (встречаются в свежих архивах)
                ot //= 1000
                ct //= 1000
            yield ot, Decimal(parts[1]), Decimal(parts[2]), Decimal(parts[3]), Decimal(parts[4]), ct
            n += 1
            if limit and n >= limit:
                return


def load_funding():
    """События фандинга из архива: [(время_мс, ставка Decimal, интервал_ч)]."""
    events = []
    for path in sorted(FUNDING.glob("*.zip")):
        with zipfile.ZipFile(path) as z:
            text = z.read(z.namelist()[0]).decode("ascii")
        for row in text.splitlines():
            parts = row.split(",")
            if not parts or not parts[0].replace(".", "").isdigit():
                continue  # заголовок
            t = int(parts[0])
            if t > 10 ** 14:
                t //= 1000
            events.append((t, Decimal(parts[-1]), int(parts[1]) if len(parts) > 1 else 8))
    events.sort()
    return events


# ------------------------------------------------------------------ #
#  Прогон одного сценария
# ------------------------------------------------------------------ #

def run_scenario(low_mode: str, slip_bp: Decimal, funding_events: list, limit: int = 0) -> dict:
    slip = slip_bp / Decimal(10000)
    store = FastStore(SYMBOL)
    engine = StrategyEngine(SYMBOL)
    funnel = Funnel()
    funnel.attach()

    trades: list = []
    raw_signals = 0
    rows = 0
    gaps = 0
    last_ot = None
    first_eval_candle = None
    last_candle_ct = None

    # прогрев: 1440 свечей в стор, дальше — поток
    warm: list = []
    funding_times = {t for t, _, _ in funding_events}
    funding_price: dict = {}  # время события -> цена на событии (open свечи события)

    # отложенные действия ждут open следующей свечи
    pending: list = []
    seq = 0
    t0 = time.time()
    last_close = None

    def resolve(actions, next_open):
        """Исполнить действия по цене следующей свечи (± проскальзывание)."""
        nonlocal seq
        for act in actions:
            if act.is_entry:
                fill_price = next_open * (Decimal(1) + slip)   # покупка — дороже
                seq += 1
                qty = NOTIONAL / fill_price
                fee = fill_price * qty * TAKER_FEE
                engine.on_fill(
                    act.kind,
                    Fill(order_id=seq, qty=qty, avg_price=fill_price, fee=fee),
                    entry_candle_close_time=act.candle_close_time,
                )
            else:
                deal = act.deal
                fill_price = next_open * (Decimal(1) - slip)   # продажа — дешевле
                exit_fee = fill_price * deal.qty * TAKER_FEE
                net = compute_result_pct(
                    deal.entry_price, fill_price, deal.qty, deal.entry_fee, exit_fee
                )
                gross = (
                    (fill_price - deal.entry_price) / deal.entry_price * 100
                ).quantize(Decimal("0.01"))
                fund_pct = funding_of_deal(deal, act.candle_close_time)
                trades.append({
                    "kind": act.kind.value,
                    "entry_time_ms": deal.entry_candle_close_time,
                    "exit_time_ms": act.candle_close_time,
                    "entry_price": str(deal.entry_price),
                    "exit_price": str(fill_price),
                    "exit_reason": act.exit_reason.value,
                    "hold_min": (act.candle_close_time - deal.entry_candle_close_time) / 60000,
                    "gross_pct": str(gross),
                    "net_pct": str(net),
                    "funding_pct": str(fund_pct),
                    "net_all_pct": str((net + fund_pct).quantize(Decimal("0.01"))),
                })
                engine.on_exit_fill(act.kind, act.candle_close_time)

    def funding_of_deal(deal, exit_ct: int) -> Decimal:
        """Суммарный фандинг за удержание: лонг платит положительную ставку."""
        total = Decimal(0)
        for t, rate, _ in funding_events:
            if deal.entry_candle_close_time < t <= exit_ct:
                price_t = funding_price.get(t, deal.entry_price)
                total -= rate * price_t / deal.entry_price * 100
            elif t > exit_ct:
                break
        return total.quantize(Decimal("0.0001"))

    for ot, o, h, l, c, ct in iter_rows(limit):
        rows += 1
        last_close = c
        if last_ot is not None and ot - last_ot != 60_000:
            gaps += max(1, (ot - last_ot) // 60_000 - 1)
        last_ot = ot

        if ot in funding_times:
            funding_price[ot] = o

        candle = Candle(open_time=ot, open=o, high=h, low=l, close=c, close_time=ct)

        if len(warm) < WARMUP:
            warm.append(candle)
            if len(warm) == WARMUP:
                store.merge_history(warm)
            continue

        # 1) исполнить отложенные действия прошлого шага по open этой свечи
        if pending:
            resolve(pending, o)
            pending = []

        # 2) прогнать текущую свечу через движок
        if not store.append_closed(candle):
            continue
        if first_eval_candle is None:
            first_eval_candle = ot
        last_candle_ct = ct

        prev_close, low_24h = store.context(candle)
        if low_mode == "close":
            low_24h = store.min_close()
        close_5m = store.close_5m_ago()

        if close_5m is not None and c <= close_5m * DROP_K:
            raw_signals += 1

        pending = engine.process_closed_candle(candle, prev_close, low_24h, close_5m)

    # хвост: действий последней свечи нет данных дальше — исполняем по её close
    if pending:
        resolve(pending, last_close)

    return {
        "trades": trades,
        "funnel": funnel.counts,
        "raw_signals": raw_signals,
        "rows": rows,
        "gaps": gaps,
        "first_eval_ms": first_eval_candle,
        "last_ct_ms": last_candle_ct,
        "funding_events": len(funding_events),
        "seconds": round(time.time() - t0, 1),
    }


# ------------------------------------------------------------------ #
#  Отчёт
# ------------------------------------------------------------------ #

def ms_utc(ms: int) -> str:
    return datetime.fromtimestamp(ms / 1000, tz=timezone.utc).strftime("%Y-%m-%d %H:%M")


def build_summary(sc: dict, low_mode: str, slip_bp: Decimal) -> str:
    trades = sc["trades"]
    lines = []
    p = lines.append
    ev_from = ms_utc(sc["first_eval_ms"]) if sc["first_eval_ms"] else "?"
    ev_to = ms_utc(sc["last_ct_ms"]) if sc["last_ct_ms"] else "?"
    days = (
        (sc["last_ct_ms"] - sc["first_eval_ms"]) / 86_400_000
        if sc["first_eval_ms"] and sc["last_ct_ms"] else 0
    )

    p("=" * 66)
    p(f"ПОЛНЫЙ БЕКТЕСТ «Отскок» DOGEUSDT (USDT-M): {ev_from} .. {ev_to} UTC")
    p(f"Прочтение дна суток: мин {'LOW' if low_mode == 'low' else 'CLOSE'} за 24 ч, допуск 0,2%")
    p(f"Проскальзывание: {slip_bp} bp/сторона; комиссия тейкера 0,05%/сторона; фандинг учтён")
    p(f"Свечей загружено: {sc['rows']} (пропущенных минут в архиве: {sc['gaps']}); "
      f"прогон {sc['seconds']} c")
    p("=" * 66)

    if not trades:
        p("Сделок нет.")
        p("")
        funnel_lines(p, sc)
        return "\n".join(lines)

    nets = [Decimal(t["net_all_pct"]) for t in trades]
    nets_fee_only = [Decimal(t["net_pct"]) for t in trades]
    wins = [x for x in nets if x > 0]

    rate = len(trades) / days if days else 0
    extra = f" (одна сделка каждые ~{days/len(trades):.0f} дней)" if rate < 0.05 else ""
    p(f"Сделок всего: {len(trades)}  =>  в среднем {rate:.4f} в день{extra} "
      f"({days:.0f} дней истории)")
    n_first = sum(1 for t in trades if "первый" in t["kind"])
    n_casc = sum(1 for t in trades if "второй" in t["kind"])
    p(f"  первый вход: {n_first}   каскад: {n_casc}")
    p("")
    p("Причина выхода:")
    for reason, cnt in Counter(t["exit_reason"] for t in trades).most_common():
        p(f"  {reason}: {cnt} ({cnt*100//len(trades)}%)")
    p("")
    p(f"Winrate (net+фандинг): {len(wins)*100//len(trades)}% "
      f"({len(wins)} прибыльных / {len(trades)-len(wins)} убыточных)")
    p(f"Средний результат: net {sum(nets)/len(nets):+.3f}% "
      f"(без фандинга {sum(nets_fee_only)/len(nets_fee_only):+.3f}%, "
      f"фандинг суммарно {sum(Decimal(t['funding_pct']) for t in trades):+.2f} п.п.)")
    p(f"Медиана: {statistics.median(nets):+.2f}%")
    p(f"Лучшая: {max(nets):+.2f}%   Худшая: {min(nets):+.2f}%")
    p(f"Суммарно за {days/365.25:.1f} лет: {sum(nets):+.1f} п.п. на мин-номинал позиции "
      f"(~{float(sum(nets))/(days/365.25):+.2f}% годовых на один мин-номинал)")

    # просадка по кумулятиву
    cum = [Decimal(0)]
    for x in nets:
        cum.append(cum[-1] + x)
    peak = cum[0]
    dd = Decimal(0)
    for x in cum:
        peak = max(peak, x)
        dd = max(dd, peak - x)
    p(f"Максимальная просадка кумулятива: {dd:.1f} п.п.")

    p(f"Среднее время в сделке: {sum(t['hold_min'] for t in trades)/len(trades):.0f} мин")

    # по годам
    p("")
    p("По годам (по времени входа, UTC):")
    p("  год   сделок  перв/каск  в день  winrate  средн.net  сумма.net")
    by_year = {}
    kinds_year = {}
    for t in trades:
        y = ms_utc(t["entry_time_ms"])[:4]
        by_year.setdefault(y, []).append(Decimal(t["net_all_pct"]))
        kinds_year.setdefault(y, Counter())[t["kind"]] += 1
    days_in_year = {
        "2020": (datetime(2021, 1, 1) - datetime(2020, 7, 11)).days,   # с прогрева 11.07
        "2021": 365, "2022": 365, "2023": 365, "2024": 366, "2025": 365,
        "2026": (datetime(2026, 12, 15) - datetime(2026, 1, 1)).days,   # по 14.12 включительно
    }
    for y in sorted(days_in_year):
        ys = by_year.get(y, [])
        days_y = days_in_year[y]
        n = len(ys)
        if not n:
            p(f"  {y}      0     0/0    0.000      —          —            +0.0")
            continue
        nf = kinds_year[y].get("первый", 0)
        nc = kinds_year[y].get("второй (каскад)", 0)
        wr = sum(1 for x in ys if x > 0) * 100 // n
        p(f"  {y}  {n:6d}  {nf:4d}/{nc:<4d}  {n/days_y:6.3f}  {wr:5d}%  "
          f"{sum(ys)/n:+9.3f}%  {sum(ys):+9.1f}")

    # последний год — оценка «сейчас»
    p("")
    last_year_trades = [
        t for t in trades if t["entry_time_ms"] >= (sc["last_ct_ms"] - 365 * 86_400_000)
    ]
    ly_rate = len(last_year_trades) / 365
    ly_extra = (
        f" (одна сделка каждые ~{365/max(1, len(last_year_trades)):.0f} дней)"
        if ly_rate < 0.05 else ""
    )
    p(f"Последние 365 дней: {len(last_year_trades)} сделок = {ly_rate:.4f} в день{ly_extra}")

    # разрывы и параллельность
    p("")
    times = sorted(t["entry_time_ms"] for t in trades)
    gaps_min = [(b - a) / 60_000 for a, b in zip(times, times[1:])]
    if gaps_min:
        p(f"Разрыв между входами: медиана {statistics.median(gaps_min):.0f} мин, "
          f"макс {max(gaps_min)/1440:.1f} суток")
    events = []
    for t in trades:
        events.append((t["entry_time_ms"], 1))
        events.append((t["exit_time_ms"], -1))
    events.sort()
    cur = mx = 0
    for _, d in events:
        cur += d
        mx = max(mx, cur)
    p(f"Максимум позиций одновременно: {mx}")

    p("")
    funnel_lines(p, sc)
    return "\n".join(lines)


def funnel_lines(p, sc: dict) -> None:
    f = sc["funnel"]
    p("Воронка движка (вся история):")
    p(f"  сырой сигнал 4%/5мин:             {sc['raw_signals']}")
    p(f"  отсечено запрещённым часом UTC:   {f['hour_block']}")
    p(f"  новых циклов «ждём зелёную»:       {f['sig_new']}")
    p(f"  зелёной за 10 мин нет — отмена:   {f['confirm_dead']}")
    p(f"  каскадных сигналов:               {f['cascade_sig']} "
      f"(подтверждение умерло: {f['cascade_dead']})")
    p(f"  итого входов в сделку:            {len(sc['trades'])}")


def main() -> None:
    logging.getLogger("otskokbot").setLevel(logging.WARNING)

    ap = argparse.ArgumentParser()
    ap.add_argument("--low-mode", choices=["low", "close"], default="low")
    ap.add_argument("--slip-bp", type=Decimal, default=Decimal("0"))
    ap.add_argument("--limit", type=int, default=0, help="только первые N строк (смоук)")
    args = ap.parse_args()

    funding = load_funding()
    print(f"Событий фандинга: {len(funding)}")

    sc = run_scenario(args.low_mode, args.slip_bp, funding, args.limit)
    print(f"Свечей: {sc['rows']}, сырых сигналов: {sc['raw_signals']}, сделок: {len(sc['trades'])}")

    RESULTS.mkdir(parents=True, exist_ok=True)
    tag = f"{args.low_mode}_{args.slip_bp}bp"
    if args.limit:
        tag += f"_limit{args.limit}"
    out = build_summary(sc, args.low_mode, args.slip_bp)
    print(out)

    (RESULTS / f"doge_summary_{tag}.txt").write_text(out + "\n", encoding="utf-8")

    import json
    stats = {
        "low_mode": args.low_mode,
        "slip_bp": float(args.slip_bp),
        "rows": sc["rows"],
        "gaps": sc["gaps"],
        "raw_signals": sc["raw_signals"],
        "funnel": dict(sc["funnel"]),
        "n_trades": len(sc["trades"]),
        "days": ((sc["last_ct_ms"] - sc["first_eval_ms"]) / 86_400_000
                 if sc["first_eval_ms"] and sc["last_ct_ms"] else 0),
        "trades": [
            {
                "kind": t["kind"],
                "entry_ms": t["entry_time_ms"],
                "exit_ms": t["exit_time_ms"],
                "entry_price": t["entry_price"],
                "exit_price": t["exit_price"],
                "reason": t["exit_reason"],
                "net_pct": t["net_all_pct"],
            }
            for t in sc["trades"]
        ],
    }
    (RESULTS / f"doge_stats_{tag}.json").write_text(
        json.dumps(stats, ensure_ascii=False, indent=1), encoding="utf-8"
    )
    if sc["trades"]:
        with open(RESULTS / f"doge_trades_{tag}.csv", "w", newline="", encoding="utf-8") as f:
            w = csv.DictWriter(f, fieldnames=[
                "kind", "entry_time_ms", "exit_time_ms", "entry_price", "exit_price",
                "exit_reason", "hold_min", "gross_pct", "net_pct", "funding_pct", "net_all_pct",
            ])
            w.writeheader()
            for t in sc["trades"]:
                t2 = dict(t)
                t2["entry_time_ms"] = ms_utc(t["entry_time_ms"])
                t2["exit_time_ms"] = ms_utc(t["exit_time_ms"])
                w.writerow(t2)
        print(f"CSV: {RESULTS / f'doge_trades_{tag}.csv'}")


if __name__ == "__main__":
    main()
