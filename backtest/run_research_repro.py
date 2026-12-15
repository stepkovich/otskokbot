"""Репродукция исследования «Отскок» из чата разработки стратегии.

Чат: https://chat.z.ai/s/8e11a445-14f5-4b0d-8eb6-0f414cda267a
Монеты исследования (10): 1000PEPE, ADA, BNB, DOGE, ENA, ETH, HYPE, LTC,
NEAR, XRP. Слепое окно исследования: 2024-11 … 2026-11 (25 месяцев).

Сравниваем четыре варианта на ОФИЦИАЛЬНЫХ минутных свечах фьючерсов USDT-M
(данные — data.binance.vision, что качает fetch_research_history.py):

  a       — ТЗ как написано: дно суток = минимальная ЦЕНА (LOW) за 24 ч,
            вход после зелёной свечи (это то, что делает живой бот);
  b       — то же, но дно суток = минимальное ЗАКРЫТИЕ (CLOSE) за 24 ч —
            попытка воспроизвести фильтр 0.5+0.6 из исследования;
  c_open  — «оригинал 0.4» из исследования: первый вход СРАЗУ по сигналу
            (без зелёной свечи и без дна суток), каскад так же сразу;
            исполнение — по open следующей свечи (честная модель);
  c_close — тот же 0.4, но исполнение по закрытию триггерной свечи
            (как скорее всего считало исследование; на секундных данных
            «сразу» = цена закрытия сигнальной свечи).

Ожидания из чата для сравнения (слепая половина 2024-11..2026-11, 10 монет):
  0.4:          173 сделки (~7/мес), +57,5%, просадка −11,5%, худшая −1,1%
  0.5+0.6:      +7,2% (число сделок не названо; в портфеле 276−173=103)
  портфель:     276 сделок (~11/мес), +68,9%, просадка −15,8%

Запуск (каждый вариант отдельно):
  python backtest/run_research_repro.py --variant=a
  python backtest/run_research_repro.py --variant=b
  python backtest/run_research_repro.py --variant=c_open
  python backtest/run_research_repro.py --variant=c_close
"""

import argparse
import csv
import json
import logging
import statistics
import sys
import time
import zipfile
from collections import Counter, deque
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

DATA = BASE / "data" / "research"
RESULTS = BASE / "results" / "research"

SYMBOLS = [
    "1000PEPEUSDT", "ADAUSDT", "BNBUSDT", "DOGEUSDT", "ENAUSDT",
    "ETHUSDT", "HYPEUSDT", "LTCUSDT", "NEARUSDT", "XRPUSDT",
]
EVAL_START = int(datetime(2024, 11, 1, tzinfo=timezone.utc).timestamp() * 1000)
EVAL_END = int(datetime(2026, 12, 1, tzinfo=timezone.utc).timestamp() * 1000)

NOTIONAL = Decimal("100")
TAKER = Decimal("0.0005")          # 0,05%/сторона = 0,1% на круг, как в исследовании
DROP_K = Decimal("0.96")
BLOCKED_HOURS = {12, 14, 15, 21}
PROFIT1, LOSS1 = Decimal("1.015"), Decimal("0.993")
PROFIT2, LOSS2 = Decimal("1.02"), Decimal("0.99")
CASCADE_MS = 30 * 60_000
PAUSE_MS = 20 * 60_000
WARMUP = 1440


def iter_rows(symbol: str):
    """Все минутные свечи символа по порядку: (ot, open, high, low, close, ct)."""
    files = sorted((DATA / symbol).glob(f"{symbol}-1m-*.zip"))
    if not files:
        return
    for path in files:
        with zipfile.ZipFile(path) as z:
            text = z.read(z.namelist()[0]).decode("ascii")
        for row in text.splitlines():
            parts = row.split(",")
            if not parts or not parts[0].isdigit():
                continue
            ot = int(parts[0])
            ct = int(parts[6])
            if ot > 10 ** 14:
                ot //= 1000
                ct //= 1000
            yield ot, Decimal(parts[1]), Decimal(parts[2]), Decimal(parts[3]), Decimal(parts[4]), ct


def ms_utc(ms: int) -> str:
    return datetime.fromtimestamp(ms / 1000, tz=timezone.utc).strftime("%Y-%m-%d %H:%M")


# ------------------------------------------------------------------ #
#  Варианты a/b: движок бота (StrategyEngine), дно LOW или CLOSE
# ------------------------------------------------------------------ #

def run_engine_variant(low_mode: str):
    funnel = Funnel()
    funnel.attach()
    trades, raw_total, rows_total = [], 0, 0
    t0 = time.time()

    for symbol in SYMBOLS:
        store = FastStore(symbol)
        engine = StrategyEngine(symbol)
        warm: list = []
        pending: list = []
        seq = 0
        last_close = None
        symbol_rows = 0

        def resolve(actions, next_open):
            nonlocal seq
            for act in actions:
                if act.is_entry:
                    seq += 1
                    qty = NOTIONAL / next_open
                    engine.on_fill(
                        act.kind,
                        Fill(order_id=seq, qty=qty, avg_price=next_open,
                             fee=next_open * qty * TAKER),
                        entry_candle_close_time=act.candle_close_time,
                    )
                else:
                    deal = act.deal
                    exit_fee = next_open * deal.qty * TAKER
                    net = compute_result_pct(
                        deal.entry_price, next_open, deal.qty, deal.entry_fee, exit_fee
                    )
                    trades.append({
                        "symbol": symbol, "kind": act.kind.value,
                        "entry_ct": deal.entry_candle_close_time,
                        "exit_ct": act.candle_close_time,
                        "entry_price": str(deal.entry_price),
                        "exit_price": str(next_open),
                        "reason": act.exit_reason.value,
                        "net_pct": str(net),
                    })
                    engine.on_exit_fill(act.kind, act.candle_close_time)

        for ot, o, h, l, c, ct in iter_rows(symbol):
            rows_total += 1
            symbol_rows += 1
            last_close = c
            candle = Candle(open_time=ot, open=o, high=h, low=l, close=c, close_time=ct)

            if ot < EVAL_START:
                if len(warm) < WARMUP:
                    warm.append(candle)
                    if len(warm) == WARMUP:
                        store.merge_history(warm)
                else:
                    store.append_closed(candle)
                continue
            if ot >= EVAL_END:
                continue

            if pending:
                resolve(pending, o)
                pending = []

            if not store.append_closed(candle):
                continue
            prev_close, low_24h = store.context(candle)
            if low_mode == "close":
                low_24h = store.min_close()
            close5 = store.close_5m_ago()
            if close5 is not None and c <= close5 * DROP_K:
                raw_total += 1
            pending = engine.process_closed_candle(candle, prev_close, low_24h, close5)

        if pending:
            resolve(pending, last_close)

    return {
        "trades": trades, "raw_signals": raw_total, "rows": rows_total,
        "funnel": dict(funnel.counts), "seconds": round(time.time() - t0, 1),
    }


# ------------------------------------------------------------------ #
#  Варианты c_*: «оригинал 0.4» — мгновенный вход по сигналу
# ------------------------------------------------------------------ #

def run_c_variant(fill_mode: str):
    """0.4 из исследования: вход сразу по сигнальной свече, без фильтров
    «зелёная свеча» и «дно суток». Часы 12/14/15/21 — не торгуем, пауза
    после выхода 20 минут, каскад — повторный сигнал в течение 30 минут
    от первого сигнала. Выходы: 1,5/0,7/15 мин (первый), 2/1/15 (каскад),
    оба касания в свече — убыток (пессимистично).

    fill_mode: 'close' — исполнение по закрытию триггерной свечи (как
    считало исследование на секундных данных); 'open' — по open следующей
    свечи (честная модель для живой торговли).
    """
    trades, raw_total, hour_block, rows_total = [], 0, 0, 0
    t0 = time.time()

    for symbol in SYMBOLS:
        closes = deque(maxlen=6)
        # отложенные на open следующей свечи (только режим 'open'):
        #   ("entry", kind, ct_триггера) / ("exit", kind, reason, ct_триггера)
        pending: list = []
        first_sig = None    # close_time сигнальной свечи первого входа цикла
        cascade_done = True
        pause_until = 0
        deals = {}          # kind -> dict
        sym_raw = 0

        def enter(kind, fill_price, ct):
            qty = NOTIONAL / fill_price
            profit_k, loss_k = (PROFIT1, LOSS1) if kind == "первый" else (PROFIT2, LOSS2)
            deals[kind] = {
                "entry_price": fill_price, "qty": qty, "entry_ct": ct,
                "entry_fee": fill_price * qty * TAKER, "seen": 0,
                "profit": fill_price * profit_k, "loss": fill_price * loss_k,
            }

        def exit_deal(kind, fill_price, record_ct, reason):
            d = deals.pop(kind)
            exit_fee = fill_price * d["qty"] * TAKER
            net = compute_result_pct(d["entry_price"], fill_price, d["qty"],
                                     d["entry_fee"], exit_fee)
            trades.append({
                "symbol": symbol, "kind": kind,
                "entry_ct": d["entry_ct"], "exit_ct": record_ct,
                "entry_price": str(d["entry_price"]), "exit_price": str(fill_price),
                "reason": reason, "net_pct": str(net),
            })

        def check_exits(h_, l_, c_, ct):
            """Решение по выходам — по этой свече; пауза — с её же момента."""
            nonlocal pause_until
            for kind in list(deals):
                d = deals[kind]
                if ct <= d["entry_ct"]:
                    continue
                d["seen"] += 1
                reason = None
                if h_ >= d["profit"] and l_ <= d["loss"]:
                    reason = "убыток"
                elif h_ >= d["profit"]:
                    reason = "прибыль"
                elif l_ <= d["loss"]:
                    reason = "убыток"
                elif d["seen"] >= 15:
                    reason = "время"
                if reason:
                    pause_until = max(pause_until, ct + PAUSE_MS)
                    if fill_mode == "close":
                        exit_deal(kind, c_, ct, reason)
                    else:
                        pending.append(("exit", kind, reason, ct))

        for ot, o, h, l, c, ct in iter_rows(symbol):
            rows_total += 1
            closes.append(c)

            if ot < EVAL_START or ot >= EVAL_END:
                continue

            # 1) исполнение отложенного (open-режим) по open ЭТОЙ свечи;
            #    сделка входит по open, ct входа/выхода — от триггерной свечи
            if pending:
                for act in pending:
                    if act[0] == "entry":
                        enter(act[1], o, act[2])
                for act in pending:
                    if act[0] == "exit":
                        exit_deal(act[1], o, act[3], act[2])
                pending = []

            # 2) сигнал по закрытиям
            signal = len(closes) == 6 and c <= closes[0] * DROP_K
            hour_ok = (ct // 3_600_000) % 24 not in BLOCKED_HOURS
            if signal:
                sym_raw += 1

            # 3) выходы по активным сделкам (решение — по этой свече)
            check_exits(h, l, c, ct)

            # 4) мгновенный вход по сигналу
            if signal and hour_ok:
                in_window = first_sig is not None and ct <= first_sig + CASCADE_MS
                if not deals and not pending:
                    if in_window and not cascade_done:
                        # каскад после выхода первой — обвал продолжается
                        if fill_mode == "close":
                            enter("второй", c, ct)
                        else:
                            pending.append(("entry", "второй", ct))
                        cascade_done = True
                    elif ct >= pause_until:
                        if fill_mode == "close":
                            enter("первый", c, ct)
                        else:
                            pending.append(("entry", "первый", ct))
                        first_sig = ct
                        cascade_done = False
                elif (in_window and not cascade_done and not pending
                      and "первый" in deals):
                    if fill_mode == "close":
                        enter("второй", c, ct)
                    else:
                        pending.append(("entry", "второй", ct))
                    cascade_done = True
            elif signal:
                hour_block += 1

        raw_total += sym_raw

    return {
        "trades": trades, "raw_signals": raw_total, "rows": rows_total,
        "hour_block": hour_block, "seconds": round(time.time() - t0, 1),
    }


# ------------------------------------------------------------------ #
#  Отчёт
# ------------------------------------------------------------------ #

CLAIMS = (
    "ОЖИДАНИЯ ИЗ ЧАТА (слепое окно 2024-11..2026-11, 10 монет, секундные данные):\n"
    "  0.4 (мгновенный вход, без зелёной/дна): 173 сделки (~7/мес), +57,5%, "
    "просадка −11,5%, худшая −1,1%\n"
    "  0.5+0.6 (зелёная свеча + дно суток):    +7,2% (сделок ~103)\n"
    "  портфель 0.4+0.5+0.6:                    276 сделок (~11/мес), +68,9%, "
    "просадка −15,8%, худшая −1,1%"
)


def build_report(sc: dict, variant: str) -> str:
    trades = sc["trades"]
    lines = []
    p = lines.append
    p("=" * 68)
    names = {
        "a": "ВАРИАНТ A — ТЗ как написано (дно = мин LOW) — как живой бот",
        "b": "ВАРИАНТ B — дно = мин CLOSE (попытка воспроизвести 0.5+0.6)",
        "c_open": "ВАРИАНТ C (open) — оригинал 0.4: вход сразу по сигналу, "
                  "исполнение по open следующей свечи",
        "c_close": "ВАРИАНТ C (close) — оригинал 0.4: вход сразу по сигналу, "
                   "исполнение по закрытию триггерной свечи",
    }
    p(names[variant])
    p(f"Монеты: 10 из исследования. Окно: 2024-11-01 .. 2026-11-30 UTC (25 мес). "
      f"Свечей: {sc['rows']}, прогон {sc['seconds']} c")
    p(f"Сырых сигналов 4%/5мин: {sc['raw_signals']}"
      + (f" (отсечено запрещёнными часами: {sc['hour_block']})" if "hour_block" in sc else ""))
    p("=" * 68)

    if not trades:
        p("СДЕЛОК НЕТ.")
        if variant in ("a", "b") and "funnel" in sc:
            f = sc["funnel"]
            p(f"Воронка: окон подтверждения {f.get('sig_new', 0)}, "
              f"умерло без зелёной на дне {f.get('confirm_dead', 0)}, "
              f"каскадных сигналов {f.get('cascade_sig', 0)}")
        return "\n".join(lines)

    nets = [Decimal(t["net_pct"]) for t in trades]
    n_first = sum(1 for t in trades if t["kind"] == "первый")
    n_casc = sum(1 for t in trades if t["kind"] == "второй")
    wins = sum(1 for x in nets if x > 0)
    months = 25

    p(f"Сделок: {len(trades)} ({len(trades)/months:.1f} в месяц)   "
      f"первый вход: {n_first}, каскад: {n_casc}")
    p(f"Winrate: {wins*100//len(trades)}%  ({wins}/{len(trades)})")
    p(f"Средняя net: {sum(nets)/len(nets):+.3f}%   медиана: {statistics.median(nets):+.2f}%   "
      f"лучшая: {max(nets):+.2f}%   худшая: {min(nets):+.2f}%")
    p(f"Сумма на мин-номинал: {sum(nets):+.1f} п.п. за 25 мес")

    # на капитал: позиция 1/10, сложный процент
    equity, peak, dd = 1.0, 1.0, 0.0
    for x in nets:
        equity *= 1 + float(x) / 100 / 10
        peak = max(peak, equity)
        dd = max(dd, peak - equity)
    p(f"На капитал (позиция 1/10, сложный %): {(equity-1)*100:+.1f}% за 25 мес, "
      f"макс. просадка {dd*100:.1f} п.п.")

    by_sym = Counter(t["symbol"] for t in trades)
    p("")
    p("По монетам:")
    for sym, cnt in by_sym.most_common():
        sym_nets = [Decimal(t["net_pct"]) for t in trades if t["symbol"] == sym]
        p(f"  {sym:14s} {cnt:3d} сделок, средняя {sum(sym_nets)/cnt:+.2f}%, "
          f"сумма {sum(sym_nets):+.1f}")

    reasons = Counter(t["reason"] for t in trades)
    p("")
    p(f"Причины выхода: " + ", ".join(f"{k} {v}" for k, v in reasons.most_common()))
    return "\n".join(lines)


def main() -> None:
    logging.getLogger("otskokbot").setLevel(logging.WARNING)
    ap = argparse.ArgumentParser()
    ap.add_argument("--variant", required=True,
                    choices=["a", "b", "c_open", "c_close"])
    args = ap.parse_args()

    if args.variant in ("a", "b"):
        sc = run_engine_variant("low" if args.variant == "a" else "close")
    else:
        sc = run_c_variant("open" if args.variant == "c_open" else "close")

    RESULTS.mkdir(parents=True, exist_ok=True)
    out = CLAIMS + "\n\n" + build_report(sc, args.variant)
    print(out)
    (RESULTS / f"repro_{args.variant}.txt").write_text(out + "\n", encoding="utf-8")

    with open(RESULTS / f"repro_{args.variant}.json", "w", encoding="utf-8") as f:
        json.dump({
            "variant": args.variant,
            "raw_signals": sc["raw_signals"],
            "rows": sc["rows"],
            "n_trades": len(sc["trades"]),
            "trades": [
                {**t, "entry_ct": t["entry_ct"], "exit_ct": t["exit_ct"]}
                for t in sc["trades"]
            ],
        }, f, ensure_ascii=False)

    if sc["trades"]:
        with open(RESULTS / f"repro_trades_{args.variant}.csv", "w",
                  newline="", encoding="utf-8") as f:
            w = csv.DictWriter(f, fieldnames=list(sc["trades"][0].keys()))
            w.writeheader()
            for t in sc["trades"]:
                t2 = dict(t)
                t2["entry_ct"] = ms_utc(t["entry_ct"])
                t2["exit_ct"] = ms_utc(t["exit_ct"])
                w.writerow(t2)


if __name__ == "__main__":
    main()
