"""Бектест стратегии «Отскок» на реальных минутных свечах Binance.

Использует ТЕ ЖЕ САМЫЕ модули бота — otskokbot.strategy.StrategyEngine и
otskokbot.candles.CandleStore — т.е. проверяется ровно та логика, что
крутится в бою. Отличия от бота только в источнике свечей (архив вместо
WebSocket) и в исполнителе (симуляция вместо биржи):

- вход: рыночный ордер сразу после закрытия зелёной свечи-подтверждения ->
  цена исполнения = open СЛЕДУЮЩЕЙ свечи (в бою это первый тик после закрытия);
- выход: аналогично, open свечи, следующей за триггерной;
- комиссия тейкера 0.05% за сторону (VIP0 USDT-M), позиция ~100 USDT —
  на процентный результат размер позиции не влияет (комиссии пропорциональны).

Запуск: python backtest/run_backtest.py
"""

import csv
import logging
import statistics
import sys
import zipfile
from collections import Counter, deque
from datetime import datetime, timezone
from decimal import Decimal
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

from otskokbot.candles import CandleStore  # noqa: E402
from otskokbot.models import Candle, Fill, compute_result_pct  # noqa: E402
from otskokbot.strategy import StrategyEngine  # noqa: E402

BASE = Path(__file__).resolve().parent
DATA = BASE / "data" / "klines"
RESULTS = BASE / "results"

WARMUP_DAY = "2026-12-07"
EVAL_DAYS = [
    "2026-12-08", "2026-12-09", "2026-12-10", "2026-12-11",
    "2026-12-12", "2026-12-13", "2026-12-14",
]
NOTIONAL = Decimal("100")   # размер позиции для абсолютных комиссий (на % не влияет)
TAKER_FEE = Decimal("0.0005")  # 0.05% за сторону

# Прочтение фильтра «дно суток»: low (минимум цены, как в боте) или close
# (минимальное закрытие за 24 ч — альтернативное прочтение ТЗ).
LOW_MODE = "low"
for _arg in sys.argv[1:]:
    if _arg == "--low-mode=close":
        LOW_MODE = "close"


# --------------------------------------------------------------------- #
#  Быстрое хранилище: то же окно 1440 свечей, но дно суток за O(1)
#  (монотонная очередь), иначе 10 млн свечей x 1440 сканирований)
# --------------------------------------------------------------------- #

class FastStore(CandleStore):
    """Клон CandleStore c инкрементальными минимумами окна. Логика идентична."""

    def __init__(self, symbol: str) -> None:
        super().__init__(symbol)
        self._n = 0
        self._lows: deque = deque()    # (порядковый индекс, low), low возрастает
        self._closes: deque = deque()   # то же для закрытий (вариант «дно по close»)

    def merge_history(self, candles) -> None:
        super().merge_history(candles)
        self._n = len(self._candles)
        self._lows = deque()
        self._closes = deque()
        for i, c in enumerate(self._candles):
            while self._lows and self._lows[-1][1] >= c.low:
                self._lows.pop()
            self._lows.append((i, c.low))
            while self._closes and self._closes[-1][1] >= c.close:
                self._closes.pop()
            self._closes.append((i, c.close))

    def append_closed(self, candle: Candle) -> bool:
        if self._candles and candle.open_time <= self._candles[-1].open_time:
            return False
        maxlen = self._candles.maxlen
        dropped = None
        if maxlen and len(self._candles) == maxlen:
            dropped = self._n - maxlen  # порядковый индекс выпадающей свечи
        self._candles.append(candle)
        self._n += 1
        if dropped is not None:
            if self._lows and self._lows[0][0] == dropped:
                self._lows.popleft()
            if self._closes and self._closes[0][0] == dropped:
                self._closes.popleft()
        while self._lows and self._lows[-1][1] >= candle.low:
            self._lows.pop()
        self._lows.append((self._n - 1, candle.low))
        while self._closes and self._closes[-1][1] >= candle.close:
            self._closes.pop()
        self._closes.append((self._n - 1, candle.close))
        return True

    def context(self, candle: Candle):
        prev_close = None
        if len(self._candles) >= 2 and self._candles[-1].open_time == candle.open_time:
            prev_close = self._candles[-2].close
        low_24h = self._lows[0][1] if self._lows else None
        return prev_close, low_24h

    def min_close(self):
        """Минимальное закрытие за окно 24 ч (вариант прочтения ТЗ)."""
        return self._closes[0][1] if self._closes else None


# --------------------------------------------------------------------- #
#  Подсчёт событий движка из его же логов (воронка сигнал -> сделка)
# --------------------------------------------------------------------- #

class Funnel:
    PATTERNS = {
        "сигнал падения 4%/5мин": "sig_new",
        "запрещённый час": "hour_block",
        "вход отменён": "confirm_dead",
        "каскадный сигнал": "cascade_sig",
        "каскадного подтверждения": "cascade_dead",
    }

    def __init__(self) -> None:
        self.counts = Counter()

    def attach(self) -> None:
        class _H(logging.Handler):
            def emit(h, record):
                msg = record.getMessage()
                for pat, key in Funnel.PATTERNS.items():
                    if pat in msg:
                        self.counts[key] += 1
                        break

        log = logging.getLogger("otskokbot.strategy")
        log.setLevel(logging.INFO)
        log.propagate = False
        log.addHandler(_H())


# --------------------------------------------------------------------- #
#  Данные
# --------------------------------------------------------------------- #

def load_symbol(symbol: str):
    """Все свечи 8 дней одного символа, отсортированные и без дублей."""
    by_time = {}
    for date in [WARMUP_DAY] + EVAL_DAYS:
        path = DATA / symbol / f"{symbol}-1m-{date}.zip"
        if not path.exists():
            return None
        with zipfile.ZipFile(path) as z:
            name = z.namelist()[0]
            text = z.read(name).decode("ascii")
        lines = text.splitlines()
        for row in lines:
            parts = row.split(",")
            if not parts or not parts[0].isdigit():
                continue  # заголовок или пустая строка
            ot = int(parts[0])
            by_time[ot] = (
                ot,
                Decimal(parts[1]), Decimal(parts[2]),
                Decimal(parts[3]), Decimal(parts[4]),
                int(parts[6]),
            )
    return [by_time[t] for t in sorted(by_time)]


def to_candle(t) -> Candle:
    return Candle(
        open_time=t[0], open=t[1], high=t[2], low=t[3], close=t[4], close_time=t[5],
    )


# --------------------------------------------------------------------- #
#  Прогон одного символа
# --------------------------------------------------------------------- #

def run_symbol(symbol: str, trades: list, raw_signals: Counter) -> None:
    data = load_symbol(symbol)
    if not data or len(data) < 1446:  # прогрев 1440 + 6 свечей истории
        return
    store = FastStore(symbol)
    store.merge_history([to_candle(t) for t in data[:1440]])
    engine = StrategyEngine(symbol)
    seq = 0

    for i in range(1440, len(data)):
        candle = to_candle(data[i])
        if not store.append_closed(candle):
            continue
        prev_close, low_24h = store.context(candle)
        if LOW_MODE == "close":
            low_24h = store.min_close()
        close_5m = store.close_5m_ago()

        # сырой сигнал (до фильтров движка) — для воронки
        if close_5m is not None and candle.close <= close_5m * Decimal("0.96"):
            raw_signals[symbol] += 1

        actions = engine.process_closed_candle(candle, prev_close, low_24h, close_5m)

        for act in actions:
            nxt = data[i + 1] if i + 1 < len(data) else None
            fill_price = nxt[1] if nxt else act.ref_price  # open следующей свечи
            if act.is_entry:
                seq += 1
                qty = (NOTIONAL / fill_price)
                fee = (fill_price * qty * TAKER_FEE)
                engine.on_fill(
                    act.kind,
                    Fill(order_id=seq, qty=qty, avg_price=fill_price, fee=fee),
                    entry_candle_close_time=act.candle_close_time,
                )
            else:
                deal = act.deal
                exit_fee = fill_price * deal.qty * TAKER_FEE
                # арифметика — та же функция, что в боте (с комиссиями)
                net = compute_result_pct(
                    deal.entry_price, fill_price, deal.qty, deal.entry_fee, exit_fee
                )
                gross = (
                    (fill_price - deal.entry_price) / deal.entry_price * 100
                ).quantize(Decimal("0.01"))
                trades.append({
                    "symbol": symbol,
                    "kind": act.kind.value,
                    "entry_time": ms_utc(deal.entry_candle_close_time),
                    "exit_time": ms_utc(act.candle_close_time),
                    "entry_price": deal.entry_price,
                    "exit_price": fill_price,
                    "exit_reason": act.exit_reason.value,
                    "hold_min": (act.candle_close_time - deal.entry_candle_close_time) / 60000,
                    "gross_pct": gross,
                    "net_pct": net,
                    "fee_pct": (gross - net).quantize(Decimal("0.01")),
                })
                engine.on_exit_fill(act.kind, act.candle_close_time)


def ms_utc(ms: int) -> str:
    return datetime.fromtimestamp(ms / 1000, tz=timezone.utc).strftime("%Y-%m-%d %H:%M")


# --------------------------------------------------------------------- #
#  Отчёт
# --------------------------------------------------------------------- #

def report(trades: list, funnel: Counter, raw_total: int, n_symbols: int) -> str:
    lines = []
    days = len(EVAL_DAYS)
    p = lines.append

    p("=" * 64)
    p(f"БЕКТЕСТ «Отскок»: {EVAL_DAYS[0]} .. {EVAL_DAYS[-1]} ({days} дней)")
    p(f"Дно суток: минимум {'LOW' if LOW_MODE == 'low' else 'CLOSE'} за 24 ч, допуск 0,2%")
    p(f"Символов в прогоне: {n_symbols}")
    p("=" * 64)

    if not trades:
        p("Сделок нет.")
        p("")
        _funnel_lines(p, funnel, raw_total, 0)
        return "\n".join(lines)

    nets = [t["net_pct"] for t in trades]
    gross = [t["gross_pct"] for t in trades]
    wins = [t for t in trades if t["net_pct"] > 0]
    losers = [t for t in trades if t["net_pct"] <= 0]

    p(f"Сделок всего: {len(trades)}  =>  в среднем {len(trades)/days:.1f} в день")
    p(f"  первый вход: {sum(1 for t in trades if 'первый' in t['kind'])}")
    p(f"  каскад:      {sum(1 for t in trades if 'второй' in t['kind'])}")
    p("")
    p("Причина выхода:")
    for reason, cnt in Counter(t["exit_reason"] for t in trades).most_common():
        p(f"  {reason}: {cnt} ({cnt*100//len(trades)}%)")
    p("")
    avg_net = sum(nets) / len(nets)
    avg_gross = sum(gross) / len(gross)
    avg_fee = sum((t["fee_pct"] for t in trades), Decimal(0)) / len(trades)
    p(f"Winrate (net): {len(wins)*100//len(trades)}%  "
      f"({len(wins)} прибыльных / {len(losers)} убыточных)")
    p(f"Средний результат: net {avg_net:+.2f}%  (gross {avg_gross:+.2f}%, комиссии ~{avg_fee:.2f}%)")
    p(f"Медиана: net {statistics.median(nets):+.2f}%")
    p(f"Лучшая: {max(nets):+.2f}%   Худшая: {min(nets):+.2f}%")
    p(f"Суммарно за {days} дн.: net {sum(nets):+.2f}% суммарно по всем сделкам")
    p(f"Среднее время в сделке: {sum(t['hold_min'] for t in trades)/len(trades):.0f} мин")

    # по дням
    p("")
    p("Сделки по дням:")
    by_day = Counter(t["entry_time"][:10] for t in trades)
    for d in EVAL_DAYS:
        p(f"  {d}: {by_day.get(d, 0)}")

    # разрывы между сделками
    p("")
    times = sorted(t["entry_time"] for t in trades)
    gaps_min = [
        (datetime.strptime(b, "%Y-%m-%d %H:%M") - datetime.strptime(a, "%Y-%m-%d %H:%M")).total_seconds() / 60
        for a, b in zip(times, times[1:])
    ]
    if gaps_min:
        p(f"Разрыв между сделками: медиана {statistics.median(gaps_min):.0f} мин, "
          f"макс {max(gaps_min)/60:.1f} ч")

    # параллельность
    events = []
    for t in trades:
        events.append((t["entry_time"], 1))
        events.append((t["exit_time"], -1))
    events.sort(key=lambda e: (e[0], e[1]))
    cur = mx = 0
    for _, delta in events:
        cur += delta
        mx = max(mx, cur)
    p(f"Максимум позиций одновременно: {mx}")

    # топ символов
    p("")
    p("Топ-10 монет по числу сделок:")
    for sym, cnt in Counter(t["symbol"] for t in trades).most_common(10):
        sym_nets = [t["net_pct"] for t in trades if t["symbol"] == sym]
        p(f"  {sym}: {cnt} сделок, net {sum(sym_nets)/cnt:+.2f}% в среднем")

    # воронка
    p("")
    _funnel_lines(p, funnel, raw_total, len(trades))
    return "\n".join(lines)


def _funnel_lines(p, funnel: Counter, raw_total: int, n_trades: int) -> None:
    p("Воронка движка:")
    p(f"  сырой сигнал 4%/5мин:             {raw_total}")
    p(f"  отсечено запрещённым часом UTC:   {funnel['hour_block']}")
    p(f"  новых циклов «ждём зелёную»:       {funnel['sig_new']}")
    p(f"  зелёной за 10 мин нет — отмена:   {funnel['confirm_dead']}")
    p(f"  каскадных сигналов:               {funnel['cascade_sig']} (подтверждение умерло: {funnel['cascade_dead']})")
    p(f"  итого входов в сделку:            {n_trades}")


def main() -> None:
    logging.getLogger("otskokbot").setLevel(logging.WARNING)
    funnel = Funnel()
    funnel.attach()

    symbols = sorted(
        d.name for d in DATA.iterdir() if d.is_dir()
        and (d / f"{d.name}-1m-{WARMUP_DAY}.zip").exists()
        and all((d / f"{d.name}-1m-{day}.zip").exists() for day in EVAL_DAYS)
    )
    print(f"Символов к прогону: {len(symbols)}")

    trades: list = []
    raw_signals: Counter = Counter()
    for i, sym in enumerate(symbols):
        run_symbol(sym, trades, raw_signals)
        if (i + 1) % 100 == 0:
            print(f"  {i+1}/{len(symbols)}, сделок: {len(trades)}")

    RESULTS.mkdir(exist_ok=True)
    out = report(trades, funnel.counts, sum(raw_signals.values()), len(symbols))
    print(out)

    with open(RESULTS / f"summary_{LOW_MODE}.txt", "w", encoding="utf-8") as f:
        f.write(out + "\n")
    if trades:
        with open(RESULTS / f"trades_{LOW_MODE}.csv", "w", newline="", encoding="utf-8") as f:
            w = csv.DictWriter(f, fieldnames=list(trades[0].keys()))
            w.writeheader()
            w.writerows(trades)
        print(f"\nCSV: {RESULTS / ('trades_' + LOW_MODE + '.csv')}")


if __name__ == "__main__":
    main()
