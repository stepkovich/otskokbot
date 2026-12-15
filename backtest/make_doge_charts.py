"""Графики полного бектеста DOGEUSDT (после backtest/run_doge_backtest.py).

Читает results/doge/doge_stats_*.json и архивы свечей, рисует 4 графика
в results/doge/charts/ (и дублирует в download/doge_backtest/, если есть).

Запуск: python backtest/make_doge_charts.py
"""

import json
import zipfile
from collections import Counter, deque
from datetime import datetime, timezone
from decimal import Decimal
from pathlib import Path

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import matplotlib.dates as mdates
import matplotlib.ticker as mticker

plt.rcParams["font.family"] = "DejaVu Sans"  # кириллица есть из коробки
plt.rcParams["axes.unicode_minus"] = False

BASE = Path(__file__).resolve().parent
DATA = BASE / "data" / "doge"
RESULTS = BASE / "results" / "doge"
CHARTS = RESULTS / "charts"

DROP_K = Decimal("0.96")


def utc(ms: int) -> datetime:
    return datetime.fromtimestamp(ms / 1000, tz=timezone.utc)


def load_streams():
    """Часовые точки цены + число сырых сигналов 4%/5мин по месяцам."""
    hour_t, hour_p = [], []
    sig_month: Counter = Counter()
    closes = deque(maxlen=6)
    n = 0
    for path in sorted((DATA / "klines").glob("DOGEUSDT-1m-*.zip")):
        with zipfile.ZipFile(path) as z:
            text = z.read(z.namelist()[0]).decode("ascii")
        for row in text.splitlines():
            parts = row.split(",")
            if not parts or not parts[0].isdigit():
                continue
            ot = int(parts[0])
            if ot > 10 ** 14:
                ot //= 1000
            c = Decimal(parts[4])
            closes.append(c)
            n += 1
            if n % 60 == 1:
                hour_t.append(utc(ot))
                hour_p.append(float(c))
            if len(closes) == 6 and c <= closes[0] * DROP_K:
                sig_month[utc(ot).strftime("%Y-%m")] += 1
    return hour_t, hour_p, sig_month


def main() -> None:
    CHARTS.mkdir(parents=True, exist_ok=True)
    st_close = json.loads((RESULTS / "doge_stats_close_0bp.json").read_text(encoding="utf-8"))
    st_low = json.loads((RESULTS / "doge_stats_low_0bp.json").read_text(encoding="utf-8"))
    trades = st_close["trades"]
    ent_t = [utc(t["entry_ms"]) for t in trades]
    ent_p = [float(t["entry_price"]) for t in trades]
    nets = [float(t["net_pct"]) for t in trades]

    hour_t, hour_p, sig_month = load_streams()
    print(f"Сырых сигналов по месяцам: {sum(sig_month.values())} "
          f"(движок: {st_close['raw_signals']})")

    # ---------------- 1. Цена и входы ----------------
    fig, ax = plt.subplots(figsize=(12, 5.5), constrained_layout=True)
    ax.plot(hour_t, hour_p, lw=0.7, color="#2b6cb0", label="DOGEUSDT (часовые закрытия)")
    ax.set_yscale("log")
    ax.yaxis.set_major_formatter(mticker.FuncFormatter(lambda v, _: f"{v:g}"))
    ax.yaxis.set_major_locator(mticker.FixedLocator([0.002, 0.005, 0.01, 0.02, 0.05, 0.1, 0.2, 0.4]))
    win = [t for t, n in zip(ent_t, nets) if n > 0]
    wp = [p for p, n in zip(ent_p, nets) if n > 0]
    lose = [t for t, n in zip(ent_t, nets) if n <= 0]
    lp = [p for p, n in zip(ent_p, nets) if n <= 0]
    ax.scatter(win, wp, marker="^", s=70, color="#2f9e44", zorder=5,
               label=f"вход, итог + ({len(win)})")
    ax.scatter(lose, lp, marker="v", s=70, color="#e03131", zorder=5,
               label=f"вход, итог − ({len(lose)})")
    ax.set_title("DOGEUSDT с листинга фьючерса (июль 2020) по 14.12.2026 и все входы стратегии\n"
                 "прочтение «дно суток = мин CLOSE»: 11 входов за 6,4 года; "
                 "прочтение «дно = мин LOW» (как в боте сейчас): 0 входов за всю историю")
    ax.set_ylabel("цена, USDT (лог. шкала)")
    ax.grid(alpha=0.3)
    ax.legend(loc="upper left", bbox_to_anchor=(0.0, 1.0), framealpha=0.9)
    ax.xaxis.set_major_locator(mdates.YearLocator())
    ax.xaxis.set_major_formatter(mdates.DateFormatter("%Y"))
    fig.savefig(CHARTS / "01_price_and_entries.png", dpi=150)
    plt.close(fig)

    # ---------------- 2. Сигналы по месяцам ----------------
    months = sorted(sig_month)
    xs = [datetime.strptime(m, "%Y-%m") for m in months]
    ys = [sig_month[m] for m in months]
    fig, ax = plt.subplots(figsize=(12, 4.5), constrained_layout=True)
    ax.bar(xs, ys, width=22, color="#748ffc", label="сырой сигнал 4%/5 мин")
    ax.set_ylabel("сигналов за месяц")
    ax.set_title("Сырые сигналы «падение ≥4% за 5 минут» по месяцам, DOGEUSDT, 2020–2026\n"
                 "(всего 1443 за 78 месяцев; входов из них — 11: фильтры «запрещённые часы» "
                 "и «дно суток + зелёная свеча» отсекают почти всё)")
    ax.grid(alpha=0.3, axis="y")
    ax2 = ax.twinx()
    tr_month = Counter(t.strftime("%Y-%m") for t in ent_t)
    ax2.scatter([datetime.strptime(m, "%Y-%m") for m in tr_month],
                [tr_month[m] for m in tr_month], color="#e8590c", s=55, zorder=5,
                label="входы в сделку (дно = мин CLOSE)")
    ax2.set_ylabel("входов за месяц", color="#e8590c")
    ax2.tick_params(axis="y", labelcolor="#e8590c")
    ax2.set_ylim(0, 2)
    ax.xaxis.set_major_locator(mdates.YearLocator())
    ax.xaxis.set_major_formatter(mdates.DateFormatter("%Y"))
    h1, l1 = ax.get_legend_handles_labels()
    h2, l2 = ax2.get_legend_handles_labels()
    ax.legend(h1 + h2, l1 + l2, loc="upper right")
    fig.savefig(CHARTS / "02_signals_per_month.png", dpi=150)
    plt.close(fig)

    # ---------------- 3. Воронка фильтров ----------------
    f_c, f_l = st_close["funnel"], st_low["funnel"]
    rows = [
        ("сырой сигнал 4%/5 мин", st_close["raw_signals"], st_low["raw_signals"]),
        ("окно подтверждения открыто\n(прошёл фильтр часов UTC)", f_c["sig_new"], f_l["sig_new"]),
        ("зелёная свеча на дне суток\n(вход в сделку)", len(trades), len(st_low["trades"])),
    ]
    fig, axes = plt.subplots(1, 2, figsize=(12, 4.2), constrained_layout=True, sharey=True)
    for ax, mode, color, title in (
        (axes[0], "low", "#e03131",
         "«Дно суток = минимальная ЦЕНА (LOW)»\n(как в боте сейчас) — 0 входов"),
        (axes[1], "close", "#2f9e44",
         "«Дно суток = минимальное ЗАКРЫТИЕ (CLOSE)»\n(альтернативное прочтение) — 11 входов"),
    ):
        labels = [r[0] for r in rows]
        vals = [r[1 if mode == "close" else 2] for r in rows]
        bars = ax.barh(range(len(rows))[::-1], vals, color=color, height=0.55)
        ax.set_yticks(range(len(rows))[::-1])
        ax.set_yticklabels(labels, fontsize=9)
        for b, v in zip(bars, vals):
            ax.text(b.get_width() + max(vals) * 0.02, b.get_y() + b.get_height() / 2,
                    str(v), va="center", fontsize=11, fontweight="bold")
        ax.set_title(title, fontsize=10)
        ax.set_xlim(0, max(vals) * 1.18)
        ax.grid(alpha=0.3, axis="x")
    fig.suptitle("Воронка стратегии по всей истории DOGEUSDT (2020-07 … 2026-12, 3,38 млн свечей):\n"
                 "почти все сигналы гибнут на фильтре «дно суток + зелёная свеча»", fontsize=11)
    fig.savefig(CHARTS / "03_funnel.png", dpi=150)
    plt.close(fig)

    # ---------------- 4. Результаты сделок ----------------
    fig, ax = plt.subplots(figsize=(12, 4.5), constrained_layout=True)
    colors = ["#2f9e44" if n > 0 else "#e03131" for n in nets]
    ax.bar(ent_t, nets, width=6, color=colors)
    for t, n in zip(ent_t, nets):
        ax.annotate(f"{n:+.2f}", (t, n), textcoords="offset points",
                    xytext=(0, 6 if n > 0 else -12), ha="center", fontsize=8)
    cum = []
    s = 0.0
    for n in nets:
        s += n
        cum.append(s)
    ax.plot(ent_t, cum, color="#1f2937", lw=1.5, marker="o", ms=4,
            label="кумулятив, п.п. на мин-номинал")
    ax.axhline(0, color="#888", lw=0.8)
    ax.set_ylabel("результат сделки, % (net с комиссией)")
    ax.set_title("Все 11 сделок за 6,4 года (дно = мин CLOSE, проскальзывание 0): "
                 "winrate 72%, средняя +0,32%, сумма +3,5 п.п.\n"
                 "худшая −5,10% (23.02.2021): стоп −0,7% пробит внутри минуты, "
                 "рыночный выход по факту — ниже уровня (это честно учтено)")
    ax.grid(alpha=0.3)
    ax.legend(loc="lower right")
    ax.xaxis.set_major_locator(mdates.YearLocator())
    ax.xaxis.set_major_formatter(mdates.DateFormatter("%Y"))
    fig.savefig(CHARTS / "04_trades.png", dpi=150)
    plt.close(fig)

    print(f"Готово: {CHARTS}")


if __name__ == "__main__":
    main()
