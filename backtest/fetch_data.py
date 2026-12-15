"""Загрузка минутных свечей USDT-M фьючерсов из официального архива Binance.

data.binance.vision — публичные дневные архивы, без лимитов REST API.
Кладёт зипы в backtest/data/klines/{SYMBOL}/{SYMBOL}-1m-{DATE}.zip.
Повторный запуск пропускает уже скачанное (кэш).

Запуск: python backtest/fetch_data.py
"""

import json
import os
import sys
from concurrent.futures import ThreadPoolExecutor, as_completed
from pathlib import Path

import requests

BASE = Path(__file__).resolve().parent
DATA = BASE / "data"
KLINES = DATA / "klines"
EXCHANGE_INFO = DATA / "exchange_info.json"

FUTURES_UM_DAILY = (
    "https://data.binance.vision/data/futures/um/daily/klines"
    "/{symbol}/1m/{symbol}-1m-{date}.zip"
)
# Список символов — из S3-листинга архива: все папки data/futures/um/daily/klines/*
# (мёртвые символы отсеются сами — на их дни придёт 404). В отличие от
# fapi/v1/exchangeInfo это не зависит от блокировок API по IP.
VISION_LIST_URL = "https://s3-ap-northeast-1.amazonaws.com/data.binance.vision"

# Окно бектеста: 7 полных дней оценки + 1 день прогрева (нужен полный
# 24-часовой запас истории для дна суток, как в тёплом старте бота).
WARMUP_DAY = "2026-12-07"
EVAL_DAYS = [
    "2026-12-08", "2026-12-09", "2026-12-10", "2026-12-11",
    "2026-12-12", "2026-12-13", "2026-12-14",
]
ALL_DAYS = [WARMUP_DAY] + EVAL_DAYS

THREADS = 16


def vision_symbols() -> list:
    """Все символы фьючерсов UM в архиве (листинг S3-папок)."""
    symbols, token, seen = [], None, 0
    while True:
        params = {
            "list-type": "2",
            "delimiter": "/",
            "prefix": "data/futures/um/daily/klines/",
            "max-keys": "1000",
        }
        if token:
            params["continuation-token"] = token
        r = requests.get(VISION_LIST_URL, params=params, timeout=30)
        r.raise_for_status()
        import xml.etree.ElementTree as ET

        ns = "{http://s3.amazonaws.com/doc/2006-03-01/}"
        root = ET.fromstring(r.text)
        for cp in root.iter(f"{ns}CommonPrefixes"):
            prefix = cp.find(f"{ns}Prefix").text  # data/futures/um/daily/klines/SYM/
            symbols.append(prefix.rstrip("/").rsplit("/", 1)[-1])
        is_truncated = root.find(f"{ns}IsTruncated")
        token_el = root.find(f"{ns}NextContinuationToken")
        if is_truncated is not None and is_truncated.text == "true" and token_el is not None:
            token = token_el.text
            seen += 1000
        else:
            break
    return sorted(set(symbols))


def fetch_one(symbol: str) -> tuple:
    """Скачать все дни одного символа. Возвращает (symbol, скачано, пропущено_404)."""
    ok, missing = 0, []
    for date in ALL_DAYS:
        out = KLINES / symbol / f"{symbol}-1m-{date}.zip"
        if out.exists():
            ok += 1
            continue
        url = FUTURES_UM_DAILY.format(symbol=symbol, date=date)
        try:
            r = requests.get(url, timeout=30)
            if r.status_code == 404:
                missing.append(date)
                continue
            r.raise_for_status()
            out.parent.mkdir(parents=True, exist_ok=True)
            out.write_bytes(r.content)
            ok += 1
        except Exception as e:
            print(f"  ! {symbol} {date}: {e}", file=sys.stderr)
            missing.append(date)
    return symbol, ok, missing


def main() -> None:
    symbols = vision_symbols()
    symbols = [s for s in symbols if s.endswith("USDT")]
    print(f"Символов USDT-M в архиве: {len(symbols)}")
    print(f"Дни: прогрев {WARMUP_DAY} + оценка {EVAL_DAYS[0]}..{EVAL_DAYS[-1]}")

    stats = {"full": 0, "partial": 0, "empty": 0}
    done = 0
    with ThreadPoolExecutor(max_workers=THREADS) as pool:
        futures = {pool.submit(fetch_one, s): s for s in symbols}
        for fut in as_completed(futures):
            symbol, ok, missing = fut.result()
            done += 1
            if not missing and ok == len(ALL_DAYS):
                stats["full"] += 1
            elif ok > 0:
                stats["partial"] += 1
            else:
                stats["empty"] += 1
            if done % 100 == 0:
                print(f"  {done}/{len(symbols)} символов, полных: {stats['full']}")

    print(f"Готово: {stats}")
    print("Полные символы (все 8 дней) идут в бектест; остальных пропускаем")


if __name__ == "__main__":
    main()
