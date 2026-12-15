"""Загрузка минутных свечей 10 монет исследования «Отскок» за слепое окно.

Монеты из чата разработки (https://chat.z.ai/s/8e11a445-...):
1000PEPEUSDT, ADAUSDT, BNBUSDT, DOGEUSDT, ENAUSDT, ETHUSDT, HYPEUSDT,
LTCUSDT, NEARUSDT, XRPUSDT — месячные архивы data.binance.vision (futures um),
октябрь 2024 (прогрев) .. ноябрь 2026 (слепое окно 2024-11..2026-11).

Всё качается параллельно: asyncio + aiohttp + asyncio.gather (семафор 8).

Запуск: python backtest/fetch_research_history.py
"""

import asyncio
import sys
import xml.etree.ElementTree as ET
from pathlib import Path

import aiohttp

BASE = Path(__file__).resolve().parent
DATA = BASE / "data" / "research"

SYMBOLS = [
    "1000PEPEUSDT", "ADAUSDT", "BNBUSDT", "DOGEUSDT", "ENAUSDT",
    "ETHUSDT", "HYPEUSDT", "LTCUSDT", "NEARUSDT", "XRPUSDT",
]
MONTH_FROM = "2024-10"   # прогрев для слепого окна с 2024-11-01
MONTH_TO = "2026-11"     # слепое окно исследования: 2024-11 ... 2026-11

S3_LISTING = "https://s3-ap-northeast-1.amazonaws.com/data.binance.vision"
S3_NS = "{http://s3.amazonaws.com/doc/2006-03-01/}"
CONCURRENCY = 8
RETRIES = 3


async def list_keys(session, prefix: str) -> list:
    keys, token = [], None
    while True:
        params = {"list-type": "2", "prefix": prefix, "max-keys": "1000"}
        if token:
            params["continuation-token"] = token
        async with session.get(S3_LISTING, params=params,
                               timeout=aiohttp.ClientTimeout(total=30)) as r:
            r.raise_for_status()
            text = await r.text()
        root = ET.fromstring(text)
        for cp in root.iter(f"{S3_NS}Contents"):
            key = cp.find(f"{S3_NS}Key").text
            if key.endswith(".zip"):
                keys.append(key)
        tok_el = root.find(f"{S3_NS}NextContinuationToken")
        if tok_el is None:
            break
        token = tok_el.text
    return keys


async def download(session, sem, key: str, stats: dict) -> None:
    fname = key.rsplit("/", 1)[-1]
    symbol = fname.split("-")[0]
    dest = DATA / symbol / fname
    if dest.exists() and dest.stat().st_size > 0:
        stats["cached"] += 1
        return
    url = f"https://data.binance.vision/{key}"
    async with sem:
        for attempt in range(1, RETRIES + 1):
            try:
                async with session.get(url, timeout=aiohttp.ClientTimeout(total=180)) as r:
                    if r.status == 404:
                        return
                    r.raise_for_status()
                    body = await r.read()
                dest.parent.mkdir(parents=True, exist_ok=True)
                dest.write_bytes(body)
                stats["ok"] += 1
                stats["bytes"] += len(body)
                return
            except Exception as e:  # noqa: BLE001
                if attempt == RETRIES:
                    stats["failed"] += 1
                    print(f"  FAIL {fname}: {e}", file=sys.stderr)
                    return
                await asyncio.sleep(2 * attempt)


async def main() -> None:
    sem = asyncio.Semaphore(CONCURRENCY)
    tasks = []
    stats = {"ok": 0, "cached": 0, "failed": 0, "bytes": 0}
    async with aiohttp.ClientSession() as session:
        for symbol in SYMBOLS:
            prefix = f"data/futures/um/monthly/klines/{symbol}/1m/"
            keys = await list_keys(session, prefix)
            # имя файла: SYMBOL-1m-YYYY-MM.zip
            months = [
                k for k in keys
                if MONTH_FROM
                <= k.rsplit("/", 1)[-1].removesuffix(".zip").removeprefix(f"{symbol}-1m-")
                <= MONTH_TO
            ]
            print(f"{symbol}: месяцев в окне {len(months)} "
                  f"({months[0][-9:-4] if months else '-'}.."
                  f"{months[-1][-9:-4] if months else '-'})")
            tasks.extend(download(session, sem, k, stats) for k in months)
        await asyncio.gather(*tasks)
    print(f"Скачано {stats['ok']} файлов ({stats['bytes']/1e6:.1f} МБ), "
          f"из кэша {stats['cached']}, ошибок {stats['failed']}")
    if stats["failed"]:
        raise SystemExit("Часть файлов не скачалась — перезапусти скрипт")


if __name__ == "__main__":
    asyncio.run(main())
