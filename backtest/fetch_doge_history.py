"""Загрузка ПОЛНОЙ истории DOGEUSDT (USDT-M фьючерс) из официальных архивов Binance.

data.binance.vision — публичные архивы биржи:
- месячные зипы (полные закрытые месяцы) — от листинга контракта до прошлого месяца;
- дневные зипы (текущий незакрытый месяц) — до вчерашнего дня.

Качаем две выгрузки:
- klines 1m   — свечи для бектеста (futures/um/{monthly,daily}/klines);
- fundingRate — ставки фандинга (futures/um/{monthly,daily}/fundingRate),
  чтобы учесть в бектесте реальные платежи за удержание позиции.

Всё скачивается параллельно: asyncio + aiohttp + asyncio.gather
с семафором на 8 одновременных соединений, с ретраями. Повторный запуск
пропускает уже скачанное (кэш).

Запуск: python backtest/fetch_doge_history.py
"""

import asyncio
import sys
import xml.etree.ElementTree as ET
from pathlib import Path

import aiohttp

SYMBOL = "DOGEUSDT"
BASE = Path(__file__).resolve().parent
DATA = BASE / "data" / "doge"
KLINES_DIR = DATA / "klines"
FUNDING_DIR = DATA / "funding"

S3_LISTING = "https://s3-ap-northeast-1.amazonaws.com/data.binance.vision"
S3_NS = "{http://s3.amazonaws.com/doc/2006-03-01/}"

CONCURRENCY = 8          # одновременных загрузок
RETRIES = 3              # попыток на файл
TIMEOUT_S = 120


async def list_keys(session: aiohttp.ClientSession, prefix: str) -> list:
    """Все ключи S3 под префиксом (с пагинацией). Только .zip."""
    keys: list = []
    token = None
    while True:
        params = {"list-type": "2", "prefix": prefix, "max-keys": "1000"}
        if token:
            params["continuation-token"] = token
        async with session.get(S3_LISTING, params=params, timeout=aiohttp.ClientTimeout(total=30)) as r:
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


def daily_only_after(monthly_keys: list, daily_keys: list, name_prefix: str) -> list:
    """Из дневных оставить только дни ПОСЛЕ последнего месячного архива.

    Месячные покрывают всё до конца прошлого месяца; дневные нужны лишь для
    хвоста (текущий месяц), чтобы не качать ~2500 лишних дневных файлов.
    """
    # имя файла: DOGEUSDT-1m-YYYY-MM.zip / DOGEUSDT-fundingRate-YYYY-MM.zip
    months = [
        k.rsplit("/", 1)[-1].removesuffix(".zip").removeprefix(name_prefix)
        for k in monthly_keys
    ]  # YYYY-MM
    cut = max(months) if months else ""
    out = []
    for k in daily_keys:
        # имя файла: DOGEUSDT-1m-YYYY-MM-DD.zip или DOGEUSDT-fundingRate-YYYY-MM-DD.zip
        ym = k.rsplit("/", 1)[-1].removesuffix(".zip").removeprefix(name_prefix)[:-3]  # YYYY-MM
        if ym <= cut:
            continue
        out.append(k)
    return out


async def download_key(
    session: aiohttp.ClientSession,
    sem: asyncio.Semaphore,
    key: str,
    dest_dir: Path,
    stats: dict,
) -> None:
    fname = key.rsplit("/", 1)[-1]
    dest = dest_dir / fname
    if dest.exists() and dest.stat().st_size > 0:
        stats["cached"] += 1
        return
    url = f"https://data.binance.vision/{key}"
    async with sem:
        for attempt in range(1, RETRIES + 1):
            try:
                async with session.get(url, timeout=aiohttp.ClientTimeout(total=TIMEOUT_S)) as r:
                    if r.status == 404:
                        stats["missing"] += 1
                        print(f"  404 (пропускаем): {fname}", file=sys.stderr)
                        return
                    r.raise_for_status()
                    body = await r.read()
                dest_dir.mkdir(parents=True, exist_ok=True)
                dest.write_bytes(body)
                stats["ok"] += 1
                stats["bytes"] += len(body)
                return
            except Exception as e:  # noqa: BLE001 — ретрай любой сетевой ошибки
                if attempt == RETRIES:
                    stats["failed"] += 1
                    print(f"  FAIL {fname}: {e}", file=sys.stderr)
                    return
                await asyncio.sleep(2 * attempt)


async def fetch_dataset(session, sem, kind: str, name_prefix: str, prefix_monthly: str, prefix_daily: str, out_dir: Path) -> None:
    monthly = await list_keys(session, prefix_monthly)
    daily_all = await list_keys(session, prefix_daily)
    daily = daily_only_after(monthly, daily_all, name_prefix)
    print(f"[{kind}] месячных: {len(monthly)}, дневных (хвост): {len(daily)}")
    keys = monthly + daily
    stats = {"ok": 0, "cached": 0, "missing": 0, "failed": 0, "bytes": 0}
    tasks = [download_key(session, sem, k, out_dir, stats) for k in keys]
    await asyncio.gather(*tasks)
    mb = stats["bytes"] / 1e6
    print(
        f"[{kind}] скачано {stats['ok']} файлов ({mb:.1f} МБ), из кэша {stats['cached']}, "
        f"404: {stats['missing']}, ошибок: {stats['failed']}"
    )
    if stats["failed"]:
        raise SystemExit(f"[{kind}] часть файлов не скачалась — перезапусти скрипт")


async def main() -> None:
    sem = asyncio.Semaphore(CONCURRENCY)
    async with aiohttp.ClientSession() as session:
        await fetch_dataset(
            session, sem, "klines 1m", f"{SYMBOL}-1m-",
            f"data/futures/um/monthly/klines/{SYMBOL}/1m/",
            f"data/futures/um/daily/klines/{SYMBOL}/1m/",
            KLINES_DIR,
        )
        await fetch_dataset(
            session, sem, "fundingRate", f"{SYMBOL}-fundingRate-",
            f"data/futures/um/monthly/fundingRate/{SYMBOL}/",
            f"data/futures/um/daily/fundingRate/{SYMBOL}/",
            FUNDING_DIR,
        )
    # короткая сводка по датасету
    zips = sorted(KLINES_DIR.glob("*.zip"))
    fund = sorted(FUNDING_DIR.glob("*.zip"))
    print(f"\nИтого: klines {len(zips)} зипов, funding {len(fund)} зипов в {DATA}")


if __name__ == "__main__":
    asyncio.run(main())
