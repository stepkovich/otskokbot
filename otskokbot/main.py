"""Главный модуль бота: тёплый старт, WebSocket-потоки, цикл обработки.

Питание стратегии — минутные свечи по WebSocket от всех монет фьючерсов
USDT-M. Хранятся последние 24 часа закрытых свечей на каждую монету
(для дна суток). Для тёплого старта история предзагружается по REST.

Бот работает 24/7: WebSocket-клиент SDK сам переподключается и
переподписывает стримы, внешний супервизор перезапускает пайплайн при
катастрофических сбоях, состояние переживает рестарт (state.json).
"""

import asyncio
import logging
import math
import os
import signal
import sys
import time
from decimal import Decimal
from typing import Dict, List

from binance_common.constants import WebsocketMode
from binance_sdk_derivatives_trading_usds_futures.derivatives_trading_usds_futures import (
    ConfigurationWebSocketStreams,
    DerivativesTradingUsdsFutures,
)

from .candles import CandleStore
from .config import Config
from .exchange import BinanceFutures
from .executor import Executor
from .models import Candle
from .persistence import load_state, save_state
from .strategy import StrategyEngine
from .telegram import TelegramNotifier

logger = logging.getLogger("otskokbot")

WS_STREAMS_PER_CONNECTION = 150  # лимит Binance — 200 стримов на соединение
WARM_WORKERS = 4                 # потоков для предзагрузки истории


def setup_logging() -> None:
    """Логи бота: файл logs/bot.log + консоль.

    Шумные INFO-логи SDK (каждое WS-сообщение) гасятся: уровень root — WARNING.
    """
    os.makedirs("logs", exist_ok=True)
    fmt = logging.Formatter("%(asctime)s %(levelname)s %(name)s: %(message)s")
    bot = logging.getLogger("otskokbot")
    bot.setLevel(logging.INFO)
    bot.propagate = False
    fh = logging.FileHandler("logs/bot.log", encoding="utf-8")
    fh.setFormatter(fmt)
    sh = logging.StreamHandler(sys.stdout)
    sh.setFormatter(fmt)
    bot.addHandler(fh)
    bot.addHandler(sh)
    logging.getLogger().setLevel(logging.WARNING)


def kline_to_candle(k: dict) -> Candle:
    """Поле k события kline-стрима -> Candle (строки биржи -> Decimal)."""
    return Candle(
        open_time=int(k["t"]),
        open=Decimal(k["o"]),
        high=Decimal(k["h"]),
        low=Decimal(k["l"]),
        close=Decimal(k["c"]),
        close_time=int(k["T"]),
    )


class OtskokBot:
    """Собранный бот: биржа + стримы + движки + исполнитель."""

    def __init__(self, config: Config) -> None:
        self.config = config
        self.exchange = BinanceFutures(config)
        self.notifier = TelegramNotifier(config.telegram_token, config.telegram_chat_id)
        self.stores: Dict[str, CandleStore] = {}
        self.engines: Dict[str, StrategyEngine] = {}
        self.executor: Executor = None
        self.queue: asyncio.Queue = asyncio.Queue()
        self.ready = False
        self._stop = False
        self._ws_client: DerivativesTradingUsdsFutures = None

    async def close(self) -> None:
        """Аккуратно закрыть WebSocket-соединение и сессию."""
        try:
            if self._ws_client is not None:
                await self._ws_client.websocket_streams.close_connection(close_session=True)
        except Exception:
            logger.warning("WS-соединение не закрылось штатно (не критично)")

    # ------------------------------------------------------------------ #
    #  Запуск
    # ------------------------------------------------------------------ #

    async def run(self) -> None:
        filters = self.exchange.trading_symbols_filters()
        symbols = sorted(filters)
        logger.info(
            "Символов к торговле (USDT-M, TRADING): %d, режим=%s, rest=%s ws=%s",
            len(symbols), self.config.mode.value, self.config.rest_url, self.config.ws_url,
        )
        if not symbols:
            raise RuntimeError("Нет символов для торговли")

        # Режим позиций: one-way обязателен
        if not self.exchange.position_mode_one_way():
            logger.warning("Режим позиций hedge — переключаю в one-way")
            if not self.exchange.set_position_mode_one_way():
                raise RuntimeError("Требуется режим позиций one-way (уберите открытые ордера)")
        logger.info("Баланс USDT: %s", self.exchange.usdt_balance())

        # Состояние и движки
        saved = load_state(self.config.state_path)
        for s in symbols:
            self.stores[s] = CandleStore(s)
            self.engines[s] = StrategyEngine(s, state=saved.get(s))
        self.executor = Executor(
            self.exchange, self.notifier, self.engines, filters,
            on_state_change=lambda: save_state(self.engines, self.config.state_path),
        )

        # Сверка позиций биржи с состоянием (защита от «осиротевших» позиций)
        await self._reconcile_positions()

        # WebSocket-клиент (пул соединений по 150 стримов)
        pool_size = math.ceil(len(symbols) / WS_STREAMS_PER_CONNECTION)
        ws_config = ConfigurationWebSocketStreams(
            stream_url=self.config.ws_url,
            mode=WebsocketMode.POOL,
            pool_size=pool_size,
            reconnect_delay=5000,
            reconnect_attempts=10,
        )
        client = DerivativesTradingUsdsFutures(config_ws_streams=ws_config)
        self._ws_client = client
        streams = [f"{s.lower()}@kline_1m" for s in symbols]

        await client.websocket_streams.create_connection()
        await client.websocket_streams.subscribe(streams)
        for stream in streams:
            client.websocket_streams.on("message", self._make_callback(stream), stream)
        logger.info("WebSocket подключён: %d стримов на %d соединениях", len(streams), pool_size)

        # Тёплый старт: предзагрузка истории 24ч по всем монетам
        warm_task = asyncio.create_task(self._warm_start(symbols))

        # Обработчик закрытых свечей
        worker = asyncio.create_task(self._worker())

        await warm_task
        self.ready = True
        logger.info("Тёплый старт завершён — бот в боевом режиме")

        # Живём вечно; периодически пишем состояние и рапортуем в лог
        last_persist = 0.0
        while not self._stop:
            await asyncio.sleep(10)
            if time.time() - last_persist > 60:
                save_state(self.engines, self.config.state_path)
                last_persist = time.time()
                active = sum(1 for e in self.engines.values() if e.state.deals)
                logger.info(
                    "Пульс: очередей=%d, монет с сделками=%d, свечей BTCUSDT=%d",
                    self.queue.qsize(), active, len(self.stores.get("BTCUSDT", CandleStore("X"))),
                )
        worker.cancel()
        warm_task.cancel()

    async def _warm_start(self, symbols: List[str]) -> None:
        """Предзагрузка истории 24ч по всем монетам (REST, потокобезопасно)."""
        loop = asyncio.get_running_loop()
        sem = asyncio.Semaphore(WARM_WORKERS)
        done = 0

        async def fetch_one(symbol: str) -> None:
            nonlocal done
            async with sem:
                try:
                    candles = await loop.run_in_executor(
                        None, self.exchange.fetch_history, symbol
                    )
                    self.stores[symbol].merge_history(candles)
                except Exception as e:  # одна монета не должна ронять старт
                    logger.warning("История %s не загружена: %s", symbol, e)
                finally:
                    done += 1
                    if done % 100 == 0:
                        logger.info("Тёплый старт: %d/%d монет", done, len(symbols))

        await asyncio.gather(*(fetch_one(s) for s in symbols))

    # ------------------------------------------------------------------ #
    #  WebSocket -> очередь закрытых свечей
    # ------------------------------------------------------------------ #

    def _make_callback(self, stream: str):
        symbol_upper = stream.split("@")[0].upper()

        def cb(data: dict) -> None:
            try:
                # конверт combined-стрима: {"stream": ..., "data": {...kline...}}
                event = data.get("data", data) if isinstance(data, dict) else {}
                k = event.get("k")
                if not k or not k.get("x"):
                    return  # интересуют только закрытые свечи
                self.queue.put_nowait((symbol_upper, kline_to_candle(k)))
            except Exception:
                logger.exception("Ошибка колбэка стрима %s", stream)

        return cb

    # ------------------------------------------------------------------ #
    #  Обработка закрытых свечей
    # ------------------------------------------------------------------ #

    async def _worker(self) -> None:
        """Единственный обработчик: добавление свечей + решения + ордера."""
        while True:
            symbol, candle = await self.queue.get()
            try:
                store = self.stores[symbol]
                if not store.append_closed(candle):
                    continue  # дубликат
                if not self.ready:
                    continue  # до тёплого старта стратегия не работает
                prev_close, low_24h = store.context(candle)
                close_5m = store.close_5m_ago()
                engine = self.engines[symbol]
                actions = engine.process_closed_candle(candle, prev_close, low_24h, close_5m)
                for action in actions:
                    logger.info(
                        "%s: решение %s %s", symbol,
                        "ВХОД" if action.is_entry else "ВЫХОД",
                        action.kind.value,
                    )
                    self.executor.execute(symbol, action)  # синхронно: ордер по закрытию свечи
            except Exception:
                logger.exception("Ошибка обработки свечи %s", symbol)

    # ------------------------------------------------------------------ #
    #  Сверка позиций при старте
    # ------------------------------------------------------------------ #

    async def _reconcile_positions(self) -> None:
        """Открытые позиции биржи против состояния.

        Позиция без сделки в состоянии — «сирота»: закрывается рыночным
        ордером (безопасность средств). Сделка без позиции — внешнее
        закрытие: сделка снимается, ставится пауза.
        """
        try:
            positions = self.exchange.positions()
        except Exception as e:
            logger.error("Сверка позиций не удалась: %s", e)
            return
        for p in positions:
            symbol = p.symbol
            amt = Decimal(str(p.position_amt))
            if symbol not in self.engines:
                continue
            engine = self.engines[symbol]
            if engine.state.deals:
                logger.info("%s: позиция %s сверена с состоянием", symbol, amt)
                continue
            # сирота — закрыть (reduceOnly, чтобы не перевернуть позицию)
            try:
                qty = abs(amt)
                logger.warning("%s: позиция-сирота %s — закрываю", symbol, amt)
                if amt > 0:
                    self.exchange.market_sell(symbol, qty)
                else:
                    self.exchange.market_buy(symbol, qty, reduce_only=True)
                self.notifier.send(f"⚠️ {symbol}: найдена и закрыта позиция без сделки ({amt})")
            except Exception as e:
                logger.error("%s: не удалось закрыть позицию-сироту: %s", symbol, e)
        # сделки без позиций
        pos_symbols = {p.symbol for p in positions}
        for symbol, engine in self.engines.items():
            if not engine.state.deals:
                continue
            if symbol not in pos_symbols:
                logger.warning("%s: сделка без позиции — внешнее закрытие, снимаю сделку", symbol)
                engine.state.deals.clear()
                engine.state.pause_until = int(time.time() * 1000) + 20 * 60 * 1000
                self.notifier.send(f"⚠️ {symbol}: позиция закрыта вне бота — сделки сняты")


async def amain() -> None:
    config = Config()
    config.validate()
    bot = OtskokBot(config)
    stop_event = asyncio.Event()

    def _signal(*_):
        logger.info("Останов по сигналу")
        bot._stop = True
        stop_event.set()

    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            loop.add_signal_handler(sig, _signal)
        except NotImplementedError:
            pass

    # Супервизор 24/7: перезапуск всего пайплайна при сбое
    while not stop_event.is_set():
        try:
            await asyncio.wait_for(bot.run(), timeout=None)
        except asyncio.CancelledError:
            raise
        except Exception:
            logger.exception("Сбой пайплайна — перезапуск через 10 секунд")
            bot.ready = False
            bot.queue = asyncio.Queue()
            try:
                await asyncio.sleep(10)
            except asyncio.CancelledError:
                raise
    await bot.close()
    save_state(bot.engines, config.state_path)
    logger.info("Бот остановлен, состояние сохранено")


def main() -> None:
    setup_logging()
    logger.info("=== Отскок-бот запуск ===")
    try:
        asyncio.run(amain())
    except KeyboardInterrupt:
        logger.info("Прерывание с клавиатуры")


if __name__ == "__main__":
    main()
