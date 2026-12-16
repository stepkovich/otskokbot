"""Главный модуль бота: тёплый старт, WebSocket-стримы, цикл обработки.

Питание стратегии — СЕКУНДНЫЕ свечи, собранные из aggTrade по WebSocket
от всех монет фьючерсов USDT-M (как в оригинальном исследовании;
секундных свечей у фьючерсов Binance нет — строим сами из тиков).

Конвейер:
  WS-стримы (цикл событий) -> SecondFeed -> закрытые секундные свечи
  -> queue.Queue -> поток обработки (движок + исполнитель, REST).
Ордера и telegram не блокируют приём тиков; таймер в потоке обработки
гасит тайм-ауты сделок по монетам без сделок (свеча не закрывается).

Бот работает 24/7: WS-клиент SDK сам переподключается и переподписывает
стримы, внешний супервизор перезапускает пайплайн при катастрофических
сбоях, состояние переживает рестарт (state.json).
"""

import asyncio
import logging
import math
import os
import queue
import signal
import sys
import threading
import time
from decimal import Decimal
from typing import Dict, List, Optional, Set

from binance_common.constants import WebsocketMode
from binance_common.utils import get_uuid
from binance_sdk_derivatives_trading_usds_futures.derivatives_trading_usds_futures import (
    ConfigurationWebSocketStreams,
    DerivativesTradingUsdsFutures,
)

from .config import Config
from .exchange import BinanceFutures
from .executor import Executor
from .feed import SecondFeed
from .models import Candle
from .persistence import load_state, save_state
from .strategy import StrategyEngine
from .telegram import TelegramNotifier

logger = logging.getLogger("otskokbot")

WS_STREAMS_PER_CONNECTION = 100  # лимит Binance — 200 стримов на соединение
WARM_WORKERS = 8                 # потоков предзагрузки истории
PROCESSING_TICK_S = 0.25         # период таймера тайм-аутов
SUBSCRIBE_CHUNK = 50              # стримов в одном SUBSCRIBE-сообщении
SUBSCRIBE_ATTEMPTS = 6           # попыток добиться полной подписки
RECONCILE_PERIOD_S = 300          # сверка позиций биржи с состоянием
RECONCILE_PERIOD_S = 300          # сверка позиций биржи с состоянием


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


class OtskokBot:
    """Собранный бот: биржа + стримы + движки + исполнитель."""

    def __init__(self, config: Config) -> None:
        self.config = config
        self.exchange = BinanceFutures(config)
        self.notifier = TelegramNotifier(config.telegram_token, config.telegram_chat_id)
        self.feeds: Dict[str, SecondFeed] = {}
        self.engines: Dict[str, StrategyEngine] = {}
        self.executor: Executor = None
        self.queue: "queue.Queue" = queue.Queue()
        self.ready = False
        self._stop = False
        self._stop_processing = False
        self._processing_thread: Optional[threading.Thread] = None
        self._ws_client: DerivativesTradingUsdsFutures = None

    async def close(self) -> None:
        """Аккуратно остановить поток обработки и WebSocket-соединение."""
        self._stop_processing = True
        if self._processing_thread is not None:
            self._processing_thread.join(timeout=3)
            self._processing_thread = None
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
            "Символов к торговле (USDT-M, TRADING): %d, режим=%s, rest=%s ws=%s, "
            "позиция=%s баланса кошелька",
            len(symbols), self.config.mode.value, self.config.rest_url, self.config.ws_url,
            self.config.position_fraction,
        )
        if not symbols:
            raise RuntimeError("Нет символов для торговли")

        # Режим позиций: one-way обязателен
        if not self.exchange.position_mode_one_way():
            logger.warning("Режим позиций hedge — переключаю в one-way")
            if not self.exchange.set_position_mode_one_way():
                raise RuntimeError("Требуется режим позиций one-way (уберите открытые ордера)")
        logger.info("Баланс USDT: %s (доступно: %s)",
                    self.exchange.usdt_balance(), self.exchange.available_usdt())

        # Состояние, фиды и движки
        saved = load_state(self.config.state_path)
        for s in symbols:
            self.feeds[s] = SecondFeed(s)
            self.engines[s] = StrategyEngine(s, state=saved.get(s))
        self.executor = Executor(
            self.exchange, self.notifier, self.engines, filters,
            position_fraction=self.config.position_fraction,
            on_state_change=lambda: save_state(self.engines, self.config.state_path),
        )

        # Сверка позиций биржи с состоянием (защита от «осиротевших» позиций
        # и от закрытых вне бота сделок — вручную, ликвидацией)
        self._reconcile_positions()

        # Тёплый старт: опорные закрытия последних минут (ДО подключения
        # WS — чтобы к первому тику опора «5 минут назад» уже была)
        await self._warm_start(symbols)

        # WebSocket-клиент: aggTrade всех символов (пул соединений)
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
        # SDK жёстко создаёт пул на ТРЁХ путях (market/public/private):
        # wss://.../market/stream, /public/stream, /private/stream — и
        # полноценный поток рыночных данных идёт только по market
        # (проверено замерами: на public/private стримы доходят единицами
        # сообщений в минуту; голый /stream биржа закрывает). Весь пул —
        # на рабочий /market/stream.
        client.websocket_streams.url_paths = ["market"]
        streams = [f"{s.lower()}@aggTrade" for s in symbols]

        await client.websocket_streams.create_connection()
        # Подписка у SDK соревновательная (гонки пула при старте могут
        # молча терять стримы) — подписываемся чанками и сверяемся
        # с сервером, пока все стримы не окажутся подписаны.
        await self._subscribe_streams(client, streams)
        self._ensure_callbacks(streams)
        logger.info("WebSocket подключён: %d aggTrade-стримов на %d соединениях",
                    len(streams), pool_size)

        # Поток обработки: движок + ордера + таймер тайм-аутов
        self._stop_processing = False
        self._processing_thread = threading.Thread(
            target=self._processing_loop, name="otskok-processing", daemon=True
        )
        self._processing_thread.start()
        self.ready = True
        logger.info("Тёплый старт завершён — бот в боевом режиме (секундные свечи)")

        # Живём вечно; периодически пишем состояние, лечим подписки,
        # сверяем позиции биржи с состоянием
        last_persist = 0.0
        last_reconcile = time.time()
        loop = asyncio.get_running_loop()
        while not self._stop:
            await asyncio.sleep(10)
            if time.time() - last_persist > 60:
                save_state(self.engines, self.config.state_path)
                last_persist = time.time()
                active = sum(1 for e in self.engines.values() if e.state.deals)
                logger.info(
                    "Пульс: очередь=%d, монет со сделками=%d, свечей BTCUSDT=%d",
                    self.queue.qsize(), active, len(self.feeds.get("BTCUSDT", SecondFeed("X"))),
                )
                await self._verify_subscriptions(streams)
            if time.time() - last_reconcile > RECONCILE_PERIOD_S:
                last_reconcile = time.time()
                # сверка в отдельном потоке: REST блокирующий,
                # приём тиков останавливать нельзя
                await loop.run_in_executor(None, self._reconcile_positions)

    async def _warm_start(self, symbols: List[str]) -> None:
        """Опорные закрытия последних минут по всем монетам (REST)."""
        loop = asyncio.get_running_loop()
        sem = asyncio.Semaphore(WARM_WORKERS)
        done = 0

        async def fetch_one(symbol: str) -> None:
            nonlocal done
            async with sem:
                try:
                    seeds = await loop.run_in_executor(
                        None, self.exchange.fetch_seed_closes, symbol
                    )
                    self.feeds[symbol].seed(seeds)
                except Exception as e:  # одна монета не должна ронять старт
                    logger.warning("Прогрев %s не удался: %s", symbol, e)
                finally:
                    done += 1
                    if done % 100 == 0:
                        logger.info("Тёплый старт: %d/%d монет", done, len(symbols))

        await asyncio.gather(*(fetch_one(s) for s in symbols))

    # ------------------------------------------------------------------ #
    #  Надёжная подписка на aggTrade-стримы
    # ------------------------------------------------------------------ #

    async def _server_subscriptions(self) -> Set[str]:
        """Реальные подписки по ответу сервера (по каждому соединению пула)."""
        ws = self._ws_client.websocket_streams
        connections = list(ws.connections)
        logger.info("Сверка подписок: соединений=%d", len(connections))
        subscribed: Set[str] = set()
        for connection in connections:
            msg = {"method": "LIST_SUBSCRIPTIONS", "id": get_uuid()}
            try:
                future = await ws.send_message(msg, connection)
                response = await asyncio.wait_for(future, timeout=10)
                if isinstance(response, dict):
                    subscribed.update(response.get("result", []))
            except Exception as e:
                logger.warning("LIST_SUBSCRIPTIONS (%s): %s", connection.id, e)
            finally:
                connection.pending_request.pop(msg["id"], None)
        return subscribed

    async def _subscribe_streams(self, client: DerivativesTradingUsdsFutures,
                                  streams: List[str]) -> None:
        """Подписка чанками с проверкой сервером до полного успеха."""
        for attempt in range(1, SUBSCRIBE_ATTEMPTS + 1):
            subscribed = await self._server_subscriptions()
            missing = [s for s in streams if s not in subscribed]
            logger.info("Подписка: %d/%d стримов (попытка %d)",
                        len(streams) - len(missing), len(streams), attempt)
            if not missing:
                return
            if attempt == SUBSCRIBE_ATTEMPTS:
                break
            for i in range(0, len(missing), SUBSCRIBE_CHUNK):
                await client.websocket_streams.subscribe(
                    missing[i:i + SUBSCRIBE_CHUNK])
                await asyncio.sleep(0.7)
            await asyncio.sleep(2.0)
        logger.error("Не удалось подписаться на все стримы — работаю на том, что есть")

    async def _verify_subscriptions(self, streams: List[str]) -> None:
        """Самолечение: переподписка потерянных стримов + колбэков."""
        subscribed = await self._server_subscriptions()
        missing = [s for s in streams if s not in subscribed]
        if missing:
            logger.warning("Потеряно %d подписок — переподписываю", len(missing))
            ws = self._ws_client.websocket_streams
            for i in range(0, len(missing), SUBSCRIBE_CHUNK):
                chunk = missing[i:i + SUBSCRIBE_CHUNK]
                try:
                    await ws.unsubscribe(chunk)  # SDK не подпишет «уже в карте»
                except Exception:
                    pass
                await asyncio.sleep(0.3)
                await ws.subscribe(chunk)
                await asyncio.sleep(0.7)
        self._ensure_callbacks(streams)

    def _ensure_callbacks(self, streams: List[str]) -> None:
        """Идемпотентная регистрация колбэков (после подписки/переподключения)."""
        ws = self._ws_client.websocket_streams
        for stream in streams:
            connection = ws.stream_connections.stream_connections_map.get(stream)
            if connection is None:
                continue  # стрим ещё не подписан
            if not connection.stream_callback_map.get(stream):
                ws.on("message", self._make_callback(stream), stream)

    # ------------------------------------------------------------------ #
    #  WebSocket aggTrade -> закрытые секундные свечи -> очередь
    # ------------------------------------------------------------------ #

    def _make_callback(self, stream: str):
        symbol_upper = stream.split("@")[0].upper()

        def cb(data: dict) -> None:
            try:
                # конверт combined-стрима: {"stream": ..., "data": {...}}
                event = data.get("data", data) if isinstance(data, dict) else {}
                price = event.get("p")
                ts = event.get("T")
                if not price or not ts:
                    return
                closed = self.feeds[symbol_upper].on_trade(Decimal(str(price)), int(ts))
                if closed is None or not self.ready:
                    return
                ref = self.feeds[symbol_upper].ref_close_5m_ago(closed.close_time)
                self.queue.put((symbol_upper, closed, ref))
            except Exception:
                logger.exception("Ошибка колбэка стрима %s", stream)

        return cb

    # ------------------------------------------------------------------ #
    #  Поток обработки: свечи -> движок -> ордера; таймер тайм-аутов
    # ------------------------------------------------------------------ #

    def _processing_loop(self) -> None:
        while not self._stop_processing:
            try:
                item = self.queue.get(timeout=PROCESSING_TICK_S)
            except queue.Empty:
                item = None
            try:
                if item is not None:
                    self._process_candle(*item)
                self._check_timeouts()
            except Exception:
                logger.exception("Ошибка потока обработки")
        logger.info("Поток обработки остановлен")

    def _process_candle(self, symbol: str, candle: Candle,
                        close_5m_ago: Decimal) -> None:
        """Одна закрытая свеча: решения движка + ордера."""
        try:
            engine = self.engines[symbol]
            actions = engine.process_closed_candle(candle, close_5m_ago)
            for action in actions:
                logger.info(
                    "%s: решение %s %s", symbol,
                    "ВХОД" if action.is_entry else "ВЫХОД",
                    action.kind.value,
                )
                self.executor.execute(symbol, action)  # синхронно: REST в этом потоке
        except Exception:
            logger.exception("Ошибка обработки свечи %s", symbol)

    def _check_timeouts(self) -> None:
        """Тайм-ауты сделок по монетам без сделок (свеча не закрывается)."""
        now_ms = int(time.time() * 1000)
        for symbol, engine in self.engines.items():
            if not engine.state.deals:
                continue
            actions = engine.process_timeout(now_ms, self.feeds[symbol].last_close)
            for action in actions:
                logger.info("%s: решение ВЫХОД %s (тайм-аут по таймеру)",
                            symbol, action.kind.value)
                self.executor.execute(symbol, action)

    # ------------------------------------------------------------------ #
    #  Сверка позиций: при старте и периодически из пульса
    # ------------------------------------------------------------------ #

    def _reconcile_positions(self) -> None:
        """Открытые позиции биржи против состояния.

        Вызывается при старте и периодически из пульса (в отдельном
        потоке). Позиция без сделки в состоянии — «сирота»: закрывается
        рыночным ордером (reduceOnly, чтобы не перевернуть позицию).
        Сделка без позиции — внешнее закрытие: сделка снимается,
        ставится пауза. Совпадение выходящего ордера по времени со
        сверкой безопасно: оба ордера reduceOnly, лишний получит -2022
        и обработается штатно.
        """
        try:
            positions = self.exchange.positions()
        except Exception as e:
            logger.error("Сверка позиций не удалась: %s", e)
            return
        anomalies = 0
        for p in positions:
            symbol = p.symbol
            amt = Decimal(str(p.position_amt))
            if symbol not in self.engines:
                continue
            engine = self.engines[symbol]
            if engine.state.deals:
                continue  # сверено
            # сирота — закрыть
            anomalies += 1
            try:
                qty = abs(amt)
                logger.warning("%s: позиция-сирота %s — закрываю", symbol, amt)
                if amt > 0:
                    self.exchange.market_sell(symbol, qty)
                else:
                    self.exchange.market_buy(symbol, qty, reduce_only=True)
                self.notifier.send(
                    f"⚠️ {symbol}: найдена и закрыта позиция без сделки ({amt})"
                )
            except Exception as e:
                logger.error("%s: не удалось закрыть позицию-сироту: %s", symbol, e)
        # сделки без позиций
        pos_symbols = {p.symbol for p in positions}
        for symbol, engine in self.engines.items():
            if not engine.state.deals:
                continue
            if symbol not in pos_symbols:
                anomalies += 1
                logger.warning("%s: сделка без позиции — внешнее закрытие, снимаю сделку", symbol)
                engine.state.deals.clear()
                engine.state.pause_until = int(time.time() * 1000) + 20 * 60 * 1000
                self.notifier.send(f"⚠️ {symbol}: позиция закрыта вне бота — сделки сняты")
        if positions or anomalies:
            logger.info("Сверка позиций: позиций %d, аномалий %d", len(positions), anomalies)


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
            await bot.run()
            await stop_event.wait()  # штатная остановка по сигналу
        except asyncio.CancelledError:
            raise
        except Exception:
            logger.exception("Сбой пайплайна — перезапуск через 10 секунд")
            bot.ready = False
            bot.queue = queue.Queue()
            try:
                await asyncio.sleep(10)
            except asyncio.CancelledError:
                raise
    await bot.close()
    save_state(bot.engines, config.state_path)
    logger.info("Бот остановлен, состояние сохранено")


def main() -> None:
    setup_logging()
    logger.info("=== Отскок-бот запуск (секундные свечи, все монеты) ===")
    try:
        asyncio.run(amain())
    except KeyboardInterrupt:
        logger.info("Прерывание с клавиатуры")


if __name__ == "__main__":
    main()
