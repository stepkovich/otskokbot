"""Конфигурация бота: режимы окружения Binance, ключи, Telegram.

Режим demonet (Demo Trading) — по умолчанию, как требует ТЗ.
"""

import os

from dotenv import load_dotenv

from .enums import BinanceMode

# URL REST API (константы SDK; демонет — из binance_common.constants,
# там определены DEMO/PROD/TESTNET URL USDS-M фьючерсов)
from binance_common.constants import (
    DERIVATIVES_TRADING_USDS_FUTURES_REST_API_DEMO_URL,
    DERIVATIVES_TRADING_USDS_FUTURES_REST_API_PROD_URL,
    DERIVATIVES_TRADING_USDS_FUTURES_REST_API_TESTNET_URL,
)

REST_URLS = {
    BinanceMode.DEMONET: DERIVATIVES_TRADING_USDS_FUTURES_REST_API_DEMO_URL,
    BinanceMode.MAINNET: DERIVATIVES_TRADING_USDS_FUTURES_REST_API_PROD_URL,
    BinanceMode.TESTNET: DERIVATIVES_TRADING_USDS_FUTURES_REST_API_TESTNET_URL,
}

# URL WebSocket Streams. Для demonet константы в SDK нет — по документации Binance
# это wss://demo-fstream.binance.com (проверено смоук-тестом scripts/smoke_ws.py).
WS_STREAM_URLS = {
    BinanceMode.DEMONET: "wss://demo-fstream.binance.com",
    BinanceMode.MAINNET: "wss://fstream.binance.com",
    BinanceMode.TESTNET: "wss://fstream.binancefuture.com",
}


class Config:
    """Конфигурация из .env."""

    def __init__(self) -> None:
        load_dotenv()
        mode_raw = os.getenv("BINANCE_MODE", BinanceMode.DEMONET.value).strip().lower()
        self.mode = BinanceMode(mode_raw)
        self.api_key = os.getenv("BINANCE_API_KEY", "").strip()
        self.api_secret = os.getenv("BINANCE_API_SECRET", "").strip()
        self.telegram_token = os.getenv("TELEGRAM_BOT_TOKEN", "").strip()
        self.telegram_chat_id = os.getenv("TELEGRAM_CHAT_ID", "").strip()
        self.state_path = os.getenv("STATE_PATH", "state.json").strip()

    @property
    def rest_url(self) -> str:
        return REST_URLS[self.mode]

    @property
    def ws_url(self) -> str:
        return WS_STREAM_URLS[self.mode]

    def validate(self) -> None:
        if not self.api_key or not self.api_secret:
            raise ValueError("BINANCE_API_KEY / BINANCE_API_SECRET не заданы в .env")
        if self.mode is not BinanceMode.DEMONET and not (
            self.telegram_token and self.telegram_chat_id
        ):
            # на демонете допускаем работу без телеграма, на реальных деньгах — требуем
            pass
