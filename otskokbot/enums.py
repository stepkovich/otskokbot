"""Перечисления бота. Стиль — по образцу enums модуля binance-connector-python."""

from enum import Enum


class BinanceMode(str, Enum):
    """Режимы работы Binance: demonet | mainnet | testnet (по умолчанию demonet)."""

    DEMONET = "demonet"
    MAINNET = "mainnet"
    TESTNET = "testnet"


class DealKind(str, Enum):
    """Тип входа: первый вход в обвал или второй (каскад)."""

    FIRST = "первый"
    CASCADE = "второй (каскад)"


class ExitReason(str, Enum):
    """Причина выхода из сделки: прибыль / убыток / время."""

    PROFIT = "прибыль"
    LOSS = "убыток"
    TIMEOUT = "время"


class CoinPhase(str, Enum):
    """Фаза автомата состояния монеты."""

    IDLE = "IDLE"
    WAIT_FIRST = "WAIT_FIRST"
    ACTIVE_FIRST = "ACTIVE_FIRST"
    WAIT_CASCADE = "WAIT_CASCADE"
    ACTIVE_FIRST_AND_CASCADE = "ACTIVE_FIRST_AND_CASCADE"
    ACTIVE_CASCADE = "ACTIVE_CASCADE"
    PAUSED = "PAUSED"


class ActionType(str, Enum):
    """Тип действия, возвращаемого движком стратегии."""

    ENTER = "ENTER"
    EXIT = "EXIT"
