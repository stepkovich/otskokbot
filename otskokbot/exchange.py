"""Обёртка REST API биржи (SDK binance-sdk-derivatives-trading-usds-futures).

Биржа — единственный источник правды: все цены/количества берутся из ответов
биржи как строки и конвертируются в Decimal без потерь.
"""

import logging
import time
from decimal import Decimal
from typing import Dict, List

from binance_common.errors import Error as BinanceError, TooManyRequestsError
from binance_sdk_derivatives_trading_usds_futures.derivatives_trading_usds_futures import (
    ConfigurationRestAPI,
    DerivativesTradingUsdsFutures,
)

from .config import Config
from .models import Candle, Fill, SymbolFilters

logger = logging.getLogger(__name__)

HISTORY_CANDLES = 1440  # 24 часа минутных свечей


def _dec(value) -> Decimal:
    """Строка/число из ответа биржи -> Decimal без потерь."""
    return Decimal(str(value))


class BinanceFutures:
    """Тонкая обёртка над REST клиентом USDT-M фьючерсов."""

    def __init__(self, config: Config) -> None:
        self.config = config
        self.client = DerivativesTradingUsdsFutures(
            config_rest_api=ConfigurationRestAPI(
                api_key=config.api_key,
                api_secret=config.api_secret,
                base_path=config.rest_url,
                timeout=10000,
                retries=3,
                backoff=1000,
            )
        )
        self._rest = self.client.rest_api

    # ------------------------------------------------------------------ #
    #  Информация о рынке
    # ------------------------------------------------------------------ #

    def trading_symbols_filters(self) -> Dict[str, SymbolFilters]:
        """Все TRADING-символы с котировкой USDT и их фильтры (тиксайз и т.д.)."""
        info = self._rest.exchange_information().data()
        result: Dict[str, SymbolFilters] = {}
        for s in getattr(info, "symbols", []):
            if getattr(s, "status", "") != "TRADING":
                continue
            if getattr(s, "quote_asset", "") != "USDT":
                continue
            filters = {f.filter_type: f for f in s.filters}
            try:
                result[s.symbol] = SymbolFilters(
                    symbol=s.symbol,
                    tickSize=filters["PRICE_FILTER"].tick_size,
                    stepSize=filters["LOT_SIZE"].step_size,
                    minQty=filters["LOT_SIZE"].min_qty,
                    minNotional=filters["MIN_NOTIONAL"].notional,
                )
            except (KeyError, AttributeError) as e:
                logger.warning("Фильтры %s не разобраны: %s", s.symbol, e)
        return result

    def fetch_history(self, symbol: str) -> List[Candle]:
        """История закрытых минутных свечей за 24 часа (тёплый старт)."""
        data = self._rest.kline_candlestick_data(
            symbol=symbol, interval="1m", limit=HISTORY_CANDLES + 1
        ).data()
        now_ms = int(time.time() * 1000)
        candles = []
        for k in data or []:
            close_time = int(k[6])
            if close_time > now_ms:
                continue  # ещё формирующаяся свеча
            candles.append(Candle(
                open_time=int(k[0]),
                open=_dec(k[1]),
                high=_dec(k[2]),
                low=_dec(k[3]),
                close=_dec(k[4]),
                close_time=close_time,
            ))
        return candles[-HISTORY_CANDLES:]

    def current_price(self, symbol: str) -> Decimal:
        """Текущая цена символа (для пересчёта количества при отказе -4164)."""
        return _dec(self._rest.symbol_price_ticker(symbol=symbol).data().actual_instance.price)

    # ------------------------------------------------------------------ #
    #  Торговля
    # ------------------------------------------------------------------ #

    def market_buy(self, symbol: str, qty: Decimal, reduce_only: bool = False):
        """Рыночная покупка. Возвращает ответ биржи (RESULT)."""
        return self._rest.new_order(
            symbol=symbol,
            side="BUY",
            type="MARKET",
            quantity=str(qty),
            reduce_only="true" if reduce_only else None,
            new_order_resp_type="RESULT",
        ).data()

    def market_sell(self, symbol: str, qty: Decimal):
        """Рыночная продажа только на закрытие (reduceOnly — защита от переворота)."""
        return self._rest.new_order(
            symbol=symbol,
            side="SELL",
            type="MARKET",
            quantity=str(qty),
            reduce_only="true",
            new_order_resp_type="RESULT",
        ).data()

    def query_fill(self, symbol: str, order_id: int) -> Fill:
        """Исполнение ордера по ответу биржи (avgPrice на демонете — только в query_order)."""
        o = self._rest.query_order(symbol=symbol, order_id=order_id).data()
        return Fill(
            order_id=int(o.order_id),
            qty=_dec(o.executed_qty),
            avg_price=_dec(o.avg_price),
        )

    def income_commission(self, symbol: str, start_ms: int) -> Decimal:
        """Сумма комиссий (COMMISSION) по символу с момента времени — ответ биржи."""
        total = Decimal("0")
        rows = self._rest.get_income_history(
            symbol=symbol,
            income_type="COMMISSION",
            start_time=int(start_ms) - 5000,
            limit=100,
        ).data()
        for r in rows or []:
            total += _dec(r.income)
        return abs(total)

    # ------------------------------------------------------------------ #
    #  Аккаунт
    # ------------------------------------------------------------------ #

    def positions(self) -> List:
        """Открытые позиции (position_information_v3)."""
        rows = self._rest.position_information_v3().data()
        return [p for p in rows if _dec(getattr(p, "position_amt", "0")) != 0]

    def position_mode_one_way(self) -> bool:
        """Режим позиций one-way (нужен боту)."""
        pm = self._rest.get_current_position_mode().data()
        return getattr(pm, "dual_side_position", True) is False

    def set_position_mode_one_way(self) -> bool:
        try:
            self._rest.change_position_mode(dual_side_position="false")
            return True
        except BinanceError as e:
            logger.error("Не удалось переключить режим позиций в one-way: %s", e)
            return False

    def usdt_balance(self) -> Decimal:
        balances = self._rest.futures_account_balance_v3().data()
        for b in balances:
            if getattr(b, "asset", "") == "USDT":
                return _dec(b.balance)
        return Decimal("0")

    def cancel_all_orders(self, symbol: str) -> None:
        try:
            self._rest.cancel_all_open_orders(symbol=symbol)
        except BinanceError as e:
            logger.warning("cancel_all_open_orders(%s): %s", symbol, e)

    # ------------------------------------------------------------------ #

    @staticmethod
    def is_notional_error(e: BinanceError) -> bool:
        return "-4164" in str(getattr(e, "error_message", ""))

    @staticmethod
    def is_rate_limit(e: BinanceError) -> bool:
        return isinstance(e, TooManyRequestsError)
