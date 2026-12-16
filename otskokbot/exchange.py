"""Обёртка REST API биржи (SDK binance-sdk-derivatives-trading-usds-futures).

Биржа — единственный источник правды: все цены/количества берутся из ответов
биржи как строки и конвертируются в Decimal без потерь.
"""

import logging
import time
from decimal import Decimal
from typing import Dict, List, Tuple

from binance_common.errors import Error as BinanceError, TooManyRequestsError
from binance_sdk_derivatives_trading_usds_futures.derivatives_trading_usds_futures import (
    ConfigurationRestAPI,
    DerivativesTradingUsdsFutures,
)

from .config import Config
from .models import Fill, SymbolFilters

logger = logging.getLogger(__name__)

SEED_MINUTES = 7  # минут тёплого старта: окно сигнала 5 минут + запас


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

    def fetch_seed_closes(self, symbol: str) -> List[Tuple[int, Decimal]]:
        """Опорные закрытия последних минут (тёплый старт).

        Секундной истории у фьючерсов нет, а для сигнала «падение за
        5 минут» достаточно цепочки цен закрытия — берём закрытые
        минутные свечи. Возвращает [(close_time_ms, close), ...].
        """
        rows = self._rest.kline_candlestick_data(
            symbol=symbol, interval="1m", limit=SEED_MINUTES + 1
        ).data()
        now_ms = int(time.time() * 1000)
        seeds: List[Tuple[int, Decimal]] = []
        for k in rows or []:
            close_time = int(k[6])
            if close_time > now_ms:
                continue  # ещё формирующаяся свеча
            seeds.append((close_time, _dec(k[4])))
        return seeds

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

    def order_commission(self, symbol: str, order_id: int) -> Decimal:
        """Комиссия КОНКРЕТНОГО ордера — сумма commission его сделок.

        Источник — userTrades с фильтром по orderId (ответ биржи).
        Income history не привязана к ордеру: её временные окна ловят
        комиссии соседних ордеров (каскадный вход — комиссию первого
        входа, выход — все комиссии монеты за 8 часов), из-за чего
        результаты сделок искажались. Здесь комиссии точные.
        Пустой ответ (задержка записи) — до 3 попыток, затем 0.
        """
        for _ in range(3):
            try:
                rows = self._rest.account_trade_list(
                    symbol=symbol, order_id=order_id, limit=1000
                ).data()
            except BinanceError as e:
                logger.error("userTrades %s orderId=%s: %s", symbol, order_id, e)
                return Decimal("0")
            if rows:
                total = Decimal("0")
                for r in rows:
                    if getattr(r, "commission_asset", "USDT") != "USDT":
                        logger.warning(
                            "%s: комиссия ордера %s в %s (не USDT) — не учтена",
                            symbol, order_id, r.commission_asset,
                        )
                        continue
                    total += _dec(r.commission)
                return total
            time.sleep(0.3)  # записи userTrades могут появляться с задержкой
        logger.warning("userTrades %s orderId=%s пуст — комиссия принята за 0",
                       symbol, order_id)
        return Decimal("0")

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
        """Баланс кошелька USDT."""
        for b in self._rest.futures_account_balance_v3().data():
            if getattr(b, "asset", "") == "USDT":
                return _dec(b.balance)
        return Decimal("0")

    def available_usdt(self) -> Decimal:
        """Доступный (свободный) баланс USDT — из него считается позиция."""
        for b in self._rest.futures_account_balance_v3().data():
            if getattr(b, "asset", "") == "USDT":
                avail = getattr(b, "available_balance", None)
                return _dec(avail) if avail is not None else _dec(b.balance)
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
    def is_reduce_only_rejected(e: BinanceError) -> bool:
        """-2022: reduceOnly-продажа отклонена, позиции сокращать нечего —
        позиция закрыта вне бота (вручную/ликвидацией)."""
        return "-2022" in str(getattr(e, "error_message", "")) or \
            "reduceonly" in str(getattr(e, "error_message", "")).lower()

    @staticmethod
    def is_rate_limit(e: BinanceError) -> bool:
        return isinstance(e, TooManyRequestsError)
