"""Персист состояния бота (state.json) — выживание в любых ситуациях.

Состояние пишется после каждого изменения; при рестарте бот поднимает
открытые сделки и продолжает ими управлять по тем же границам.
"""

import json
import logging
import os
import tempfile
from typing import Dict

from .models import CoinState
from .strategy import StrategyEngine

logger = logging.getLogger(__name__)

STATE_VERSION = 1


def save_state(engines: Dict[str, StrategyEngine], path: str) -> None:
    """Атомарно сохранить состояние всех монет с активной торговлей."""
    payload = {"version": STATE_VERSION, "symbols": {}}
    for symbol, engine in engines.items():
        st = engine.state
        has_activity = (
            st.deals
            or st.wait_deadline is not None
            or st.cascade_wait_deadline is not None
            or st.pause_until > 0
            or st.first_signal_time is not None
        )
        if has_activity:
            payload["symbols"][symbol] = st.model_dump()
    try:
        directory = os.path.dirname(os.path.abspath(path)) or "."
        os.makedirs(directory, exist_ok=True)
        fd, tmp = tempfile.mkstemp(dir=directory, prefix=".state_", suffix=".tmp")
        with os.fdopen(fd, "w", encoding="utf-8") as f:
            json.dump(payload, f, ensure_ascii=False)
        os.replace(tmp, path)
    except OSError as e:
        logger.error("Не удалось сохранить состояние: %s", e)


def load_state(path: str) -> Dict[str, CoinState]:
    """Загрузить сохранённое состояние монет."""
    if not os.path.exists(path):
        return {}
    try:
        with open(path, encoding="utf-8") as f:
            payload = json.load(f)
        if payload.get("version") != STATE_VERSION:
            logger.warning("Версия state.json другая — состояние игнорируется")
            return {}
        return {s: CoinState.model_validate(v) for s, v in payload.get("symbols", {}).items()}
    except (OSError, ValueError) as e:
        logger.error("Не удалось прочитать состояние: %s", e)
        return {}
