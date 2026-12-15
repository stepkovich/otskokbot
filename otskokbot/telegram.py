"""Уведомления в Telegram о каждой сделке.

Ошибки отправки не должны ронять бота — только предупреждение в лог.
"""

import logging
from typing import Optional

import requests

logger = logging.getLogger(__name__)


class TelegramNotifier:
    """Отправка сообщений в чат Telegram (если заданы токен и chat_id)."""

    def __init__(self, token: Optional[str], chat_id: Optional[str]) -> None:
        self.token = (token or "").strip()
        self.chat_id = (chat_id or "").strip()

    @property
    def enabled(self) -> bool:
        return bool(self.token and self.chat_id)

    def send(self, text: str) -> None:
        """Отправить сообщение; любая ошибка — только в лог."""
        if not self.enabled:
            logger.info("TELEGRAM (не настроен): %s", text.replace("\n", " | "))
            return
        try:
            resp = requests.post(
                f"https://api.telegram.org/bot{self.token}/sendMessage",
                json={
                    "chat_id": self.chat_id,
                    "text": text,
                    "parse_mode": "HTML",
                },
                timeout=5,
            )
            if resp.status_code != 200:
                logger.warning("Telegram отклонил сообщение: %s %s", resp.status_code, resp.text[:200])
        except requests.RequestException as e:
            logger.warning("Telegram не доступен: %s", e)
