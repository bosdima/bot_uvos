#!/usr/bin/env python3
"""
UVEOS Telegram Bot
Порядок работы:
  1) Старт → сразу запускается Telegram polling
  2) Команды принимаются с первой секунды
  3) /search → health-check сайта → запуск поиска второй переменной УВЭОС
  4) Ежечасные отчёты, устойчивость к 429/timeout
"""

import os
import re
import sys
import json
import time
import socket
import logging
import threading
from datetime import datetime, timedelta
from pathlib import Path
from logging.handlers import RotatingFileHandler
from typing import Optional, Dict, List

import requests

# --- Форсируем IPv4 ---
import requests.packages.urllib3.util.connection as urllib3_cn
def _allowed_gai_family():
    return socket.AF_INET
urllib3_cn.allowed_gai_family = _allowed_gai_family
# -----------------------

from dotenv import load_dotenv
load_dotenv()

logger = logging.getLogger("uveos")


# ============================================================
# Конфиг
# ============================================================

class Config:
    def __init__(self):
        self.bot_token = os.getenv("BOT_TOKEN", "").strip()
        self.chat_id = os.getenv("CHAT_ID", "").strip()
        self.vin = os.getenv("VIN", "Z94C241ABJR081114").strip()

        self.target_url = os.getenv("TARGET_URL", "https://elpts.ru/uveos/")
        self.form_identifier = os.getenv("FORM_IDENTIFIER", "identifier")
        self.form_iccid = os.getenv("FORM_ICCID", "iccid")

        self.search_start = int(os.getenv("SEARCH_START", "8970177000026560000"))
        self.search_end = int(os.getenv("SEARCH_END", "8970177000026569999"))
        self.search_step = int(os.getenv("SEARCH_STEP", "1000"))

        self.report_interval = int(os.getenv("REPORT_INTERVAL", "3600"))
        self.max_runtime_hours = int(os.getenv("MAX_RUNTIME_HOURS", "24"))

        self.max_retries = int(os.getenv("MAX_RETRIES", "3"))
        self.timeout = int(os.getenv("TIMEOUT", "30"))
        self.delay_between_requests = float(os.getenv("DELAY_BETWEEN_REQUESTS", "1.0"))

        self.log_level = os.getenv("LOG_LEVEL", "INFO")
        self.log_max_size = int(os.getenv("LOG_MAX_SIZE", "500000"))
        self.log_backup_count = int(os.getenv("LOG_BACKUP_COUNT", "3"))

        self.telegram_proxy = os.getenv("TELEGRAM_PROXY", "").strip()
        self.auto_start = os.getenv("AUTO_START", "false").strip().lower() in ("1", "true", "yes")

        # Паттерны (замените на реальные под сайт!)
        self.success_patterns = [
            r"сведения\s+(?:есть|найдены|о\s+увэос)",
            r"увэос\s+(?:найден|подтвержден|действителен)",
            r"идентификатор\s+увэос\s*:",
            r"iccid\s+(?:найден|подтвержден|действителен)",
        ]
        self.fail_patterns = [
            r"не\s+найден",
            r"отсутств",
            r"недействителен",
            r"ошибка\s+поиска",
            r"нет\s+сведений",
        ]


# ============================================================
# Утилиты
# ============================================================

def setup_logging(cfg: Config):
    logger.setLevel(getattr(logging, cfg.log_level.upper(), logging.INFO))
    fmt = logging.Formatter("%(asctime)s - %(name)s - %(levelname)s - %(message)s")

    fh = RotatingFileHandler(
        "uveos_agent.log",
        maxBytes=cfg.log_max_size,
        backupCount=cfg.log_backup_count,
        encoding="utf-8",
    )
    fh.setFormatter(fmt)
    logger.addHandler(fh)

    ch = logging.StreamHandler()
    ch.setFormatter(fmt)
    logger.addHandler(ch)


def ensure_dirs():
    for d in ("logs", "results", "temp"):
        Path(d).mkdir(exist_ok=True)


# ============================================================
# TelegramClient
# ============================================================

class TelegramClient:
    def __init__(self, token: str, proxy: str = ""):
        self.token = token
        self.base = f"https://api.telegram.org/bot{token}"
        self.session = requests.Session()
        if proxy:
            self.session.proxies = {"https": proxy, "http": proxy}
            logger.info(f"🌐 Telegram через прокси: {proxy}")
        adapter = requests.adapters.HTTPAdapter(
            pool_connections=10, pool_maxsize=10, max_retries=0
        )
        self.session.mount("https://", adapter)
        self._lock = threading.Lock()
        self._last_retry_after = 0

    # ---------- отправка ----------
    def send(self, chat_id: str, text: str, parse_mode: str = "HTML") -> bool:
        chunks = [text[i:i + 4000] for i in range(0, len(text), 4000)] or [text]
        ok = True
        for chunk in chunks:
            if not self._send_one(chat_id, chunk, parse_mode):
                ok = False
        return ok

    def _send_one(self, chat_id: str, text: str, parse_mode: str) -> bool:
        url = f"{self.base}/sendMessage"
        for attempt in range(5):
            try:
                with self._lock:
                    r = self.session.post(url, timeout=40, data={
                        "chat_id": chat_id,
                        "text": text,
                        "parse_mode": parse_mode,
                        "disable_web_page_preview": True,
                    })
                if r.status_code == 200:
                    return True
                if r.status_code == 429:
                    try:
                        retry_after = int(r.json().get("parameters", {}).get("retry_after", 5))
                    except Exception:
                        retry_after = 5
                    logger.warning(f"sendMessage 429, ждём {retry_after}с ({attempt+1}/5)")
                    time.sleep(retry_after)
                    continue
                logger.error(f"sendMessage -> {r.status_code}: {r.text[:200]}")
                return False
            except requests.Timeout:
                logger.warning(f"sendMessage timeout ({attempt+1}/5)")
                time.sleep(3 * (attempt + 1))
            except Exception as e:
                logger.error(f"sendMessage exception: {e}")
                time.sleep(3)
        return False

    # ---------- получение ----------
    def get_updates_once(self, offset: int, long_poll: int = 20) -> Optional[List[Dict]]:
        """
        Один вызов getUpdates.
        - список updates (возможно пустой) — успех
        - None — ошибка/429 (caller решает, что делать)
        """
        url = f"{self.base}/getUpdates"
        try:
            with self._lock:
                r = self.session.post(url, timeout=long_poll + 15, data={
                    "offset": offset,
                    "timeout": long_poll,
                    "allowed_updates": json.dumps(["message"]),
                })
            if r.status_code == 200:
                data = r.json()
                if data.get("ok"):
                    return data.get("result", [])
                return None
            if r.status_code == 429:
                try:
                    retry_after = int(r.json().get("parameters", {}).get("retry_after", 5))
                except Exception:
                    retry_after = 5
                logger.warning(f"getUpdates 429, caller подождёт {retry_after}с")
                self._last_retry_after = retry_after
                return None
            logger.error(f"getUpdates -> {r.status_code}: {r.text[:200]}")
            return None
        except requests.Timeout:
            # нормально для long polling — нет новых сообщений
            return []
        except Exception as e:
            logger.error(f"getUpdates exception: {e}")
            return None


# ============================================================
# Бот
# ============================================================

class UVEOSBot:
    def __init__(self, cfg: Config):
        self.cfg = cfg
        self.tg = TelegramClient(cfg.bot_token, cfg.telegram_proxy)

        self.search_running = False
        self.search_thread: Optional[threading.Thread] = None
        self.monitor_thread: Optional[threading.Thread] = None
        self.stop_event = threading.Event()

        self.start_time: Optional[datetime] = None
        self.current_iccid = cfg.search_start
        self.total_checks = 0
        self.successful_checks = 0
        self.failed_checks = 0
        self.last_found_iccid: Optional[str] = None
        self.session_id: Optional[str] = None
        self.state_lock = threading.Lock()

        self.update_offset = 0
        self.allowed_chats = set()
        if cfg.chat_id:
            self.allowed_chats.add(str(cfg.chat_id))

        self.site_available = False

        self._load_state()

    # ---------- Состояние поиска ----------

    def _state_path(self) -> Path:
        return Path("temp/search_state.json")

    def _load_state(self):
        try:
            if self._state_path().exists():
                data = json.loads(self._state_path().read_text(encoding="utf-8"))
                self.session_id = data.get("session_id")
                self.current_iccid = int(data.get("current_iccid", self.cfg.search_start))
                self.total_checks = int(data.get("total_checks", 0))
                self.successful_checks = int(data.get("successful_checks", 0))
                self.failed_checks = int(data.get("failed_checks", 0))
                self.last_found_iccid = data.get("last_found_iccid")
                st = data.get("start_time")
                self.start_time = datetime.fromisoformat(st) if st else None
                logger.info(f"📁 Состояние восстановлено: ICCID={self.current_iccid}")
        except Exception as e:
            logger.error(f"Ошибка загрузки состояния: {e}")

    def _save_state(self):
        with self.state_lock:
            try:
                self._state_path().write_text(json.dumps({
                    "session_id": self.session_id,
                    "start_time": self.start_time.isoformat() if self.start_time else None,
                    "current_iccid": self.current_iccid,
                    "total_checks": self.total_checks,
                    "successful_checks": self.successful_checks,
                    "failed_checks": self.failed_checks,
                    "last_found_iccid": self.last_found_iccid,
                }, ensure_ascii=False, indent=2), encoding="utf-8")
            except Exception as e:
                logger.error(f"Ошибка сохранения состояния: {e}")

    def _reset_state(self):
        self.session_id = f"search_{datetime.now().strftime('%Y%m%d_%H%M%S')}"
        self.start_time = datetime.now()
        self.current_iccid = self.cfg.search_start
        self.total_checks = 0
        self.successful_checks = 0
        self.failed_checks = 0
        self.last_found_iccid = None
        self._save_state()

    # ---------- Offset для Telegram ----------

    def _offset_path(self) -> Path:
        return Path("temp/tg_offset.json")

    def _load_offset(self):
        try:
            if self._offset_path().exists():
                data = json.loads(self._offset_path().read_text(encoding="utf-8"))
                self.update_offset = int(data.get("offset", 0))
                logger.info(f"📁 Telegram offset восстановлен: {self.update_offset}")
        except Exception as e:
            logger.error(f"Ошибка загрузки offset: {e}")

    def _save_offset(self):
        try:
            self._offset_path().write_text(
                json.dumps({"offset": self.update_offset}), encoding="utf-8"
            )
        except Exception as e:
            logger.error(f"Ошибка сохранения offset: {e}")

    # ---------- Health-check сайта ----------

    def _check_site_available(self) -> bool:
        headers = {
            "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
                          "(KHTML, like Gecko) Chrome/120.0 Safari/537.36",
            "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
            "Accept-Language": "ru-RU,ru;q=0.9,en;q=0.8",
        }
        for attempt in range(1, 4):
            try:
                r = requests.get(
                    self.cfg.target_url,
                    headers=headers,
                    timeout=self.cfg.timeout,
                    allow_redirects=True,
                )
                if 200 <= r.status_code < 400:
                    logger.info(f"🌐 Сайт доступен (HTTP {r.status_code})")
                    return True
                logger.warning(f"🌐 Сайт ответил HTTP {r.status_code} (попытка {attempt}/3)")
            except requests.Timeout:
                logger.warning(f"🌐 Таймаут до сайта (попытка {attempt}/3)")
            except Exception as e:
                logger.warning(f"🌐 Ошибка доступа к сайту: {e} (попытка {attempt}/3)")
            if attempt < 3:
                time.sleep(5 * attempt)
        logger.error("🌐 Сайт недоступен после 3 попыток")
        return False

    # ---------- Проверка ICCID ----------

    def _analyze_response(self, html: str) -> Optional[bool]:
        text = html.lower()
        for pat in self.cfg.fail_patterns:
            if re.search(pat, text):
                return False
        for pat in self.cfg.success_patterns:
            if re.search(pat, text):
                return True
        return None

    def _check_iccid(self, iccid: str) -> Dict:
        result = {
            "iccid": iccid,
            "vin": self.cfg.vin,
            "timestamp": datetime.now().isoformat(),
            "status_code": 0,
            "success": False,
            "found": None,
            "error": None,
            "message": "",
            "snippet": "",
        }
        headers = {
            "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
                          "(KHTML, like Gecko) Chrome/120.0 Safari/537.36",
            "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
            "Accept-Language": "ru-RU,ru;q=0.9,en;q=0.8",
            "Referer": self.cfg.target_url,
            "Origin": "https://elpts.ru",
        }
        form_data = {self.cfg.form_identifier: self.cfg.vin, self.cfg.form_iccid: iccid}

        for attempt in range(1, self.cfg.max_retries + 1):
            try:
                r = requests.post(
                    self.cfg.target_url,
                    data=form_data,
                    headers=headers,
                    timeout=self.cfg.timeout,
                )
                result["status_code"] = r.status_code
                if r.status_code == 200:
                    found = self._analyze_response(r.text)
                    result["found"] = found
                    result["snippet"] = re.sub(r"\s+", " ", r.text)[:300]
                    if found is True:
                        result["success"] = True
                        result["message"] = "✅ Найден"
                    elif found is False:
                        result["message"] = "❌ Не найден"
                    else:
                        result["message"] = "⚠️ Неоднозначный ответ"
                    return result
                result["error"] = f"HTTP {r.status_code}"
                result["message"] = f"❌ HTTP {r.status_code}"
            except requests.Timeout:
                result["error"] = "timeout"
                result["message"] = "⏱️ Таймаут"
            except Exception as e:
                result["error"] = str(e)
                result["message"] = f"❌ {e}"
            if attempt < self.cfg.max_retries:
                time.sleep(min(2 ** attempt, 10))
        return result

    def _save_result(self, result: Dict):
        try:
            path = Path("results/uveos_results.json")
            results = []
            if path.exists():
                try:
                    results = json.loads(path.read_text(encoding="utf-8"))
                except Exception:
                    results = []
            results.append(result)
            if len(results) > 5000:
                results = results[-5000:]
            path.write_text(json.dumps(results, ensure_ascii=False, indent=2), encoding="utf-8")
        except Exception as e:
            logger.error(f"Ошибка сохранения результата: {e}")

    # ---------- Запуск / остановка поиска ----------

    def start_search(self, chat_id: Optional[str] = None) -> str:
        if self.search_running:
            return "⚠️ Поиск уже запущен."

        logger.info("🌐 Проверка доступности сайта перед запуском поиска...")
        if not self._check_site_available():
            self.site_available = False
            self._broadcast("⚠️ Сайт недоступен. Поиск не запущен. Попробуйте /search позже.", chat_id)
            return "⚠️ Сайт недоступен."

        self.site_available = True

        if self.current_iccid > self.cfg.search_end or self.session_id is None:
            self._reset_state()

        self.search_running = True
        self.stop_event.clear()

        self.search_thread = threading.Thread(target=self._run_search, daemon=True)
        self.search_thread.start()

        self.monitor_thread = threading.Thread(target=self._monitor_loop, daemon=True)
        self.monitor_thread.start()

        msg = (
            f"🚀 <b>Поиск запущен</b>\n\n"
            f"🌐 Сайт доступен\n"
            f"🚗 VIN: <code>{self.cfg.vin}</code>\n"
            f"📅 Сессия: {self.session_id}\n"
            f"🔢 Старт с ICCID: <code>{self.current_iccid}</code>\n"
            f"🎯 Диапазон: {self.cfg.search_start} – {self.cfg.search_end} (шаг {self.cfg.search_step})\n"
            f"⏰ Отчёты каждые {self.cfg.report_interval // 60} мин."
        )
        self._broadcast(msg, chat_id)
        logger.info(f"🚀 Поиск запущен, сессия {self.session_id}")
        return "🚀 Поиск запущен."

    def stop_search(self, chat_id: Optional[str] = None) -> str:
        if not self.search_running:
            return "⚠️ Поиск не запущен."
        self.search_running = False
        self.stop_event.set()
        msg = (
            f"🛑 <b>Поиск остановлен</b>\n\n"
            f"🔢 Последний проверен: <code>{self.current_iccid}</code>\n"
            f"📊 Всего проверок: {self.total_checks}\n"
            f"✅ Найдено: {self.successful_checks}\n"
            f"❌ Не найдено: {self.failed_checks}"
        )
        self._broadcast(msg, chat_id)
        logger.info("🛑 Поиск остановлен пользователем")
        return "🛑 Поиск остановлен."

    def _run_search(self):
        logger.info(f"🔍 Цикл поиска стартовал с {self.current_iccid}")
        try:
            while self.search_running and self.current_iccid <= self.cfg.search_end:
                if self.stop_event.is_set():
                    break

                iccid = str(self.current_iccid)
                result = self._check_iccid(iccid)
                self._save_result(result)

                with self.state_lock:
                    self.total_checks += 1
                    if result["found"] is True:
                        self.successful_checks += 1
                        self.last_found_iccid = iccid
                    elif result["found"] is False:
                        self.failed_checks += 1

                logger.info(f"🔑 ICCID {iccid}: {result['message']}")

                self.current_iccid += self.cfg.search_step
                self._save_state()

                if self.start_time and (datetime.now() - self.start_time).total_seconds() > self.cfg.max_runtime_hours * 3600:
                    logger.warning("⏰ Достигнут лимит времени")
                    break

                if self.stop_event.wait(self.cfg.delay_between_requests):
                    break

        except Exception as e:
            logger.exception(f"Ошибка в цикле поиска: {e}")
        finally:
            self.search_running = False
            self._save_state()
            self._on_search_finished()

    def _on_search_finished(self):
        if self.current_iccid > self.cfg.search_end:
            logger.info("🎉 Диапазон пройден полностью")
        self._broadcast(self._build_finish_message())

    # ---------- Отчёты ----------

    def _progress(self) -> Dict:
        total_range = max(1, self.cfg.search_end - self.cfg.search_start + 1)
        done = max(0, self.current_iccid - self.cfg.search_start)
        percent = min(100.0, done / total_range * 100)
        uptime = (datetime.now() - self.start_time).total_seconds() if self.start_time else 0
        return {
            "session_id": self.session_id,
            "vin": self.cfg.vin,
            "current_iccid": self.current_iccid,
            "total_checks": self.total_checks,
            "successful_checks": self.successful_checks,
            "failed_checks": self.failed_checks,
            "percent": round(percent, 2),
            "uptime": int(uptime),
            "last_found_iccid": self.last_found_iccid,
            "running": self.search_running,
        }

    def _build_progress_message(self) -> str:
        p = self._progress()
        uptime = str(timedelta(seconds=p["uptime"]))
        rate = (p["successful_checks"] / p["total_checks"] * 100) if p["total_checks"] else 0.0
        return (
            f"🔍 <b>UVEOS Поиск — прогресс</b>\n\n"
            f"🚗 VIN: <code>{p['vin']}</code>\n"
            f"📅 Сессия: {p['session_id']}\n"
            f"⏱️ В работе: {uptime}\n"
            f"📈 Прогресс: {p['percent']}%\n"
            f"🔢 Текущий ICCID: <code>{p['current_iccid']}</code>\n"
            f"📊 Проверок: {p['total_checks']}\n"
            f"✅ Найдено: {p['successful_checks']}\n"
            f"❌ Не найдено: {p['failed_checks']}\n"
            f"📈 Успешность: {rate:.2f}%\n"
            f"🔑 Последний найден: <code>{p['last_found_iccid'] or '—'}</code>\n"
            f"🎯 Диапазон: {self.cfg.search_start} – {self.cfg.search_end} (шаг {self.cfg.search_step})\n"
            f"🔄 Статус: {'running' if p['running'] else 'stopped'}"
        )

    def _build_finish_message(self) -> str:
        p = self._progress()
        rate = (p["successful_checks"] / p["total_checks"] * 100) if p["total_checks"] else 0.0
        return (
            f"🎉 <b>UVEOS Поиск завершён</b>\n\n"
            f"🚗 VIN: <code>{p['vin']}</code>\n"
            f"📅 Сессия: {p['session_id']}\n"
            f"⏱️ Всего работали: {str(timedelta(seconds=p['uptime']))}\n\n"
            f"📈 Итоги:\n"
            f"🔢 Проверено: {p['total_checks']}\n"
            f"✅ Найдено: {p['successful_checks']}\n"
            f"❌ Не найдено: {p['failed_checks']}\n"
            f"📈 Успешность: {rate:.2f}%\n\n"
            f"🔑 Последний найден: <code>{p['last_found_iccid'] or '—'}</code>\n"
            f"🎯 Диапазон: {self.cfg.search_start} – {self.cfg.search_end}"
        )

    def _monitor_loop(self):
        while self.search_running:
            if self.stop_event.wait(self.cfg.report_interval):
                break
            if not self.search_running:
                break
            self._broadcast(self._build_progress_message())

    # ---------- Рассылка ----------

    def _broadcast(self, text: str, chat_id: Optional[str] = None):
        targets = {chat_id} if chat_id else (self.allowed_chats or set())
        if not targets:
            logger.warning("Нет chat_id для отправки")
            return
        for cid in targets:
            self.tg.send(cid, text)

    # ---------- Обработка команд ----------

    def _handle_command(self, chat_id: str, text: str):
        cmd = text.strip().split()[0].lower() if text.strip() else ""
        cmd = cmd.split("@")[0]

        if cmd == "/start":
            self.tg.send(chat_id, (
                "👋 <b>UVEOS Bot</b>\n\n"
                f"🚗 VIN: <code>{self.cfg.vin}</code>\n"
                f"🎯 Диапазон: {self.cfg.search_start} – {self.cfg.search_end}\n"
                f"📏 Шаг: {self.cfg.search_step}\n"
                f"🌐 Сайт: {'доступен' if self.site_available else 'не проверен'}\n\n"
                "Команды:\n"
                "/search — проверить сайт и запустить поиск\n"
                "/stop — остановить поиск\n"
                "/status — статус\n"
                "/report — отчёт сейчас\n"
                "/help — помощь"
            ))
        elif cmd in ("/search", "/run"):
            self.start_search(chat_id)
        elif cmd == "/stop":
            self.stop_search(chat_id)
        elif cmd == "/status":
            self.tg.send(chat_id, self._build_progress_message())
        elif cmd == "/report":
            self.tg.send(chat_id, self._build_progress_message())
        elif cmd == "/help":
            self.tg.send(chat_id, (
                "📖 <b>Команды</b>\n"
                "/search — health-check сайта + запуск поиска\n"
                "/stop — остановить\n"
                "/status — текущий статус\n"
                "/report — отчёт сейчас\n"
            ))
        else:
            self.tg.send(chat_id, f"❓ Неизвестная команда: <code>{cmd}</code>\n/help — список команд")

    # ---------- Polling ----------

    def _polling_loop(self):
        logger.info("📡 Telegram polling запущен")
        self._load_offset()
        while True:
            try:
                updates = self.tg.get_updates_once(self.update_offset, long_poll=20)

                if updates is None:
                    retry_after = getattr(self.tg, "_last_retry_after", 5)
                    self.tg._last_retry_after = 0
                    wait = max(3, retry_after)
                    logger.warning(f"polling: ждём {wait}с из-за ошибки Telegram")
                    time.sleep(wait)
                    continue

                for upd in updates:
                    self.update_offset = max(self.update_offset, upd["update_id"] + 1)
                    self._save_offset()
                    msg = upd.get("message") or {}
                    chat_id = str(msg.get("chat", {}).get("id", ""))
                    text = msg.get("text", "")
                    if not chat_id or not text:
                        continue
                    if self.allowed_chats and chat_id not in self.allowed_chats:
                        self.tg.send(chat_id, "⛔ Доступ запрещён.")
                        continue
                    if text.startswith("/"):
                        try:
                            self._handle_command(chat_id, text)
                        except Exception as e:
                            logger.exception(f"Ошибка обработки команды: {e}")
                            self.tg.send(chat_id, f"❌ Ошибка: {e}")

                if not updates:
                    time.sleep(0.5)

            except Exception as e:
                logger.error(f"Polling error: {e}")
                time.sleep(3)

    # ---------- Стартовая последовательность ----------

    def _startup_sequence(self):
        logger.info("🏁 Стартовая последовательность")
        if self.cfg.auto_start:
            logger.info("⚙️ AUTO_START=true → запускаю поиск")
            self.start_search()
        else:
            logger.info("ℹ️ Автопоиск отключён. Отправьте /search в Telegram.")

    # ---------- run ----------

    def run(self):
        if not self.cfg.bot_token:
            logger.error("BOT_TOKEN не задан")
            sys.exit(1)
        if not self.cfg.chat_id:
            logger.warning("CHAT_ID не задан — бот будет отвечать любому, кто напишет")

        # 1) Сначала polling — команды принимаются с первой секунды
        threading.Thread(target=self._polling_loop, daemon=True).start()
        logger.info("📡 Polling запущен, команды принимаются")

        time.sleep(2)

        # 2) Затем стартовая последовательность (health-check + опц. автопоиск)
        threading.Thread(target=self._startup_sequence, daemon=True).start()

        try:
            while True:
                time.sleep(3600)
        except KeyboardInterrupt:
            logger.info("👋 Прервано пользователем")
            self.stop_search()


def main():
    ensure_dirs()
    cfg = Config()
    setup_logging(cfg)
    logger.info("✅ Конфиг загружен")
    bot = UVEOSBot(cfg)
    bot.run()


if __name__ == "__main__":
    main()