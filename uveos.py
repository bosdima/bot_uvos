#!/usr/bin/env python3
"""
UVEOS Telegram Bot - Основной файл для сервера
Бот запускается на сервере bothost.ru
Автоматический поиск и подбор второй переменной УВЭОС
Каждый час отправляет отчет о прогрессе
"""

import os
import sys
import time
import json
import logging
import requests
import subprocess
import threading
from datetime import datetime, timedelta
from typing import Dict, List, Optional
from pathlib import Path
import schedule

# Импортируем переменные окружения
from dotenv import load_dotenv

# Загрузка переменных из .env файла
load_dotenv()

# Создаем глобальный логгер
logger = logging.getLogger(__name__)

class UVEOSTelegramBot:
    """Telegram бот для поиска и подбора второй переменной УВЭОС"""
    
    def __init__(self):
        # Загрузка переменных окружения
        self.bot_token = os.getenv('BOT_TOKEN')
        self.chat_id = os.getenv('CHAT_ID')
        self.vin = os.getenv('VIN', 'Z94C241ABJR081114')
        self.target_url = os.getenv('TARGET_URL', 'https://elpts.ru/uveos/')
        self.form_identifier = os.getenv('FORM_IDENTIFIER', 'identifier')
        self.form_iccid = os.getenv('FORM_ICCID', 'iccid')
        
        # Настройки поиска
        self.search_start = int(os.getenv('SEARCH_START', '8970177000026560000'))
        self.search_end = int(os.getenv('SEARCH_END', '8970177000026569999'))
        self.search_step = int(os.getenv('SEARCH_STEP', '1000'))
        
        # Настройки мониторинга
        self.check_interval = int(os.getenv('CHECK_INTERVAL', '60'))
        self.report_interval = int(os.getenv('REPORT_INTERVAL', '3600'))
        self.max_runtime_hours = int(os.getenv('MAX_RUNTIME_HOURS', '24'))
        
        # Настройки агента
        self.max_retries = int(os.getenv('MAX_RETRIES', '3'))
        self.timeout = int(os.getenv('TIMEOUT', '30'))
        self.delay_between_requests = float(os.getenv('DELAY_BETWEEN_REQUESTS', '1.0'))
        
        # Настройки логирования
        self.log_level = os.getenv('LOG_LEVEL', 'INFO')
        self.log_max_size = int(os.getenv('LOG_MAX_SIZE', '500000'))
        self.log_backup_count = int(os.getenv('LOG_BACKUP_COUNT', '3'))
        
        # Состояние поиска
        self.search_running = False
        self.search_process = None
        self.start_time = None
        self.current_iccid = self.search_start
        self.total_checks = 0
        self.successful_checks = 0
        self.last_found_iccid = None
        self.session_id = None
        
        # Настройка логирования с ротацией
        self._setup_logging()
        
        # Загрузка настроек поиска
        self._load_search_settings()
        
        # Инициализация
        self._init_directories()
        logger.info("✅ UVEOS Telegram Bot для поиска УВЭОС инициализирован")
    
    def _setup_logging(self):
        """Настройка логирования с ротацией файлов"""
        from logging.handlers import RotatingFileHandler
        
        # Создаем логгер
        logger.setLevel(getattr(logging, self.log_level))
        
        # Формат логирования
        formatter = logging.Formatter(
            '%(asctime)s - %(name)s - %(levelname)s - %(message)s'
        )
        
        # Обработчик для основного лога с ротацией
        log_file = Path('uveos_agent.log')
        handler = RotatingFileHandler(
            log_file,
            maxBytes=self.log_max_size,
            backupCount=self.log_backup_count,
            encoding='utf-8'
        )
        handler.setFormatter(formatter)
        logger.addHandler(handler)
        
        # Обработчик для консоли
        console_handler = logging.StreamHandler()
        console_handler.setFormatter(formatter)
        logger.addHandler(console_handler)
    
    def _init_directories(self):
        """Инициализация директорий"""
        # Создаем директории если их нет
        Path('logs').mkdir(exist_ok=True)
        Path('results').mkdir(exist_ok=True)
        Path('temp').mkdir(exist_ok=True)
    
    def _load_search_settings(self):
        """Загрузка настроек поиска из input_data.txt"""
        try:
            with open('input_data.txt', 'r', encoding='utf-8') as f:
                lines = f.readlines()
                
            for line in lines:
                line = line.strip()
                if line and not line.startswith('#'):
                    # Парсинг настроек
                    parts = line.split(';')
                    if len(parts) >= 4:
                        self.search_start = int(parts[0])
                        self.search_end = int(parts[1])
                        self.search_step = int(parts[2])
                        break
                        
            logger.info(f"🔍 Настройки поиска загружены: {self.search_start} - {self.search_end} (шаг: {self.search_step})")
            
        except Exception as e:
            logger.error(f"❌ Ошибка загрузки настроек поиска: {e}")
    
    def _send_telegram_message(self, message: str, parse_mode='HTML'):
        """Отправка сообщения в Telegram"""
        if not self.bot_token or not self.chat_id:
            logger.warning("Токен Telegram или chat_id не настроены")
            return
        
        url = f"https://api.telegram.org/bot{self.bot_token}/sendMessage"
        data = {
            'chat_id': self.chat_id,
            'text': message,
            'parse_mode': parse_mode
        }
        
        try:
            response = requests.post(url, data=data, timeout=10)
            if response.status_code == 200:
                logger.info("✅ Сообщение отправлено в Telegram")
            else:
                logger.error(f"❌ Ошибка отправки сообщения: {response.status_code}")
        except Exception as e:
            logger.error(f"❌ Ошибка отправки в Telegram: {e}")
    
    def _check_iccid(self, iccid: str) -> Dict:
        """Проверка ICCID на сайте УВЭОС"""
        try:
            # Создание сессии
            session = requests.Session()
            
            # Заголовки для имитации браузера
            headers = {
                'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/91.0.4472.124 Safari/537.36',
                'Accept': 'text/html,application/xhtml+xml,application/xml;q=0.9,image/webp,*/*;q=0.8',
                'Accept-Language': 'ru-RU,ru;q=0.9,en-US;q=0.8,en;q=0.7',
                'Accept-Encoding': 'gzip, deflate, br',
                'Connection': 'keep-alive',
                'Referer': self.target_url,
                'Origin': 'https://elpts.ru'
            }
            
            # Данные формы
            form_data = {
                self.form_identifier: self.vin,
                self.form_iccid: iccid
            }
            
            # Отправка запроса
            response = session.post(
                self.target_url,
                data=form_data,
                headers=headers,
                timeout=self.timeout
            )
            
            # Анализ ответа
            result = {
                'iccid': iccid,
                'vin': self.vin,
                'timestamp': datetime.now().isoformat(),
                'status_code': response.status_code,
                'success': False,
                'error': None
            }
            
            if response.status_code == 200:
                content = response.text.lower()
                
                # Проверка на успех
                success_keywords = [
                    'сведения есть', 'сведения найдены', 'успешно', 'найден', 
                    'действителен', 'подтвержден', 'ok', 'success', 
                    'valid', 'confirmed', 'сведения о'
                ]
                
                success = any(keyword in content for keyword in success_keywords)
                result['success'] = success
                
                if success:
                    result['message'] = '✅ Найден'
                    self.last_found_iccid = iccid
                else:
                    result['message'] = '❌ Не найден'
            else:
                result['error'] = f"HTTP {response.status_code}"
                result['message'] = f"❌ Ошибка {response.status_code}"
            
            # Сохранение результата
            self._save_result(result)
            
            return result
            
        except Exception as e:
            error_msg = f"❌ Ошибка проверки ICCID {iccid}: {e}"
            logger.error(error_msg)
            
            result = {
                'iccid': iccid,
                'vin': self.vin,
                'timestamp': datetime.now().isoformat(),
                'status_code': 0,
                'success': False,
                'error': str(e),
                'message': '❌ Ошибка'
            }
            
            self._save_result(result)
            return result
    
    def _save_result(self, result: Dict):
        """Сохранение результата поиска"""
        try:
            # Загрузка существующих результатов
            results_file = 'results/uveos_results.json'
            results = []
            
            if os.path.exists(results_file):
                with open(results_file, 'r', encoding='utf-8') as f:
                    results = json.load(f)
            
            # Добавление нового результата
            results.append(result)
            
            # Сохранение
            with open(results_file, 'w', encoding='utf-8') as f:
                json.dump(results, f, ensure_ascii=False, indent=2)
                
        except Exception as e:
            logger.error(f"❌ Ошибка сохранения результата: {e}")
    
    def _get_search_progress(self) -> Dict:
        """Получение прогресса поиска"""
        try:
            # Расчет прогресса
            total_range = self.search_end - self.search_start + 1
            progress_percent = ((self.current_iccid - self.search_start) / total_range) * 100
            
            # Расчет оставшегося времени
            if self.total_checks > 0:
                time_per_check = (datetime.now() - self.start_time).total_seconds() / self.total_checks
                remaining_checks = (self.search_end - self.current_iccid) // self.search_step
                remaining_time = remaining_checks * time_per_check
            else:
                remaining_time = 0
            
            progress = {
                'timestamp': datetime.now().isoformat(),
                'session_id': self.session_id,
                'status': 'running' if self.search_running else 'stopped',
                'vin': self.vin,
                'current_iccid': self.current_iccid,
                'total_checks': self.total_checks,
                'successful_checks': self.successful_checks,
                'progress_percent': round(progress_percent, 2),
                'last_found_iccid': self.last_found_iccid,
                'uptime': (datetime.now() - self.start_time).total_seconds() if self.start_time else 0,
                'estimated_remaining_time': remaining_time,
                'search_range': f"{self.search_start} - {self.search_end}",
                'search_step': self.search_step
            }
            
            return progress
            
        except Exception as e:
            logger.error(f"Ошибка получения прогресса: {e}")
            return {'status': 'error', 'error': str(e)}
    
    def _format_progress_message(self, progress: Dict) -> str:
        """Форматирование сообщения о прогрессе"""
        uptime_str = str(timedelta(seconds=int(progress.get('uptime', 0))))
        remaining_str = str(timedelta(seconds=int(progress.get('estimated_remaining_time', 0))))
        
        message = f"""
🔍 <b>UVEOS Поиск - Прогресс работы</b>

🚗 <b>VIN:</b> {progress.get('vin', self.vin)}
📊 <b>Сессия:</b> {progress.get('session_id', 'N/A')}
⏱️ <b>Время работы:</b> {uptime_str}
⏳ <b>Осталось времени:</b> {remaining_str}

📈 <b>Прогресс:</b> {progress.get('progress_percent', 0)}%
🔢 <b>Текущий ICCID:</b> {progress.get('current_iccid', 'N/A')}
📊 <b>Всего проверок:</b> {progress.get('total_checks', 0)}
✅ <b>Успешных:</b> {progress.get('successful_checks', 0)}
❌ <b>Ошибок:</b> {progress.get('total_checks', 0) - progress.get('successful_checks', 0)}
📈 <b>Успешность:</b> {self._calculate_success_rate(progress):.1f}%

🔑 <b>Последний найден:</b> {progress.get('last_found_iccid', 'Нет данных')}

🔢 <b>Диапазон поиска:</b> {progress.get('search_range', 'N/A')}
📏 <b>Шаг поиска:</b> {progress.get('search_step', 'N/A')}

🔄 <b>Статус:</b> {progress.get('status', 'running')}
        """
        
        return message.strip()
    
    def _calculate_success_rate(self, progress: Dict) -> float:
        """Расчет процента успешных проверок"""
        total = progress.get('total_checks', 0)
        successful = progress.get('successful_checks', 0)
        return (successful / total * 100) if total > 0 else 0.0
    
    def _save_search_state(self):
        """Сохранение состояния поиска"""
        try:
            state_file = 'temp/search_state.json'
            state = {
                'session_id': self.session_id,
                'start_time': self.start_time.isoformat() if self.start_time else None,
                'current_iccid': self.current_iccid,
                'total_checks': self.total_checks,
                'successful_checks': self.successful_checks,
                'last_found_iccid': self.last_found_iccid,
                'search_running': self.search_running
            }
            
            with open(state_file, 'w', encoding='utf-8') as f:
                json.dump(state, f, ensure_ascii=False, indent=2)
                
        except Exception as e:
            logger.error(f"❌ Ошибка сохранения состояния: {e}")
    
    def _load_search_state(self):
        """Загрузка состояния поиска"""
        try:
            state_file = 'temp/search_state.json'
            if os.path.exists(state_file):
                with open(state_file, 'r', encoding='utf-8') as f:
                    state = json.load(f)
                
                self.session_id = state.get('session_id')
                self.current_iccid = state.get('current_iccid', self.search_start)
                self.total_checks = state.get('total_checks', 0)
                self.successful_checks = state.get('successful_checks', 0)
                self.last_found_iccid = state.get('last_found_iccid')
                self.start_time = datetime.fromisoformat(state['start_time']) if state.get('start_time') else None
                
                logger.info(f"📁 Состояние поиска восстановлено: ICCID {self.current_iccid}")
                
        except Exception as e:
            logger.error(f"❌ Ошибка загрузки состояния: {e}")
    
    def start_search(self):
        """Запуск поиска"""
        if self.search_running:
            self._send_telegram_message("⚠️ Поиск уже запущен!")
            return
        
        # Загрузка предыдущего состояния
        self._load_search_state()
        
        # Если это новая сессия
        if not self.session_id:
            self.session_id = f"search_{datetime.now().strftime('%Y%m%d_%H%M%S')}"
            self.start_time = datetime.now()
            self.current_iccid = self.search_start
            self.total_checks = 0
            self.successful_checks = 0
            self.last_found_iccid = None
        
        self.search_running = True
        
        # Отправка сообщения о запуске
        message = f"""
🚀 <b>UVEOS Поиск запущен</b>

🚗 <b>VIN:</b> {self.vin}
📅 <b>Сессия:</b> {self.session_id}
⏰ <b>Время запуска:</b> {self.start_time.strftime('%Y-%m-%d %H:%M:%S')}
🔢 <b>Текущий ICCID:</b> {self.current_iccid}

🔍 Начинаю поиск второй переменной УВЭОС...
📊 Отчеты будут отправляться каждый час
        """
        self._send_telegram_message(message.strip())
        
        # Запуск поиска в отдельном потоке
        search_thread = threading.Thread(target=self._run_search, daemon=True)
        search_thread.start()
        
        # Запуск мониторинга
        self._start_monitoring()
        
        logger.info(f"🚀 Поиск запущен, сессия: {self.session_id}")
    
    def _run_search(self):
        """Основной цикл поиска"""
        logger.info(f"🔍 Начало поиска с ICCID: {self.current_iccid}")
        
        try:
            while self.search_running and self.current_iccid <= self.search_end:
                # Проверка ICCID
                result = self._check_iccid(str(self.current_iccid))
                
                # Обновление статистики
                self.total_checks += 1
                if result['success']:
                    self.successful_checks += 1
                
                # Логирование
                logger.info(f"🔑 ICCID {self.current_iccid}: {result['message']}")
                
                # Сохранение состояния
                self._save_search_state()
                
                # Переход к следующему ICCID
                self.current_iccid += self.search_step
                
                # Пауза между запросами
                time.sleep(self.delay_between_requests)
                
                # Проверка лимита времени
                if self.start_time:
                    runtime = (datetime.now() - self.start_time).total_seconds()
                    if runtime > self.max_runtime_hours * 3600:
                        logger.info("⏰ Достигнут лимит времени работы")
                        self.search_running = False
                        break
                
        except Exception as e:
            logger.error(f"❌ Ошибка в цикле поиска: {e}")
            self.search_running = False
        
        # Завершение поиска
        self._complete_search()
    
    def _complete_search(self):
        """Завершение поиска"""
        self.search_running = False
        
        # Финальный отчет
        progress = self._get_search_progress()
        message = f"""
🎉 <b>UVEOS Поиск завершен</b>

🚗 <b>VIN:</b> {progress.get('vin', self.vin)}
📅 <b>Сессия:</b> {progress.get('session_id', 'N/A')}
⏰ <b>Время завершения:</b> {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}
📊 <b>Общее время работы:</b> {str(timedelta(seconds=int(progress.get('uptime', 0))))}

📈 <b>Итоги:</b>
🔢 <b>Всего проверено:</b> {progress.get('total_checks', 0)}
✅ <b>Успешных:</b> {progress.get('successful_checks', 0)}
📈 <b>Успешность:</b> {self._calculate_success_rate(progress):.1f}%

🔑 <b>Последний найден:</b> {progress.get('last_found_iccid', 'Нет данных')}
🔢 <b>Последний проверен:</b> {progress.get('current_iccid', 'N/A')}

🎯 <b>Диапазон поиска:</b> {progress.get('search_range', 'N/A')}
        """
        self._send_telegram_message(message.strip())
        
        logger.info("🎉 Поиск завершен")
    
    def _start_monitoring(self):
        """Запуск мониторинга поиска"""
        def monitor():
            while self.search_running:
                try:
                    # Отправка прогресса каждый час
                    progress = self._get_search_progress()
                    if progress.get('status') != 'error':
                        message = self._format_progress_message(progress)
                        self._send_telegram_message(message)
                    
                    # Ожидание следующей проверки
                    time.sleep(self.report_interval)
                    
                except Exception as e:
                    logger.error(f"Ошибка мониторинга: {e}")
                    time.sleep(60)
            
            # Сообщение о завершении
            if not self.search_running:
                progress = self._get_search_progress()
                message = f"""
🛑 <b>UVEOS Поиск остановлен</b>

🚗 <b>VIN:</b> {progress.get('vin', self.vin)}
⏰ <b>Время остановки:</b> {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}
📊 <b>Общее время работы:</b> {str(timedelta(seconds=int(progress.get('uptime', 0))))}
🔢 <b>Последний проверен:</b> {progress.get('current_iccid', 'N/A')}
        """
                self._send_telegram_message(message.strip())
        
        # Запуск мониторинга в отдельном потоке
        monitor_thread = threading.Thread(target=monitor, daemon=True)
        monitor_thread.start()
    
    def stop_search(self):
        """Остановка поиска"""
        if not self.search_running:
            self._send_telegram_message("⚠️ Поиск не запущен!")
            return
        
        try:
            self.search_running = False
            
            # Сообщение об остановке
            progress = self._get_search_progress()
            message = f"""
🛑 <b>UVEOS Поиск остановлен</b>

🚗 <b>VIN:</b> {progress.get('vin', self.vin)}
⏰ <b>Время остановки:</b> {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}
📊 <b>Общее время работы:</b> {str(timedelta(seconds=int(progress.get('uptime', 0))))}
🔢 <b>Последний проверен:</b> {progress.get('current_iccid', 'N/A')}
        """
            self._send_telegram_message(message.strip())
            
            logger.info("🛑 Поиск остановлен")
            
        except Exception as e:
            logger.error(f"❌ Ошибка остановки поиска: {e}")
            self._send_telegram_message(f"❌ Ошибка остановки поиска: {e}")
    
    def get_status(self):
        """Получение текущего статуса"""
        progress = self._get_search_progress()
        
        status_message = f"""
📊 <b>Текущий статус UVEOS поиска</b>

🚗 <b>VIN:</b> {progress.get('vin', self.vin)}
🤖 <b>Статус:</b> {'Поиск запущен' if self.search_running else 'Остановлен'}
⏱️ <b>Время работы:</b> {str(timedelta(seconds=int(progress.get('uptime', 0))))}
📈 <b>Прогресс:</b> {progress.get('progress_percent', 0)}%
🔢 <b>Текущий ICCID:</b> {progress.get('current_iccid', 'N/A')}
📊 <b>Всего проверок:</b> {progress.get('total_checks', 0)}
✅ <b>Успешных:</b> {progress.get('successful_checks', 0)}
📈 <b>Успешность:</b> {self._calculate_success_rate(progress):.1f}%

🔑 <b>Последний найден:</b> {progress.get('last_found_iccid', 'Нет данных')}
🔢 <b>Диапазон поиска:</b> {progress.get('search_range', 'N/A')}
        """
        
        self._send_telegram_message(status_message.strip())
    
    def run(self):
        """Основной метод запуска"""
        logger.info("🚀 Запуск UVEOS Telegram Bot для поиска УВЭОС")
        
        # Проверка конфигурации
        if not self.bot_token or self.bot_token == "your_telegram_bot_token_here":
            logger.error("❌ Токен Telegram бота не настроен!")
            print("❌ Токен Telegram бота не настроен!")
            print("📝 Пожалуйста, настройте файл .env")
            return
        
        if not self.chat_id or self.chat_id == "your_telegram_chat_id_here":
            logger.error("❌ Chat ID Telegram не настроен!")
            print("❌ Chat ID Telegram не настроен!")
            print("📝 Пожалуйста, настройте файл .env")
            return
        
        # Сообщение о запуске
        start_message = f"""
🚀 <b>UVEOS Telegram Bot для поиска УВЭОС запущен</b>

🚗 <b>VIN:</b> {self.vin}
⏰ <b>Время запуска:</b> {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}
📅 <b>Дата:</b> {datetime.now().strftime('%Y-%m-%d')}

🔍 Бот готов к поиску второй переменной УВЭОС!
📊 Прогресс будет отправляться каждый час
🔄 Автоматическое восстановление после перезапуска
💾 Состояние поиска сохраняется автоматически

📁 Файлы:
📄 uveos_agent.log - логи (ограничение 500 КБ)
📊 results/uveos_results.json - результаты поиска
📁 temp/search_state.json - состояние поиска
        """
        self._send_telegram_message(start_message.strip())
        
        # Запуск основного цикла
        self._main_loop()
    
    def _main_loop(self):
        """Основной цикл работы"""
        try:
            # Бесконечный цикл
            while True:
                time.sleep(60)  # Проверка каждую минуту
                
                # Автоматический поиск если не запущен
                if not self.search_running:
                    logger.info("🔄 Автоматический запуск поиска")
                    self.start_search()
                    
        except KeyboardInterrupt:
            logger.info("👋 Прервано пользователем")
            if self.search_running:
                self.stop_search()
        except Exception as e:
            logger.error(f"Критическая ошибка: {e}")
            self._send_telegram_message(f"❌ Критическая ошибка: {e}")

def main():
    """Главная функция"""
    try:
        bot = UVEOSTelegramBot()
        bot.run()
    except Exception as e:
        logger.error(f"Критическая ошибка: {e}")
        print(f"❌ Критическая ошибка: {e}")

if __name__ == "__main__":
    main()