import asyncio
import aiohttp
import json
from aiogram import Bot
from aiogram.enums import ParseMode
from datetime import datetime
from tradingview_ta import TA_Handler, Interval  # <-- НОВЫЙ ИМПОРТ

# --- ⚙️ КОНСТАНТЫ И НАСТРОЙКИ ---

# !!! ВАЖНО: Рабочий токен вашего бота !!!
BOT_TOKEN = '8045267892:AAF9Bk7zT3Py5fyrW3_JzHMlmT0i7W_XAPI'

# !!! ВАЖНО: ID чата или канала, куда будут отправляться курсы !!!
CHAT_ID = 7875703787

# TradingView API
TV_EXCHANGE = 'BINANCE'  # Используем данные с Binance
TV_INTERVAL = Interval.INTERVAL_1_MINUTE  # Интервал не важен, но обязателен

# API ЦБ РФ для курса USD/RUB
API_URL_CBR = 'https://www.cbr-xml-daily.ru/daily_json.js'

# Интервал отправки сообщений в секундах (60 секунд = 1 минута)
UPDATE_INTERVAL_SECONDS = 60


# --- 🌐 АСИНХРОННЫЕ ФУНКЦИИ ПОЛУЧЕНИЯ ДАННЫХ ---

def fetch_tradingview_price(symbol):
    """Синхронная функция для получения последней цены с TradingView."""
    handler = TA_Handler(
        symbol=symbol,
        screener="crypto",
        exchange=TV_EXCHANGE,
        interval=TV_INTERVAL
    )
    # Используем get_indicators для получения данных
    data = handler.get_analysis().indicators

    # Цена находится в поле close
    return data.get('close', 0.00)


async def get_crypto_prices(session: aiohttp.ClientSession):
    """
    Асинхронно получает курсы BTC, TON (TradingView) и USD/RUB (ЦБ РФ).
    """
    usd_rub_rate = 0.00

    crypto_data = {
        'BTC_USD': 0.00,
        'TON_USD': 0.00,
        'USDT_USD': 1.00
    }

    # 1. Запрос курсов криптовалют (TradingView)
    try:
        symbols = ['BTCUSDT', 'TONUSDT']

        # Оборачиваем синхронную функцию в asyncio.to_thread для выполнения в отдельном потоке
        btc_task = asyncio.to_thread(fetch_tradingview_price, symbols[0])
        ton_task = asyncio.to_thread(fetch_tradingview_price, symbols[1])

        btc_price, ton_price = await asyncio.gather(btc_task, ton_task)

        crypto_data['BTC_USD'] = btc_price
        crypto_data['TON_USD'] = ton_price

    except Exception as e:
        print(f"[{datetime.now().strftime('%H:%M:%S')}] Ошибка при получении крипто-курсов от TradingView: {e}")

    # 2. Запрос курса USD/RUB (ЦБ РФ)
    try:
        async with session.get(API_URL_CBR, timeout=10) as response:
            response.raise_for_status()
            text_cbr = await response.text()
            data_cbr = json.loads(text_cbr)

        usd_rub_rate = data_cbr.get('Valute', {}).get('USD', {}).get('Value', 0.00)

    except aiohttp.ClientError as e:
        print(f"[{datetime.now().strftime('%H:%M:%S')}] Ошибка при получении курса USD/RUB от ЦБ РФ: {e}")
    except Exception as e:
        print(f"[{datetime.now().strftime('%H:%M:%S')}] Непредвиденная ошибка при запросе ЦБ РФ: {e}")

    if usd_rub_rate == 0.00 or (crypto_data['BTC_USD'] == 0.00 and crypto_data['TON_USD'] == 0.00):
        return None

    return {
        **crypto_data,
        'USD_RUB': usd_rub_rate
    }


# --- 🎨 ФОРМАТИРОВАНИЕ СООБЩЕНИЯ (Используем HTML) ---

def format_message(prices):
    """
    Форматирует сообщение согласно заданному шаблону, используя HTML.
    """
    if not prices:
        return "⚠️ Не удалось получить актуальные курсы."

    # Извлечение и расчеты
    usd_rub = prices['USD_RUB']

    btc_usd = prices.get('BTC_USD', 0.00)
    ton_usd = prices.get('TON_USD', 0.00)
    usdt_usd = prices.get('USDT_USD', 1.00)

    # Расчет в RUB
    btc_rub = btc_usd * usd_rub
    ton_rub = ton_usd * usd_rub
    usdt_rub = usdt_usd * usd_rub

    # Форматирование (HTML)
    message = f"""
<b>💰 Курсы на {datetime.now().strftime('%H:%M:%S')} (TradingView)</b>
---
<b>🪙 BTC</b> <code>{btc_usd:.2f}</code> USD
   (₽{btc_rub:.2f} RUB)

<b>💲 USD</b> <code>{usd_rub:.2f}</code> RUB

<b>💵 USDT</b> <code>{usdt_usd:.4f}</code> USD
   (₽{usdt_rub:.2f} RUB)

<b>📊 TON</b> <code>{ton_usd:.2f}</code> USD
   (₽{ton_rub:.2f} RUB)
""".strip()

    return message


# --- 🚀 ОСНОВНОЙ ЦИКЛ БОТА И ПЛАНИРОВЩИК ---

async def send_price_update(bot: Bot, session: aiohttp.ClientSession):
    """
    Получает курсы и отправляет сообщение в Telegram.
    """
    prices = await get_crypto_prices(session)
    message_text = format_message(prices)

    try:
        await bot.send_message(
            chat_id=CHAT_ID,
            text=message_text,
            parse_mode=ParseMode.HTML  # Используем HTML
        )
        print(f"[{datetime.now().strftime('%H:%M:%S')}] Сообщение о курсах отправлено.")
    except Exception as e:
        print(f"[{datetime.now().strftime('%H:%M:%S')}] Ошибка при отправке сообщения в Telegram: {e}")


async def scheduler_loop(bot: Bot, session: aiohttp.ClientSession):
    """
    Планировщик, который вызывает отправку сообщения каждые 60 секунд.
    """
    # Отправка первого сообщения немедленно
    await send_price_update(bot, session)

    while True:
        await asyncio.sleep(UPDATE_INTERVAL_SECONDS)
        await send_price_update(bot, session)


async def main():
    """
    Главная точка входа для бота, инициализирующая Bot и aiohttp.ClientSession.
    """
    if not BOT_TOKEN:
        print("!!! ОШИБКА: ПОЖАЛУЙСТА, ОБНОВИТЕ BOT_TOKEN В КОНСТАНТАХ !!!")
        return

    bot = Bot(token=BOT_TOKEN)

    async with aiohttp.ClientSession() as session:
        print(f"Бот запущен. Отправка курсов каждые {UPDATE_INTERVAL_SECONDS} секунд в чат {CHAT_ID}...")
        try:
            await scheduler_loop(bot, session)

        finally:
            await bot.session.close()


if __name__ == '__main__':
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        print("\nБот остановлен пользователем (Ctrl+C).")
    except Exception as e:
        print(f"Критическая ошибка: {e}")
