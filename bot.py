import os
import re
import logging
import asyncio
from datetime import datetime, timedelta, timezone
from io import BytesIO
from typing import Optional

import aiohttp
import pandas as pd
import matplotlib
matplotlib.use("Agg")
import mplfinance as mpf
from telegram import Update
from telegram.constants import ChatAction
from telegram.ext import Application, CommandHandler, ContextTypes, MessageHandler, filters

BOT_TOKEN = os.getenv("BOT_TOKEN", "9014772615:AAGYQKzmyfX8StUKMuzHkfuxOrX_fhMRBxM").strip()
BINANCE_BASE = "https://fapi.binance.com"
MAX_CANDLES = int(os.getenv("MAX_CANDLES", "20000"))
MAX_RANGE_DAYS = int(os.getenv("MAX_RANGE_DAYS", "365"))
REQUEST_TIMEOUT = aiohttp.ClientTimeout(total=35)
INTERVALS = {
    "1m", "3m", "5m", "15m", "30m",
    "1h", "2h", "4h", "6h", "8h", "12h",
    "1d", "3d", "1w", "1M"
}

logging.basicConfig(
    format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
    level=logging.INFO
)
log = logging.getLogger("futures-pdf-bot")
logging.getLogger("httpx").setLevel(logging.WARNING)  # token logs mein na aaye
PLOT_LOCK = asyncio.Lock()


def parse_date(value: str, end_of_day: bool = False) -> datetime:
    """Parse YYYY-MM-DD as UTC. End date is inclusive for user convenience."""
    dt = datetime.strptime(value, "%Y-%m-%d").replace(tzinfo=timezone.utc)
    if end_of_day:
        dt += timedelta(days=1) - timedelta(milliseconds=1)
    return dt


def parse_request(args):
    """
    Supported:
      /btc 30d 5m
      /btc 7d 15m
      /btc 2026-11-01 2026-12-01 5m
      /btc 2026-11-01 5m       (from date through now)
    """
    if len(args) == 3 and re.fullmatch(r"\d+[dDwW]", args[1]):
        symbol = args[0].upper().replace("/", "")
        amount = int(args[1][:-1])
        unit = args[1][-1].lower()
        days = amount if unit == "d" else amount * 7
        if days < 1 or days > MAX_RANGE_DAYS:
            raise ValueError(f"Date range must be between 1 and {MAX_RANGE_DAYS} days.")
        end = datetime.now(timezone.utc)
        start = end - timedelta(days=days)
        interval = args[2]
    elif len(args) == 3 and re.fullmatch(r"\d{4}-\d{2}-\d{2}", args[1]):
        symbol = args[0].upper().replace("/", "")
        start = parse_date(args[1])
        end = datetime.now(timezone.utc)
        interval = args[2]
    elif len(args) == 4:
        symbol = args[0].upper().replace("/", "")
        start = parse_date(args[1])
        end = parse_date(args[2], end_of_day=True)
        interval = args[3]
    else:
        raise ValueError("Invalid format. See /help.")

    if not symbol.isalnum() or len(symbol) > 30:
        raise ValueError("Invalid coin symbol.")
    if not symbol.endswith("USDT"):
        symbol += "USDT"
    if interval not in INTERVALS:
        raise ValueError("Unsupported timeframe. Try: 1m, 3m, 5m, 15m, 30m, 1h, 2h, 4h, 6h, 8h, 12h, 1d, 3d, 1w, 1M.")
    if end <= start:
        raise ValueError("End date must be after start date.")
    if (end - start).total_seconds() > MAX_RANGE_DAYS * 86400:
        raise ValueError(f"Maximum date range is {MAX_RANGE_DAYS} days.")
    return symbol, start, end, interval


async def binance_get(session, path, params=None):
    url = BINANCE_BASE + path
    async with session.get(url, params=params) as response:
        body = await response.text()
        if response.status != 200:
            try:
                data = await response.json()
                message = data.get("msg", body[:250])
            except Exception:
                message = body[:250]
            raise RuntimeError(f"Binance API error {response.status}: {message}")
        return await response.json()


async def symbol_is_valid(session, symbol):
    data = await binance_get(session, "/fapi/v1/exchangeInfo")
    for item in data.get("symbols", []):
        if item.get("symbol") == symbol:
            return item.get("status") == "TRADING" and item.get("contractType") == "PERPETUAL"
    return False


async def fetch_klines(symbol, start, end, interval):
    rows = []
    start_ms = int(start.timestamp() * 1000)
    end_ms = int(end.timestamp() * 1000)
    async with aiohttp.ClientSession(timeout=REQUEST_TIMEOUT) as session:
        if not await symbol_is_valid(session, symbol):
            raise ValueError(f"{symbol} is not an active Binance USDⓈ-M perpetual futures symbol.")
        while start_ms <= end_ms:
            batch = await binance_get(session, "/fapi/v1/klines", {
                "symbol": symbol,
                "interval": interval,
                "startTime": start_ms,
                "endTime": end_ms,
                "limit": 1500
            })
            if not batch:
                break
            rows.extend(batch)
            if len(rows) > MAX_CANDLES:
                raise ValueError(
                    f"Request contains more than {MAX_CANDLES:,} candles. "
                    "Use a shorter date range or a higher timeframe."
                )
            next_start = int(batch[-1][0]) + 1
            if next_start <= start_ms:
                break
            start_ms = next_start
            if len(batch) < 1500:
                break

    if not rows:
        raise ValueError("No candle data returned for this symbol/date range.")
    df = pd.DataFrame(rows, columns=[
        "time", "Open", "High", "Low", "Close", "Volume",
        "close_time", "quote_volume", "trades",
        "taker_buy_base", "taker_buy_quote", "ignore"
    ])
    df["time"] = pd.to_datetime(df["time"], unit="ms", utc=True).dt.tz_convert("UTC").dt.tz_localize(None)
    for col in ["Open", "High", "Low", "Close", "Volume"]:
        df[col] = pd.to_numeric(df[col], errors="coerce")
    df = df.dropna(subset=["Open", "High", "Low", "Close"]).drop_duplicates("time")
    df = df.set_index("time").sort_index()
    return df[["Open", "High", "Low", "Close", "Volume"]]


def make_pdf(df, symbol, start, end, interval):
    buf = BytesIO()
    mc = mpf.make_marketcolors(
        up="#26a69a", down="#ef5350",
        edge={"up": "#26a69a", "down": "#ef5350"},
        wick={"up": "#26a69a", "down": "#ef5350"},
        volume={"up": "#26a69a", "down": "#ef5350"},
        inherit=True
    )
    style = mpf.make_mpf_style(
        base_mpf_style="nightclouds",
        marketcolors=mc,
        facecolor="#131722",
        figcolor="#131722",
        gridcolor="#2a2e39",
        gridstyle="-",
        rc={
            "axes.labelcolor": "#d1d4dc",
            "xtick.color": "#d1d4dc",
            "ytick.color": "#d1d4dc",
            "text.color": "#d1d4dc",
            "font.size": 8
        }
    )
    title = (
        f"{symbol}  |  Binance USD-M Perpetual Futures\n"
        f"{start:%Y-%m-%d %H:%M} UTC  —  {end:%Y-%m-%d %H:%M} UTC"
        f"  |  {interval}  |  {len(df):,} candles"
    )
    # mplfinance uses collections for efficient candle rendering.
    mpf.plot(
        df,
        type="candle",
        style=style,
        volume=True,
        title=title,
        ylabel="Price (USDT)",
        ylabel_lower="Volume",
        datetime_format="%m-%d %H:%M",
        xrotation=15,
        tight_layout=True,
        warn_too_much_data=max(len(df) + 1, 10000),
        figsize=(18, 10),
        savefig=dict(fname=buf, dpi=160, bbox_inches="tight", facecolor="#131722")
    )
    buf.seek(0)
    return buf


HELP = (
    "📊 *Binance Futures PDF Chart Bot*\n\n"
    "*Quick range:*\n"
    "`/BTC 30d 5m` — last 30 days, 5-minute candles\n"
    "`/ETH 7d 15m` — last 7 days, 15-minute candles\n"
    "`/SOL 90d 1h` — last 90 days, hourly candles\n\n"
    "*Custom dates (UTC):*\n"
    "`/BTC 2026-11-01 2026-12-01 5m`\n"
    "`/BTC 2026-11-01 5m` — from date to now\n\n"
    "*Supported intervals:* `1m 3m 5m 15m 30m 1h 2h 4h 6h 8h 12h 1d 3d 1w 1M`\n"
    "Use a coin ticker (BTC, ETH, SOL, etc.). USDT is added automatically.\n"
    "Data: Binance USDⓈ-M perpetual futures. Charts are historical data, not trade signals."
)


async def start(update: Update, context: ContextTypes.DEFAULT_TYPE):
    await update.message.reply_text(
        "Welcome! Send a command like `/BTC 30d 5m` to get a TradingView-style PDF chart.",
        parse_mode="Markdown"
    )


async def help_cmd(update: Update, context: ContextTypes.DEFAULT_TYPE):
    await update.message.reply_text(HELP, parse_mode="Markdown")


async def coins_cmd(update: Update, context: ContextTypes.DEFAULT_TYPE):
    await update.message.reply_text(
        "The bot supports every *currently trading Binance USDⓈ-M perpetual USDT symbol* "
        "automatically. Examples: `/BTC 30d 5m`, `/ETH 7d 15m`, `/1000PEPE 7d 1h`.",
        parse_mode="Markdown"
    )


async def chart_cmd(update: Update, context: ContextTypes.DEFAULT_TYPE):
    args = update.message.text.split()
    args[0] = args[0][1:].split("@")[0]  # "/BTC" -> "BTC"
    if len(args) < 3:
        await update.message.reply_text("Example: `/BTC 30d 5m`\nUse /help for custom date syntax.", parse_mode="Markdown")
        return
    try:
        symbol, start, end, interval = parse_request(args)
        await update.message.reply_text(
            f"⏳ Fetching {symbol} {interval} candles from Binance and building your PDF…"
        )
        await context.bot.send_chat_action(update.effective_chat.id, ChatAction.UPLOAD_DOCUMENT)
        df = await fetch_klines(symbol, start, end, interval)
        async with PLOT_LOCK:
            pdf = await asyncio.to_thread(make_pdf, df, symbol, start, end, interval)
        filename = f"{symbol}_{interval}_{start:%Y%m%d}_{end:%Y%m%d}.pdf"
        caption = (
            f"📈 {symbol} | Binance USDT Perpetual\n"
            f"Timeframe: {interval} | Candles: {len(df):,}\n"
            f"From: {start:%Y-%m-%d %H:%M} UTC\nTo: {end:%Y-%m-%d %H:%M} UTC"
        )
        await update.message.reply_document(
            document=pdf,
            filename=filename,
            caption=caption
        )
    except ValueError as exc:
        await update.message.reply_text(f"⚠️ {exc}")
    except Exception as exc:
        log.exception("Chart generation failed")
        await update.message.reply_text(f"❌ Could not generate chart: {str(exc)[:700]}")


async def error_handler(update: object, context: ContextTypes.DEFAULT_TYPE):
    log.exception("Unhandled bot error", exc_info=context.error)


def main():
    if not BOT_TOKEN:
        raise RuntimeError("BOT_TOKEN environment variable is missing.")
    app = Application.builder().token(BOT_TOKEN).build()
    app.add_handler(CommandHandler("start", start))
    app.add_handler(CommandHandler("help", help_cmd))
    app.add_handler(CommandHandler("coins", coins_cmd))
    # /BTC, /ETH jaise baaki sab commands (edited messages ignore)
    app.add_handler(MessageHandler(filters.COMMAND & filters.UpdateType.MESSAGE, chart_cmd))
    app.add_error_handler(error_handler)
    log.info("Bot polling started")
    app.run_polling(allowed_updates=Update.ALL_TYPES)


if __name__ == "__main__":
    main()
