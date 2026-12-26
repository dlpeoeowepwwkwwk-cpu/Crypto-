# pip install python-telegram-bot requests pandas matplotlib
# BOT_TOKEN env set karo, phir: python bot.py
import asyncio, io, os, time
import numpy as np
import pandas as pd
import requests
import matplotlib
matplotlib.use("Agg")
from matplotlib.figure import Figure
from matplotlib.backends.backend_pdf import PdfPages

URL = "https://fapi.binance.com/fapi/v1/klines"
TF = {"1m": 1, "3m": 3, "5m": 5, "15m": 15, "30m": 30, "1h": 60, "2h": 120, "4h": 240, "1d": 1440}
ALIAS = {"BTC": "BTCUSDT", "GOLD": "XAUUSDT", "XAU": "XAUUSDT"}
PER_PAGE, MAX_CANDLES = 192, 9000
UP, DOWN, TXT = "#089981", "#f23645", "#131722"


def fetch(symbol, tf, days):
    step = TF[tf] * 60_000
    now = int(time.time() * 1000)
    start = now - days * 86_400_000
    t, rows = start - 200 * step, []          # 200 extra candles: EMA warm-up
    while t < now:
        r = requests.get(URL, params={"symbol": symbol, "interval": tf,
                                      "startTime": t, "limit": 1500}, timeout=20)
        if r.status_code == 400:
            raise ValueError("Galat coin symbol")
        r.raise_for_status()
        batch = r.json()
        if not batch:
            break
        rows += batch
        t = batch[-1][0] + step
    if not rows:
        raise ValueError("Data nahi mila")
    df = pd.DataFrame(rows).iloc[:, :6]
    df.columns = ["ms", "o", "h", "l", "c", "v"]
    df = df.astype(float)
    df["ema50"] = df.c.ewm(span=50, adjust=False).mean()
    df["ema200"] = df.c.ewm(span=200, adjust=False).mean()
    df = df[df.ms >= start].reset_index(drop=True)
    df["time"] = pd.to_datetime(df.ms, unit="ms", utc=True).dt.tz_convert("Asia/Kolkata")
    return df


def page(pdf, d, title):
    fig = Figure(figsize=(16, 9), facecolor="white")
    a, v = fig.subplots(2, 1, sharex=True, height_ratios=[5, 1])
    x = np.arange(len(d))
    col = np.where(d.c >= d.o, UP, DOWN)
    lw = max(0.3, min(5, 500 / len(d)))
    a.vlines(x, d.l, d.h, colors=col, linewidth=min(1, lw))
    a.vlines(x, np.minimum(d.o, d.c), np.maximum(d.o, d.c), colors=col, linewidth=lw)
    a.plot(x, d.ema50, color="#2962ff", lw=1, label="EMA 50")
    a.plot(x, d.ema200, color="#ff9800", lw=1, label="EMA 200")
    v.bar(x, d.v, color=col, width=0.7)
    last = d.c.iloc[-1]
    a.axhline(last, color="#787b86", ls="--", lw=0.7)
    a.annotate(f"{last:,.2f}", (1, last), xycoords=("axes fraction", "data"), color="white",
               va="center", bbox=dict(fc=col[-1], ec="none"))
    for ax in (a, v):
        ax.yaxis.tick_right()
        ax.grid(color="#eef0f3")
        ax.tick_params(colors=TXT, length=0)
        for s in ax.spines.values():
            s.set_color("#e0e3eb")
    ticks = np.linspace(0, len(d) - 1, min(9, len(d))).astype(int)
    v.set_xticks(ticks, [d.time.iloc[i].strftime("%d %b\n%H:%M") for i in ticks])
    a.set_title(title, loc="left", color=TXT, fontsize=14, fontweight="bold")
    a.legend(loc="upper left", frameon=False)
    fig.tight_layout()
    pdf.savefig(fig)


def make_pdf(symbol, tf, days):
    df = fetch(symbol, tf, days)
    head = f"{symbol}  •  {tf}  •  {days}d"
    buf = io.BytesIO()
    with PdfPages(buf) as pdf:
        page(pdf, df, f"{head}  •  Overview  •  H {df.h.max():,.2f}  L {df.l.min():,.2f}")
        if len(df) > PER_PAGE:
            parts = range(0, len(df), PER_PAGE)
            for n, i in enumerate(parts, 1):
                page(pdf, df.iloc[i:i + PER_PAGE], f"{head}  •  Detail {n}/{len(parts)}  (IST)")
    buf.seek(0)
    return buf


async def chart(update, context):
    try:
        coin, tf, period = context.args
        coin, tf = coin.upper(), tf.lower()
        days = int(period.lower().removesuffix("d"))
        assert tf in TF and days >= 1
    except (ValueError, AssertionError):
        return await update.message.reply_text("Use: /chart btc 15m 7d")
    if days * 1440 / TF[tf] > MAX_CANDLES:
        return await update.message.reply_text("Range bahut badi hai, days kam karo ya bada timeframe lo.")
    symbol = ALIAS.get(coin, coin if coin.endswith("USDT") else coin + "USDT")
    msg = await update.message.reply_text("PDF ban rahi hai...")
    try:
        buf = await asyncio.to_thread(make_pdf, symbol, tf, days)
        await update.message.reply_document(buf, filename=f"{symbol}_{tf}_{days}d.pdf")
        await msg.delete()
    except Exception as e:
        err = str(e) if isinstance(e, ValueError) else type(e).__name__
        await msg.edit_text(f"Error: {err}")


def main():
    from telegram.ext import Application, CommandHandler
    app = Application.builder().token(os.environ["9014772615:AAGjvNh04qwUbs7nmFpA8JJNZYBoieOmWlQ"]).build()
    app.add_handler(CommandHandler("chart", chart))
    app.run_polling()


if __name__ == "__main__":
    main()
    
