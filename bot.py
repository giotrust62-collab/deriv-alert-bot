"""
Deriv Price Alert Bot (GitHub Actions edition, private use)

This script does not run forever. GitHub Actions starts it every few minutes,
and each run does one pass:

  1. read new Telegram messages from the owner and answer commands
  2. check every active price alert against Deriv candles since the last run
  3. send scheduled price updates that are due
  4. save the encrypted state file so the next run can continue

Only the Telegram IDs in OWNER_IDS can use the bot. Everyone else is ignored.
Configuration comes only from environment variables (GitHub Secrets).
"""

import hashlib
import html
import json
import logging
import math
import os
import re
import sys
import time
import traceback
from datetime import datetime, timedelta
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

import requests
from cryptography.fernet import Fernet, InvalidToken
from websockets.sync.client import connect as ws_connect

# ---------------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------------

BOT_TOKEN = os.environ.get("TELEGRAM_BOT_TOKEN", "").strip()
DERIV_APP_ID = os.environ.get("DERIV_APP_ID", "1089").strip() or "1089"
STATE_KEY = os.environ.get("STATE_KEY", "").strip()
STATE_FILE = os.environ.get("STATE_FILE", "state.enc")
DEFAULT_TZ = os.environ.get("DEFAULT_TZ", "Africa/Lagos").strip() or "Africa/Lagos"
OWNER_IDS = {
    int(x) for x in re.split(r"[,\s]+", os.environ.get("OWNER_IDS", "")) if x.strip().isdigit()
}

DERIV_WS_URLS = [  # main host first, Deriv's older host as a fallback
    f"wss://ws.derivws.com/websockets/v3?app_id={DERIV_APP_ID}",
    f"wss://ws.binaryws.com/websockets/v3?app_id={DERIV_APP_ID}",
]
TELEGRAM_API = f"https://api.telegram.org/bot{BOT_TOKEN}/"

MAX_ALERTS = 100
MAX_SCHEDULES = 30
MIN_INTERVAL_MIN = 5            # shortest "every" schedule
MAX_INTERVAL_MIN = 24 * 60
MAX_LOOKBACK_SECONDS = 3 * 3600  # never scan more than 3 hours of candles

SYMBOL_RE = re.compile(r"^[A-Za-z0-9_]{2,20}$")
TIME_RE = re.compile(r"^([01]?\d|2[0-3]):([0-5]\d)$")
TZ_RE = re.compile(r"^[A-Za-z_]+(/[A-Za-z0-9_+\-]+){0,2}$")

COMMANDS = [
    ("setalert", "Alert me at a price: /setalert R_100 1500"),
    ("myalerts", "List my active alerts"),
    ("cancelalert", "Cancel an alert: /cancelalert 3"),
    ("price", "Current price: /price R_100"),
    ("every", "Price update every N minutes: /every R_100 30"),
    ("daily", "Daily price update: /daily R_100 08:00"),
    ("schedules", "List my scheduled updates"),
    ("unschedule", "Stop a scheduled update: /unschedule 2"),
    ("pairs", "List Deriv symbols: /pairs volatility"),
    ("timezone", "Set my timezone: /timezone Africa/Lagos"),
    ("status", "Alerts, schedules and last check"),
    ("help", "How to use the bot"),
]

# ---------------------------------------------------------------------------
# Logging that never prints secrets
# ---------------------------------------------------------------------------


def redact(text) -> str:
    text = str(text)
    for secret in (BOT_TOKEN, STATE_KEY):
        if secret:
            text = text.replace(secret, "***")
    return text


class RedactFilter(logging.Filter):
    def filter(self, record):
        record.msg = redact(record.getMessage())
        record.args = ()
        return True


log = logging.getLogger("bot")


def setup_logging():
    handler = logging.StreamHandler(sys.stdout)
    handler.setFormatter(logging.Formatter("%(asctime)s %(levelname)s %(message)s"))
    handler.addFilter(RedactFilter())
    log.addHandler(handler)
    log.setLevel(logging.INFO)


def log_exception(where: str):
    log.error("%s failed:\n%s", where, redact(traceback.format_exc()))


# ---------------------------------------------------------------------------
# Encrypted state
# ---------------------------------------------------------------------------


def new_state() -> dict:
    return {
        "version": 2,
        "offset": 0,
        "last_check": 0,
        "next_id": 1,
        "commands_hash": "",
        "tz": DEFAULT_TZ,
        "pending": {},
        "alerts": [],
        "schedules": [],
        "symbols": {"fetched": 0, "list": {}},
    }


def load_state() -> dict:
    if not os.path.exists(STATE_FILE):
        log.info("No saved state yet, starting fresh")
        return new_state()
    with open(STATE_FILE, "rb") as f:
        blob = f.read()
    try:
        data = Fernet(STATE_KEY.encode()).decrypt(blob)
    except (InvalidToken, ValueError):
        # Never overwrite state we cannot read: a wrong key would wipe all alerts
        log.critical("Cannot decrypt %s. Check the STATE_KEY secret. Stopping without changes.", STATE_FILE)
        sys.exit(2)
    state = json.loads(data)
    for key, value in new_state().items():
        state.setdefault(key, value)
    return state


def save_state(state: dict):
    data = json.dumps(state, separators=(",", ":")).encode()
    blob = Fernet(STATE_KEY.encode()).encrypt(data)
    tmp = STATE_FILE + ".tmp"
    with open(tmp, "wb") as f:
        f.write(blob)
    os.replace(tmp, STATE_FILE)
    log.info("State saved (%d alerts, %d schedules)", len(state["alerts"]), len(state["schedules"]))


# ---------------------------------------------------------------------------
# Telegram
# ---------------------------------------------------------------------------

HTTP = requests.Session()


def tg(method: str, **params) -> dict:
    try:
        r = HTTP.post(TELEGRAM_API + method, json=params, timeout=30)
        data = r.json()
    except Exception as e:  # the URL contains the token, so never log the raw exception
        log.warning("Telegram %s error: %s", method, type(e).__name__)
        return {"ok": False, "description": type(e).__name__}
    if not data.get("ok"):
        log.warning("Telegram %s refused: %s", method, data.get("description"))
    return data


def send(chat_id: int, text: str):
    """Send HTML text, split into Telegram-sized pieces."""
    chunks, current = [], ""
    for line in text.split("\n"):
        if len(current) + len(line) + 1 > 3900:
            chunks.append(current)
            current = ""
        current += line + "\n"
    if current.strip():
        chunks.append(current)
    for chunk in chunks:
        tg("sendMessage", chat_id=chat_id, text=chunk, parse_mode="HTML",
           disable_web_page_preview=True)


def esc(value) -> str:
    return html.escape(str(value), quote=False)


# ---------------------------------------------------------------------------
# Deriv API (one websocket connection per run)
# ---------------------------------------------------------------------------


class DerivError(Exception):
    pass


class Deriv:
    def __init__(self):
        self.ws = None
        self.req_id = 0
        self.price_cache = {}

    def _open(self):
        last_error = None
        for attempt in range(2):
            for url in DERIV_WS_URLS:
                try:
                    return ws_connect(url, open_timeout=20, close_timeout=5)
                except Exception as e:
                    last_error = e
                    log.warning("Deriv connection to %s failed (%s: %s)",
                                url.split("/")[2], type(e).__name__, e)
            time.sleep(3)
        raise DerivError(f"Could not connect to Deriv: {type(last_error).__name__}")

    def _call(self, payload: dict) -> dict:
        try:
            return self._call_once(payload)
        except (DerivError, ValueError):
            raise
        except Exception as e:  # dropped connection: reconnect once and retry
            log.warning("Deriv connection lost (%s), reconnecting", type(e).__name__)
            self.close()
            return self._call_once(payload)

    def _call_once(self, payload: dict) -> dict:
        if self.ws is None:
            self.ws = self._open()
        self.req_id += 1
        payload = dict(payload, req_id=self.req_id)
        self.ws.send(json.dumps(payload))
        deadline = time.time() + 20
        while time.time() < deadline:
            msg = json.loads(self.ws.recv(timeout=20))
            if msg.get("req_id") != self.req_id:
                continue
            if "error" in msg:
                raise DerivError(msg["error"].get("message", "Deriv error"))
            return msg
        raise DerivError("Deriv timeout")

    def active_symbols(self) -> dict:
        msg = self._call({"active_symbols": "brief"})
        out = {}
        for s in msg.get("active_symbols", []):
            out[s["symbol"]] = {
                "name": s.get("display_name", s["symbol"]),
                "market": s.get("market_display_name", ""),
                "sub": s.get("submarket_display_name", ""),
                "pip": s.get("pip", 0.01),
                "open": bool(s.get("exchange_is_open", 1)),
            }
        return out

    def last_price(self, symbol: str):
        if symbol in self.price_cache:
            return self.price_cache[symbol]
        msg = self._call({"ticks_history": symbol, "end": "latest", "count": 1, "style": "ticks"})
        hist = msg.get("history", {})
        prices, times = hist.get("prices") or [], hist.get("times") or []
        if not prices:
            raise DerivError("No price returned")
        result = (float(prices[-1]), int(times[-1]))
        self.price_cache[symbol] = result
        return result

    def candles(self, symbol: str, start: int) -> list:
        msg = self._call({
            "ticks_history": symbol, "style": "candles", "granularity": 60,
            "start": int(start), "end": "latest", "adjust_start_time": 1,
        })
        candles = msg.get("candles") or []
        if candles:
            self.price_cache[symbol] = (float(candles[-1]["close"]), int(candles[-1]["epoch"]))
        return candles

    def close(self):
        if self.ws is not None:
            try:
                self.ws.close()
            except Exception:
                pass
            self.ws = None


# ---------------------------------------------------------------------------
# The bot
# ---------------------------------------------------------------------------


def fmt_dt(epoch: float, tz: ZoneInfo) -> str:
    return datetime.fromtimestamp(epoch, tz).strftime("%d %b %Y %H:%M")


class Bot:
    def __init__(self, state: dict, deriv: Deriv, now: float = None):
        self.state = state
        self.deriv = deriv
        self.now = now or time.time()

    @property
    def tz(self) -> ZoneInfo:
        try:
            return ZoneInfo(self.state.get("tz") or DEFAULT_TZ)
        except (ZoneInfoNotFoundError, ValueError):
            return ZoneInfo("UTC")

    def new_id(self) -> int:
        i = self.state["next_id"]
        self.state["next_id"] = i + 1
        return i

    def active_alerts(self, uid: int) -> list:
        return [a for a in self.state["alerts"] if a["user"] == uid and a["active"]]

    def schedules(self, uid: int) -> list:
        return [s for s in self.state["schedules"] if s["user"] == uid]

    # ----- symbols and prices ----------------------------------------------

    def symbols(self) -> dict:
        cache = self.state["symbols"]
        if cache["list"] and self.now - cache["fetched"] < 12 * 3600:
            return cache["list"]
        try:
            cache["list"] = self.deriv.active_symbols()
            cache["fetched"] = self.now
        except Exception:
            log_exception("active_symbols")
        return cache["list"]

    def resolve_symbol(self, raw: str):
        raw = (raw or "").strip()
        if not SYMBOL_RE.fullmatch(raw):
            return None
        syms = self.symbols()
        if syms:
            lookup = {k.lower(): k for k in syms}
            return lookup.get(raw.lower())
        # Symbol list unavailable: accept the symbol only if Deriv returns a price for it
        try:
            self.deriv.last_price(raw)
            return raw
        except Exception:
            return None

    def symbol_name(self, sym: str) -> str:
        info = self.state["symbols"]["list"].get(sym)
        return f"{info['name']} ({sym})" if info else sym

    def fmt_price(self, sym: str, price: float) -> str:
        info = self.state["symbols"]["list"].get(sym) or {}
        pip = float(info.get("pip") or 0.01)
        decimals = max(0, min(8, round(-math.log10(pip)))) if pip > 0 else 2
        return f"{price:,.{decimals}f}"

    # ----- command handling ------------------------------------------------

    def process_updates(self):
        handled = 0
        for _ in range(5):
            data = tg("getUpdates", offset=self.state["offset"], timeout=0, limit=100,
                      allowed_updates=["message"])
            if not data.get("ok"):
                desc = str(data.get("description", "")).lower()
                if "webhook" in desc:
                    log.warning("Removing an old webhook so polling can work")
                    tg("deleteWebhook", drop_pending_updates=False)
                    continue
                if "conflict" in desc:
                    log.error("Another copy of this bot is polling Telegram (for example the old "
                              "Render worker). Stop it, then this one will receive messages.")
                return
            updates = data.get("result", [])
            if not updates:
                return
            for upd in updates:
                self.state["offset"] = upd["update_id"] + 1
                msg = upd.get("message")
                if not msg or "text" not in msg:
                    continue
                uid = (msg.get("from") or {}).get("id")
                if msg.get("chat", {}).get("type") != "private" or uid not in OWNER_IDS:
                    if uid:
                        log.info("Ignored a message from a non-owner account")
                    continue
                handled += 1
                if handled > 30:
                    continue
                try:
                    self.handle(uid, msg["text"][:300])
                except Exception:
                    log_exception("command")
                    send(uid, "❌ Something went wrong with that command. Please try again.")

    # Commands tapped from the menu arrive without details, so the bot asks for
    # them and treats the next plain message as the rest of the command.
    FOLLOW_UPS = {
        "setalert": "Send the symbol and target price, for example:\n<code>R_100 1500</code>\n"
                    "(you can add above or below at the end)",
        "price": "Send one or more symbols, for example:\n<code>R_100 R_25</code>",
        "every": "Send the symbol and minutes between updates, for example:\n<code>R_100 30</code>",
        "daily": "Send the symbol and time of day, for example:\n<code>R_100 08:00</code>",
        "cancelalert": "Send the alert number from /myalerts, or <code>all</code>",
        "unschedule": "Send the update number from /schedules, or <code>all</code>",
    }

    def handle(self, uid: int, text: str):
        text = text.strip()
        pending = self.state.setdefault("pending", {})
        if not text.startswith("/"):
            cmd = pending.pop(str(uid), None)
            if cmd:
                getattr(self, f"cmd_{cmd}")(uid, text.split())
            else:
                send(uid, "Send /help to see what I can do.")
            return
        pending.pop(str(uid), None)
        parts = text.split()
        cmd = parts[0][1:].split("@")[0].lower()
        handler = getattr(self, f"cmd_{cmd}", None)
        if handler is None:
            send(uid, "Unknown command. Type / to see the menu, or send /help.")
            return
        if not parts[1:] and cmd in self.FOLLOW_UPS:
            pending[str(uid)] = cmd
            send(uid, self.FOLLOW_UPS[cmd])
            return
        handler(uid, parts[1:])

    def cmd_start(self, uid, args):
        send(uid, (
            "👋 <b>Deriv Price Alert Bot</b>\n\n"
            "Set an alert:  /setalert R_100 1500\n"
            "Check a price:  /price R_100\n"
            "Updates every 30 min:  /every R_100 30\n"
            "Daily update at 8am:  /daily R_100 08:00\n\n"
            "Prices are checked every few minutes, so replies and alerts can take 5 to 15 "
            "minutes to arrive. Type / to see every command."))

    def cmd_help(self, uid, args):
        lines = ["<b>Commands</b>", ""] + [f"/{c}  {esc(d)}" for c, d in COMMANDS]
        lines += ["", "Alerts compare against every 1 minute candle since the last check, so a "
                  "quick spike that touches your price is still caught."]
        send(uid, "\n".join(lines))

    def cmd_status(self, uid, args):
        last = self.state.get("last_check")
        send(uid, (
            f"Active alerts: {len(self.active_alerts(uid))}\n"
            f"Scheduled updates: {len(self.schedules(uid))}\n"
            f"Timezone: {esc(self.state['tz'])}\n"
            f"Last check: {fmt_dt(last, self.tz) if last else 'not yet'}"))

    # alerts

    def cmd_setalert(self, uid, args):
        if len(args) < 2 or len(args) > 3:
            send(uid, "Usage: /setalert SYMBOL PRICE [above|below]\nExample: /setalert R_100 1500")
            return
        if len(self.active_alerts(uid)) >= MAX_ALERTS:
            send(uid, f"You already have {MAX_ALERTS} active alerts. Cancel some first.")
            return
        sym = self.resolve_symbol(args[0])
        if not sym:
            send(uid, f"❌ Unknown symbol <code>{esc(args[0][:20])}</code>. Send /pairs to see valid symbols.")
            return
        try:
            target = float(args[1].replace(",", ""))
            if not math.isfinite(target) or target <= 0 or target >= 1e9:
                raise ValueError
        except ValueError:
            send(uid, "❌ The price must be a positive number, for example 1500 or 1.0855")
            return
        try:
            current, _ = self.deriv.last_price(sym)
        except Exception:
            log_exception(f"price for {sym}")
            send(uid, "❌ Could not reach Deriv right now. Please try again in a few minutes.")
            return
        if len(args) == 3:
            direction = args[2].lower()
            if direction not in ("above", "below"):
                send(uid, "❌ Direction must be above or below.")
                return
        else:
            direction = "above" if target > current else "below"
        if (direction == "above" and current >= target) or (direction == "below" and current <= target):
            send(uid, (f"ℹ️ {esc(sym)} is already {direction} {self.fmt_price(sym, target)} "
                       f"(now {self.fmt_price(sym, current)}). Pick a price it has not reached yet."))
            return
        alert = {"id": self.new_id(), "user": uid, "symbol": sym, "target": target,
                 "dir": direction, "created": self.now, "active": True}
        self.state["alerts"].append(alert)
        send(uid, (f"✅ Alert #{alert['id']} set\n\n{esc(self.symbol_name(sym))}\n"
                   f"Notify when price goes <b>{direction} {self.fmt_price(sym, target)}</b>\n"
                   f"Current price: {self.fmt_price(sym, current)}"))

    def cmd_myalerts(self, uid, args):
        alerts = self.active_alerts(uid)
        if not alerts:
            send(uid, "You have no active alerts. Create one with /setalert R_100 1500")
            return
        lines = ["<b>Your active alerts</b>", ""]
        for a in alerts:
            lines.append(f"#{a['id']}  {esc(a['symbol'])} {a['dir']} "
                         f"{self.fmt_price(a['symbol'], a['target'])}")
        lines += ["", "Cancel with /cancelalert ID or /cancelalert all"]
        send(uid, "\n".join(lines))

    def cmd_cancelalert(self, uid, args):
        alerts = self.active_alerts(uid)
        if not args:
            send(uid, "Usage: /cancelalert ID (see /myalerts) or /cancelalert all")
            return
        if args[0].lower() == "all":
            for a in alerts:
                a["active"], a["closed"] = False, self.now
            send(uid, f"🗑 Cancelled {len(alerts)} alert(s).")
            return
        if not args[0].lstrip("#").isdigit():
            send(uid, "❌ Give the alert number from /myalerts, for example /cancelalert 3")
            return
        aid = int(args[0].lstrip("#"))
        for a in alerts:
            if a["id"] == aid:
                a["active"], a["closed"] = False, self.now
                send(uid, f"🗑 Alert #{aid} cancelled.")
                return
        send(uid, f"❌ You have no active alert #{aid}.")

    def cmd_price(self, uid, args):
        if not args:
            send(uid, "Usage: /price R_100 (up to 10 symbols)")
            return
        lines = []
        for raw in args[:10]:
            sym = self.resolve_symbol(raw)
            if not sym:
                lines.append(f"❌ {esc(raw[:20])}: unknown symbol")
                continue
            try:
                price, epoch = self.deriv.last_price(sym)
                lines.append(f"💹 {esc(self.symbol_name(sym))}: <b>{self.fmt_price(sym, price)}</b> "
                             f"({fmt_dt(epoch, self.tz)})")
            except Exception:
                log_exception(f"price for {sym}")
                lines.append(f"❌ {esc(sym)}: price not available right now")
        send(uid, "\n".join(lines))

    def cmd_pairs(self, uid, args):
        syms = self.symbols()
        if not syms:
            send(uid, "❌ Could not load the symbol list from Deriv. Try again shortly.")
            return
        needle = " ".join(args).lower()[:30]
        groups = {}
        for sym, info in sorted(syms.items(), key=lambda kv: (kv[1]["market"], kv[1]["name"])):
            hay = f"{sym} {info['name']} {info['market']} {info['sub']}".lower()
            if needle and needle not in hay:
                continue
            groups.setdefault(info["market"] or "Other", []).append(
                f"<code>{esc(sym)}</code>  {esc(info['name'])}{'' if info['open'] else '  (closed)'}")
        if not groups:
            send(uid, f"No symbols match <i>{esc(needle)}</i>.")
            return
        lines = []
        for market, items in groups.items():
            lines += [f"<b>{esc(market)}</b>"] + items + [""]
        lines.append("Use the code on the left, for example /setalert R_100 1500")
        send(uid, "\n".join(lines))

    # schedules

    def cmd_every(self, uid, args):
        if len(args) != 2:
            send(uid, f"Usage: /every SYMBOL MINUTES\nExample: /every R_100 30 (minimum {MIN_INTERVAL_MIN}). "
                      "You can also write 2h.")
            return
        if len(self.schedules(uid)) >= MAX_SCHEDULES:
            send(uid, f"You already have {MAX_SCHEDULES} scheduled updates.")
            return
        sym = self.resolve_symbol(args[0])
        if not sym:
            send(uid, f"❌ Unknown symbol <code>{esc(args[0][:20])}</code>. Send /pairs to see valid symbols.")
            return
        m = re.fullmatch(r"(\d{1,4})\s*(m|min|h)?", args[1].lower())
        if not m:
            send(uid, "❌ Interval must look like 30, 45m or 2h.")
            return
        minutes = int(m.group(1)) * (60 if m.group(2) == "h" else 1)
        if not MIN_INTERVAL_MIN <= minutes <= MAX_INTERVAL_MIN:
            send(uid, f"❌ Interval must be between {MIN_INTERVAL_MIN} minutes and 24 hours.")
            return
        s = {"id": self.new_id(), "user": uid, "symbol": sym, "kind": "every",
             "minutes": minutes, "last_sent": 0, "last_day": "", "last_price": None}
        self.state["schedules"].append(s)
        send(uid, f"⏰ Update #{s['id']}: {esc(self.symbol_name(sym))} every {minutes} minutes.\n"
                  "The first update is on its way.")

    def cmd_daily(self, uid, args):
        if len(args) != 2 or not TIME_RE.fullmatch(args[1]):
            send(uid, "Usage: /daily SYMBOL HH:MM (24 hour time in your timezone)\n"
                      "Example: /daily R_100 08:00")
            return
        if len(self.schedules(uid)) >= MAX_SCHEDULES:
            send(uid, f"You already have {MAX_SCHEDULES} scheduled updates.")
            return
        sym = self.resolve_symbol(args[0])
        if not sym:
            send(uid, f"❌ Unknown symbol <code>{esc(args[0][:20])}</code>. Send /pairs to see valid symbols.")
            return
        hh, mm = args[1].split(":")
        at = f"{int(hh):02d}:{mm}"
        s = {"id": self.new_id(), "user": uid, "symbol": sym, "kind": "daily",
             "time": at, "last_sent": 0, "last_day": "", "last_price": None}
        local_now = datetime.fromtimestamp(self.now, self.tz)
        if local_now >= local_now.replace(hour=int(hh), minute=int(mm), second=0, microsecond=0):
            s["last_day"] = local_now.date().isoformat()  # first update tomorrow
        self.state["schedules"].append(s)
        send(uid, f"⏰ Update #{s['id']}: {esc(self.symbol_name(sym))} every day at {at} "
                  f"({esc(self.state['tz'])}). Change timezone with /timezone.")

    def cmd_schedules(self, uid, args):
        items = self.schedules(uid)
        if not items:
            send(uid, "No scheduled updates. Try /every R_100 30 or /daily R_100 08:00")
            return
        lines = ["<b>Your scheduled updates</b>", ""]
        for s in items:
            when = f"every {s['minutes']} min" if s["kind"] == "every" else f"daily at {s['time']}"
            lines.append(f"#{s['id']}  {esc(s['symbol'])}  {when}")
        lines += ["", "Stop one with /unschedule ID or /unschedule all"]
        send(uid, "\n".join(lines))

    def cmd_unschedule(self, uid, args):
        if not args:
            send(uid, "Usage: /unschedule ID (see /schedules) or /unschedule all")
            return
        mine = self.schedules(uid)
        if args[0].lower() == "all":
            self.state["schedules"] = [s for s in self.state["schedules"] if s["user"] != uid]
            send(uid, f"🗑 Stopped {len(mine)} scheduled update(s).")
            return
        if not args[0].lstrip("#").isdigit():
            send(uid, "❌ Give the number from /schedules, for example /unschedule 2")
            return
        sid = int(args[0].lstrip("#"))
        before = len(self.state["schedules"])
        self.state["schedules"] = [s for s in self.state["schedules"]
                                   if not (s["user"] == uid and s["id"] == sid)]
        if len(self.state["schedules"]) < before:
            send(uid, f"🗑 Scheduled update #{sid} stopped.")
        else:
            send(uid, f"❌ You have no scheduled update #{sid}.")

    def cmd_timezone(self, uid, args):
        if not args:
            send(uid, f"Your timezone is {esc(self.state['tz'])}.\nChange it with /timezone Area/City, "
                      "for example /timezone Africa/Lagos or /timezone Europe/London")
            return
        name = args[0][:40]
        try:
            if not TZ_RE.fullmatch(name):
                raise ValueError
            ZoneInfo(name)
        except (ZoneInfoNotFoundError, ValueError):
            send(uid, "❌ Unknown timezone. Use the Area/City format, for example Africa/Lagos")
            return
        self.state["tz"] = name
        send(uid, f"✅ Timezone set to {esc(name)}. Daily updates now follow this time.")

    # ----- scheduled work --------------------------------------------------

    def check_alerts(self):
        last = self.state.get("last_check") or (self.now - 600)
        window_start = int(max(last, self.now - MAX_LOOKBACK_SECONDS)) - 60
        by_symbol = {}
        for a in self.state["alerts"]:
            if a["active"]:
                by_symbol.setdefault(a["symbol"], []).append(a)
        for sym, alerts in by_symbol.items():
            start = max(window_start, int(min(a["created"] for a in alerts)) - 60)
            try:
                candles = self.deriv.candles(sym, start)
            except Exception:
                log_exception(f"candles for {sym}")
                continue
            for a in alerts:
                # skip the minute in which the alert was created, then use full candles
                first_full = int(a["created"]) - int(a["created"]) % 60 + 60
                usable = [c for c in candles if int(c["epoch"]) >= first_full]
                if a["dir"] == "above":
                    hits = [c for c in usable if float(c["high"]) >= a["target"]]
                else:
                    hits = [c for c in usable if float(c["low"]) <= a["target"]]
                if not hits:
                    continue
                a["active"], a["closed"] = False, self.now
                now_price = float(candles[-1]["close"])
                send(a["user"], (
                    f"🚨 <b>PRICE ALERT #{a['id']}</b>\n\n"
                    f"{esc(self.symbol_name(sym))} went <b>{a['dir']} "
                    f"{self.fmt_price(sym, a['target'])}</b>\n"
                    f"Reached at: {fmt_dt(int(hits[0]['epoch']), self.tz)}\n"
                    f"Current price: {self.fmt_price(sym, now_price)}"))
                log.info("Alert %s triggered for %s", a["id"], sym)
        # Drop finished alerts older than 30 days so the state file stays small
        cutoff = self.now - 30 * 86400
        self.state["alerts"] = [a for a in self.state["alerts"]
                                if a["active"] or a.get("closed", a["created"]) > cutoff]

    def run_schedules(self):
        local = datetime.fromtimestamp(self.now, self.tz)
        for s in self.state["schedules"]:
            due = False
            if s["kind"] == "every":
                due = self.now - s.get("last_sent", 0) >= s["minutes"] * 60 - 120
            else:
                hh, mm = map(int, s["time"].split(":"))
                target = local.replace(hour=hh, minute=mm, second=0, microsecond=0)
                today = local.date().isoformat()
                if s.get("last_day") != today and local >= target:
                    s["last_day"] = today
                    due = local - target <= timedelta(hours=3)  # skip if runs were down for hours
            if not due:
                continue
            sym = s["symbol"]
            try:
                price, epoch = self.deriv.last_price(sym)
            except Exception:
                log_exception(f"scheduled price for {sym}")
                continue
            change = ""
            if s.get("last_price"):
                diff = price - s["last_price"]
                pct = diff / s["last_price"] * 100
                arrow = "🔼" if diff > 0 else ("🔽" if diff < 0 else "⏺")
                change = f"\nChange since last update: {arrow} {diff:+,.4g} ({pct:+.2f}%)"
            s["last_sent"], s["last_price"] = self.now, price
            send(s["user"], (f"📈 <b>{esc(self.symbol_name(sym))}</b>\n"
                             f"Price: <b>{self.fmt_price(sym, price)}</b>\n"
                             f"Time: {fmt_dt(epoch, self.tz)}{change}"))

    def ensure_commands(self):
        digest = hashlib.sha256(json.dumps(COMMANDS).encode()).hexdigest()
        if self.state.get("commands_hash") == digest:
            return
        cmds = [{"command": c, "description": d} for c, d in COMMANDS]
        if tg("setMyCommands", commands=cmds).get("ok"):
            self.state["commands_hash"] = digest
            log.info("Telegram command menu updated")


# ---------------------------------------------------------------------------
# Entry point
# ---------------------------------------------------------------------------


def check_config() -> bool:
    missing = [n for n, v in (("TELEGRAM_BOT_TOKEN", BOT_TOKEN), ("STATE_KEY", STATE_KEY)) if not v]
    if not OWNER_IDS:
        missing.append("OWNER_IDS")
    if missing:
        log.critical("Missing secrets: %s", ", ".join(missing))
        return False
    try:
        Fernet(STATE_KEY.encode())
    except (ValueError, TypeError):
        log.critical("STATE_KEY is not a valid key. Generate one as described in README.md")
        return False
    return True


def main():
    setup_logging()
    if not check_config():
        sys.exit(1)
    run_started = time.time()
    state = load_state()
    deriv = Deriv()
    bot = Bot(state, deriv, now=run_started)
    phases = [("commands menu", bot.ensure_commands), ("messages", bot.process_updates),
              ("alerts", bot.check_alerts), ("schedules", bot.run_schedules)]
    try:
        for name, phase in phases:
            try:
                phase()
            except Exception:
                log_exception(name)
    finally:
        deriv.close()
        state["last_check"] = run_started
        save_state(state)
    log.info("Run finished in %.1fs", time.time() - run_started)


if __name__ == "__main__":
    main()
