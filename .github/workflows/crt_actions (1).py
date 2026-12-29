import html as htmlmod
import json
import math
import os
import queue
import re
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
from datetime import datetime, timedelta
from zoneinfo import ZoneInfo

import numpy as np
import pandas as pd

TZ = ZoneInfo("Asia/Kolkata")
# Box timeframe: nam -> (interval, ek candle no samay)
TF_BOX = {"1H": ("1h", timedelta(hours=1)),
          "15m": ("15m", timedelta(minutes=15)),
          "5m": ("5m", timedelta(minutes=5))}
# Trading sessions: (key, nam, timezone, khule (local hour), bandh (local hour)) - DST aapoaap
SESSIONS = [("syd", "Sydney", "Australia/Sydney", 7, 16),
            ("asia", "Asia (Tokyo)", "Asia/Tokyo", 9, 18),
            ("lon", "London", "Europe/London", 8, 17),
            ("ny", "New York", "America/New_York", 8, 17)]
TG_FILE = os.path.join(os.path.dirname(os.path.abspath(__file__)), "crt_telegram.json")
AL_FILE = os.path.join(os.path.dirname(os.path.abspath(__file__)), "crt_alerts.json")
FONT = ("Nirmala UI", 10)          # Gujarati mate Windows font
FONT_B = ("Nirmala UI", 10, "bold")
FONT_BIG = ("Nirmala UI", 13, "bold")

# ---- Theme colors (clean WHITE / light trading dashboard look) ----
BG = "#f1f4f9"
BAR = "#ffffff"
CARD = "#ffffff"
CARD2 = "#eef2f7"
BORDER = "#d8dee8"
TEXT = "#1b2430"
MUTED = "#6b7788"
ACCENT = "#2962ff"
GREEN = "#089981"
RED = "#f23645"
STRIPE = "#f6f8fc"
BTN_OFF = "#e3e8f0"      # inactive button background
BTN_TXT = "#1b2430"      # inactive button text
ALERT_COL = "#ff9800"    # chart par alert line no rang


# ━━━━━━━━━━━━━━━━━━━━━━━━━━━━
# OANDA v20 API - bahar ni library nathi joti, fakt urllib
# Practice token hoy to api-fxpractice, live token hoy to api-fxtrade - aapoaap shodhe chhe
# ━━━━━━━━━━━━━━━━━━━━━━━━━━━━
OA_PRACTICE = "https://api-fxpractice.oanda.com"
OA_LIVE = "https://api-fxtrade.oanda.com"
TD_KEY_FILE = os.path.join(os.path.dirname(os.path.abspath(__file__)), "oanda_key.txt")
TD_USAGE_FILE = os.path.join(os.path.dirname(os.path.abspath(__file__)), "oanda_usage.json")
TD_DAILY_LIMIT = 1000000   # OANDA ma daily credit limit nathi (fakt count batavva mate)
TD_PRICE_TTL = 2           # live price darek 2 sec e navi request
# interval -> (OANDA granularity, ek candle na minute, cache ketla sec chale)
TD_GRAN = {"1m": ("M1", 1, 5), "5m": ("M5", 5, 10), "15m": ("M15", 15, 15), "1h": ("H1", 60, 20)}
# juna Yahoo / Twelve Data symbol aave to pan XAU/USD j vapray
TD_SYMS = {"GC=F": "XAU/USD", "XAUUSD": "XAU/USD", "XAUUSD=X": "XAU/USD", "XAU_USD": "XAU/USD"}

_td_lock = threading.Lock()
_td_cache = {}             # (symbol, granularity, need) -> (samay, DataFrame)
_oa_state = {"host": None, "acc": None, "last": 0.0}
ALIGN_MIN = 0              # 1H candle kyathi shuru: 0 = UTC hour (IST ma :30), 30 = IST hour (:00)


def td_key() -> str:
    """pehla oanda_key.txt file, pachi OANDA_TOKEN environment variable"""
    key = ""
    try:
        with open(TD_KEY_FILE, encoding="utf-8") as f:
            key = f.read().strip()
    except Exception:
        key = ""
    if not key:
        key = os.environ.get("OANDA_TOKEN", "").strip()
    key = key.strip().strip("'\"")
    if not key:
        raise RuntimeError("OANDA token nathi malyo: Settings ma API Token bharine Save karo")
    return key


def td_save_key(key: str):
    """Settings ma thi token file ma save kare (navo token hoy to host/account fari shodhay)"""
    with open(TD_KEY_FILE, "w", encoding="utf-8") as f:
        f.write(key.strip())
    _oa_state["host"] = None
    _oa_state["acc"] = None


def td_usage() -> int:
    """aaje (UTC divas) ketli request mokli"""
    day = datetime.utcnow().strftime("%Y-%m-%d")
    try:
        with open(TD_USAGE_FILE, encoding="utf-8") as f:
            d = json.load(f)
        return int(d["used"]) if d.get("day") == day else 0
    except Exception:
        return 0


def td_count():
    day = datetime.utcnow().strftime("%Y-%m-%d")
    try:
        with open(TD_USAGE_FILE, "w", encoding="utf-8") as f:
            json.dump({"day": day, "used": td_usage() + 1}, f)
    except Exception:
        pass


def _oa_request(host: str, path: str, params: dict, token: str) -> dict:
    url = f"{host}{path}"
    if params:
        url += "?" + urllib.parse.urlencode(params, safe=",")
    req = urllib.request.Request(url, headers={"Authorization": f"Bearer {token}",
                                               "Accept-Datetime-Format": "RFC3339"})
    with urllib.request.urlopen(req, timeout=20) as r:
        return json.loads(r.read().decode("utf-8"))


def td_get(path: str, params: dict = None) -> dict:
    """ek OANDA request: practice/live aapoaap shodhe, error spasht Gujarati ma aape"""
    token = td_key()
    hints = {400: "Request ખોટી છે (symbol XAU_USD joiye)", 401: "Token ખોટો છે (ke expire / revoke thayo)",
             403: "Aa token ne permission nathi", 404: "Symbol ke account malyo nahi",
             429: "Request limit puri, thodi var rah"}
    with _td_lock:
        wait = 0.12 - (time.time() - _oa_state["last"])
        if wait > 0:
            time.sleep(wait)
        _oa_state["last"] = time.time()
        td_count()
        hosts = [_oa_state["host"]] if _oa_state["host"] else [OA_PRACTICE, OA_LIVE]
        for h in hosts:
            try:
                data = _oa_request(h, path, params or {}, token)
                _oa_state["host"] = h
                return data
            except urllib.error.HTTPError as e:
                try:
                    body = json.loads(e.read().decode("utf-8", "ignore"))
                except Exception:
                    body = {}
                msg = body.get("errorMessage", "") if isinstance(body, dict) else ""
                if e.code in (401, 403) and h != hosts[-1]:
                    continue                      # practice ma na chalyo to live try karo
                raise RuntimeError(f"OANDA ભૂલ {e.code}: {hints.get(e.code, '')} {msg}".strip()) from None
            except urllib.error.URLError as e:
                raise RuntimeError(f"OANDA sathe connect na thayu (internet check karo): {e.reason}") from None
        raise RuntimeError("OANDA ભૂલ: token practice ke live koi ma chalyo nahi")


def oa_account() -> str:
    """pehlo account ID aapoaap lave (live price endpoint ne account ID joiye)"""
    if _oa_state["acc"]:
        return _oa_state["acc"]
    d = td_get("/v3/accounts")
    accs = d.get("accounts") or []
    if not accs:
        raise RuntimeError("OANDA account malyo nahi")
    _oa_state["acc"] = accs[0]["id"]
    return _oa_state["acc"]


def td_download(symbol, period="7d", interval="1h", progress=False, auto_adjust=False, _raw=False):
    """yf.download jevu j: Open/High/Low/Close DataFrame (UTC time index) return kare.
    Chalti (forming) candle pan aave chhe. Cache: same candle ma fari request jati nathi."""
    sym = str(symbol).strip().upper()
    sym = TD_SYMS.get(sym, sym.replace("_", "/"))
    inst = sym.replace("/", "_")                    # OANDA: XAU_USD
    now = time.time()

    if period == "1d":                              # fakt live price (nanu request)
        ck = (sym, "price")
        hit = _td_cache.get(ck)
        if hit and now - hit[0] < TD_PRICE_TTL:
            return hit[1].copy()
        try:
            d = td_get(f"/v3/accounts/{oa_account()}/pricing", {"instruments": inst})
            pr = d["prices"][0]
            p = (float(pr["bids"][0]["price"]) + float(pr["asks"][0]["price"])) / 2.0
        except Exception:                           # bajar bandh / pricing na malyu: chhellu 5-sec candle
            d = td_get(f"/v3/instruments/{inst}/candles", {"count": 1, "granularity": "S5", "price": "M"})
            p = float(d["candles"][-1]["mid"]["c"])
        df = pd.DataFrame([[p, p, p, p]], columns=["Open", "High", "Low", "Close"],
                          index=pd.to_datetime([datetime.utcfromtimestamp(now)], utc=True))
        _td_cache[ck] = (now, df)
        return df.copy()

    gran, minutes, ttl = TD_GRAN[interval]
    days = int(period[:-2]) * 30 if period.endswith("mo") else int(period[:-1])
    # 1H / 15m candle 5m data mathi pote banavo (ALIGN_MIN pramane IST :00 ke :30 shuru)
    if interval in ("1h", "15m") and not _raw:
        raw = td_download(sym, period="7d", interval="5m")
        if raw is None or raw.empty:
            return pd.DataFrame()
        rule = "60min" if interval == "1h" else "15min"
        off = f"{ALIGN_MIN}min" if interval == "1h" else "0min"
        recent = raw.resample(rule, offset=off, label="left", closed="left").agg(
            {"Open": "first", "High": "max", "Low": "min", "Close": "last"}).dropna()
        if days <= 7 or recent.empty or (interval == "1h" and ALIGN_MIN != 0):
            return recent
        old = td_download(sym, period=period, interval=interval, _raw=True)   # lamba history mate
        if old is None or old.empty:
            return recent
        return pd.concat([old[old.index < recent.index[0]], recent])
    need = min(5000, int(days * 1440 / minutes * 5 / 7) + 5)    # OANDA ek request ma max 5000 candle
    ck = (sym, gran, need)
    hit = _td_cache.get(ck)
    iv = minutes * 60
    if hit and now - hit[0] < ttl and int(hit[0] // iv) == int(now // iv):   # navi candle bani to navo data
        return hit[1].copy()
    data = td_get(f"/v3/instruments/{inst}/candles", {"count": need, "granularity": gran, "price": "M"})
    idx, rows = [], []
    for c in data.get("candles") or []:
        m = c.get("mid")
        if not m:
            continue
        idx.append(c["time"][:19])
        rows.append([float(m["o"]), float(m["h"]), float(m["l"]), float(m["c"])])
    if not rows:
        return pd.DataFrame()
    df = pd.DataFrame(rows, columns=["Open", "High", "Low", "Close"],
                      index=pd.to_datetime(idx).tz_localize("UTC")).sort_index()
    _td_cache[ck] = (now, df)
    return df.copy()


# ━━━━━━━━━━━━━━━━━━━━━━━━━━━━
# DATA + CRT LOGIC
# ━━━━━━━━━━━━━━━━━━━━━━━━━━━━
def fetch_closed_candles(symbol: str, tf: str = "1H") -> pd.DataFrame:
    """OANDA ne request mokline 1H/15m/5m candle lave, fakt close thayeli candle rakhe"""
    interval, delta = TF_BOX[tf]
    df = td_download(symbol, period="7d", interval=interval, progress=False, auto_adjust=False)
    if df is None or df.empty:
        return pd.DataFrame()
    if isinstance(df.columns, pd.MultiIndex):
        df.columns = df.columns.get_level_values(0)
    df = df[["Open", "High", "Low", "Close"]].dropna()
    if df.index.tz is None:
        df.index = df.index.tz_localize("UTC")
    df.index = df.index.tz_convert(TZ)
    now = datetime.now(TZ)
    return df[df.index + delta + BUFFER <= now]


def in_window(ts, cfg) -> bool:
    if not cfg["use_window"]:
        return True
    cur = ts.hour * 60 + ts.minute
    s = cfg["start_h"] * 60 + cfg["start_m"]
    e = cfg["end_h"] * 60 + cfg["end_m"]
    if s <= e:
        return s <= cur < e
    return cur >= s or cur < e


def detect_crt(c1, c2, c1_time, cfg):
    o1, h1, l1, cl1 = c1["Open"], c1["High"], c1["Low"], c1["Close"]
    h2, l2 = c2["High"], c2["Low"]

    bull_sweep = l1 < l2 and cl1 > l2 and (not cfg["strict"] or cl1 < h2)
    bear_sweep = h1 > h2 and cl1 < h2 and (not cfg["strict"] or cl1 > l2)
    outside = (
        cfg["ignore_outside"] and h1 > h2 and l1 < l2
        and not (cfg["allow_outside_close"] and (cl1 > h2 or cl1 < l2))
    )
    bull = bull_sweep and (not bear_sweep or cl1 >= o1) and not outside
    bear = bear_sweep and (not bull_sweep or cl1 < o1) and not outside

    if not in_window(c1_time, cfg):
        return None
    if bull and cfg["show_bull"]:
        return "bull"
    if bear and cfg["show_bear"]:
        return "bear"
    return None


def find_boxes(df: pd.DataFrame, cfg: dict) -> list:
    """badhi candle par CRT shodhe (junu pan, aaj nu count barabar aave e mate)"""
    boxes = []
    for i in range(1, len(df)):
        c1, c2 = df.iloc[i], df.iloc[i - 1]
        t1, t2 = df.index[i], df.index[i - 1]
        kind = detect_crt(c1, c2, t1, cfg)
        if kind is None:
            continue
        if cfg["box_source"] == "CRT Candle":
            bh, bl, bstart = c1["High"], c1["Low"], t1
        else:
            bh, bl, bstart = c2["High"], c2["Low"], t2
        boxes.append({
            "key": t1.isoformat(),
            "kind": kind,
            "time": t1,
            "high": float(bh),
            "low": float(bl),
            "mid": float((bh + bl) / 2),
            "bstart": bstart,
            "bend": bstart + TF_BOX[cfg["tf"]][1] * (1 + cfg["extend"]),
        })
    return boxes


# ━━━━━━━━━━━━━━━━━━━━━━━━━━━━
# APP
# ━━━━━━━━━━━━━━━━━━━━━━━━━━━━
def tg_box_text(self, b) -> str:
    total = sum(1 for x in self.boxes
                if x["time"].date() == b["time"].date() and x["time"] <= b["time"])
    is_bull = b["kind"] == "bull"
    name = "CRT Bull 🟢" if is_bull else "CRT Bear 🔴"
    if is_bull:
        meaning = ("CRT કેન્ડલે પાછલી કેન્ડલનો <b>Low sweep</b> કર્યો અને પછી તેની ઉપર close થઈ. "
                   "એટલે નીચેની liquidity લેવાઈ ગઈ અને ભાવ ઉપર તરફ (Bullish) પાછો ફર્યો.")
    else:
        meaning = ("CRT કેન્ડલે પાછલી કેન્ડલનો <b>High sweep</b> કર્યો અને પછી તેની નીચે close થઈ. "
                   "એટલે ઉપરની liquidity લેવાઈ ગઈ અને ભાવ નીચે તરફ (Bearish) પાછો ફર્યો.")
    return (
        f"<b>{name}</b> | {self.s_symbol.get()} | {self.s_tfbox.get()}\n"
        f"CRT કેન્ડલ: {b['time']:%d-%b %H:%M} IST\n"
        f"<i>{meaning}</i>\n\n"
        f"📈 Box High: <b>{b['high']:.2f}</b>\n"
        f"   ↳ Box નો સૌથી ઊંચો ભાવ (ઉપરની સીમા / resistance)\n\n"
        f"📉 Box Low: <b>{b['low']:.2f}</b>\n"
        f"   ↳ Box નો સૌથી નીચો ભાવ (નીચેની સીમા / support)\n\n"
        f"➗ Mid (50%): <b>{b['mid']:.2f}</b>\n"
        f"   ↳ High અને Low ની બરાબર વચ્ચેનો ભાવ (equilibrium)\n\n"
        f"🕒 Box સમય: {b['bstart']:%H:%M} → {b['bend']:%H:%M}\n"
        f"   ↳ આટલા સમય સુધી Box ચાર્ટ પર માન્ય ગણાય\n\n"
        f"આજનો box નંબર: <b>{total}</b>\n"
        f"ℹ️ આ rule-આધારિત signal છે, નાણાકીય સલાહ નથી."
    )

# ━━━━ GitHub Actions runner (screen vagar) ━━━━
TFS = [t.strip() for t in os.environ.get("TFS", "5m").split(",") if t.strip()]
STATE = "sent.json"
BUFFER = timedelta(minutes=2)     # candle બંધ થયા પછી 2 મિનિટ રાહ
MAX_AGE = timedelta(minutes=30)   # candle બંધ થયાને 30 મિનિટથી જૂનો box નહીં મોકલવો
CFG = {"symbol": "XAU/USD", "show_bull": True, "show_bear": True, "strict": False,
       "ignore_outside": True, "allow_outside_close": True, "use_window": False,
       "start_h": 18, "start_m": 0, "end_h": 8, "end_m": 0,
       "box_source": "Range Candle (previous)", "extend": 1}


class _Val:
    def __init__(self, v): self.v = v
    def get(self): return self.v


class _Msg:
    def __init__(self, tf, boxes):
        self.s_symbol, self.s_tfbox, self.boxes = _Val(CFG["symbol"]), _Val(tf), boxes


def send(text):
    data = urllib.parse.urlencode({"chat_id": os.environ["TG_CHAT"], "text": text,
                                   "parse_mode": "HTML"}).encode()
    url = f"https://api.telegram.org/bot{os.environ['TG_TOKEN']}/sendMessage"
    with urllib.request.urlopen(url, data=data, timeout=15):
        pass


def main():
    if os.environ.get("TEST") == "true":
        send("✅ CRT Scanner: GitHub Actions thi Telegram connection barabar che")
    try:
        with open(STATE) as f:
            sent = json.load(f)
    except (OSError, ValueError):
        sent = []
    for tf in TFS:
        delta = TF_BOX[tf][1]
        df = fetch_closed_candles(CFG["symbol"], tf)
        if df.empty:
            print(tf, "data khali")
            continue
        boxes = find_boxes(df, dict(CFG, tf=tf))
        now = datetime.now(TZ)
        for b in boxes:
            key = f"{tf}|{b['key']}"
            # છેલ્લી 30 મિનિટમાં બંધ થયેલી, હજી ન મોકલેલી candle જ
            if key in sent or now - (b["time"] + delta) > MAX_AGE:
                continue
            send(tg_box_text(_Msg(tf, boxes), b))
            sent.append(key)
            with open(STATE, "w") as f:
                json.dump(sent[-500:], f)
            time.sleep(1.2)
        print(tf, "check thayu, candle:", len(df))
    with open(STATE, "w") as f:
        json.dump(sent[-500:], f)


if __name__ == "__main__":
    main()
