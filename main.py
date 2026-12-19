"""
================================================================================
Market Predator — Cloud Bridge (Render / FastAPI)
================================================================================
"""

import os
import uuid
import time
import asyncio
from datetime import datetime, timezone
from typing import Optional, List, Dict, Any
from collections import defaultdict

import requests
from fastapi import FastAPI, Request, HTTPException, Depends, status
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse
from pydantic import BaseModel, Field, field_validator
import uvicorn

# ==============================================================================
# CONFIG
# ==============================================================================
APP_VERSION = "2.5.4"
BRIDGE_API_KEY = os.environ.get("BRIDGE_API_KEY", "")

app = FastAPI(title="Market Predator Cloud Bridge", version=APP_VERSION)

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

# ==============================================================================
# PYDANTIC MODELS
# ==============================================================================
class ChartConfig(BaseModel):
    symbol: str = Field(default="XAUUSD", max_length=20)
    timeframe: str = Field(default="M5", pattern=r"^(M1|M5|M15|M30|H1|H4|D1)$")
    accountId: str = Field(default="MASTER", max_length=64)

class ChartUpdate(BaseModel):
    symbol: Optional[str] = None
    timeframe: Optional[str] = None
    accountId: Optional[str] = None
    candles: List[Dict[str, Any]] = Field(default_factory=list)
    visuals: Optional[Dict[str, Any]] = None

class HistoryRequest(BaseModel):
    symbol: str
    timeframe: str
    end_time: float

class HistoryResponse(BaseModel):
    symbol: str
    timeframe: str
    candles: List[Dict[str, Any]] = Field(default_factory=list)

class ExecuteTrade(BaseModel):
    action: str = Field(pattern=r"^(BUY|SELL)$")
    symbol: str = Field(default="XAUUSD")
    lots: float = Field(default=0.01, gt=0, le=100)
    accountId: str = Field(default="MASTER")

class AlertCreate(BaseModel):
    id: Optional[str] = None
    clientRef: Optional[str] = None
    alertType: Optional[str] = "price"
    symbol: str
    price: float = 0.0
    condition: str = Field(default="above", pattern=r"^(above|below|crosses)$")
    note: str = Field(default="", max_length=500)
    timeframe: Optional[str] = None
    direction: Optional[str] = None
    minSeriesLength: Optional[int] = None
    startTime: Optional[str] = None
    endTime: Optional[str] = None
    tzOffsetMinutes: Optional[int] = None
    brokerOffsetMs: Optional[int] = None
    oneShot: Optional[bool] = None
    lastTriggeredCandleTs: Optional[int] = None
    lastTriggeredAt: Optional[str] = None
    createdAt: Optional[str] = None

class FillEcho(BaseModel):
    alert_id: str = ""
    clientRef: str = ""
    ticket: int = 0
    deal: int = 0
    position_id: int = 0
    symbol: str
    side: str = Field(pattern=r"^(buy|sell)$")
    volume: float
    price: float
    filled_at: str
    status: str = Field(pattern=r"^(filled|partial|rejected)$")
    retcode: int = 0

class WebhookPayload(BaseModel):
    accountId: str
    brokerName: Optional[str] = None
    balance: Optional[float] = None
    equity: Optional[float] = None
    floatingPL: Optional[float] = None
    copierMode: Optional[str] = "STANDALONE"
    isLive: Optional[bool] = True
    bid: Optional[float] = None
    ask: Optional[float] = None
    positions: List[Dict[str, Any]] = Field(default_factory=list)
    lastMessage: Optional[str] = ""
    lastMessageAt: Optional[float] = 0.0
    serverRequestsToday: Optional[int] = None
    serverRequestsLimit: Optional[int] = None
    serverRequestsRejectedToday: Optional[int] = None
    serverRequestsPerMin: Optional[int] = None
    serverRequestsBlocked: Optional[bool] = None
    serverRequestDate: Optional[str] = None

# ==============================================================================
# IN-MEMORY STATE
# ==============================================================================
_state_lock = asyncio.Lock()

LIVE_DATA: Dict[str, Any] = {"accounts": {}, "timestamp": ""}
VPS_LAST_SEEN: str = ""

CHART_CONFIG: Dict[str, Any] = {"symbol": "XAUUSD", "timeframe": "M5", "accountId": "MASTER"}

CHART_DATA: Dict[str, Any] = {
    "symbol": "", "timeframe": "", "accountId": "",
    "candles": [], "visuals": {}, "updated_at": "",
}

NTFY_URL = os.environ.get("NTFY_URL", "https://ntfy.sh/market-predator-alerts")

ACTIVE_ALERTS: List[Dict[str, Any]] = []
FIRED_ALERTS: List[Dict[str, Any]] = []
PENDING_COMMANDS: List[Dict[str, Any]] = []
PENDING_HISTORY: Optional[Dict[str, Any]] = None
HISTORY_RESPONSE: List[Dict[str, Any]] = []
HISTORY_EXHAUSTED: bool = False
HISTORY_META: Dict[str, str] = {"symbol": "", "timeframe": ""}

FILL_ECHOES: List[Dict[str, Any]] = []

# Stores the dynamic symbol list from the VPS
AVAILABLE_SYMBOLS: List[str] = ["XAUUSD", "BTCUSD", "EURUSD"]

FUNDAMENTAL_STATE: Dict[str, Any] = {
    "config": {
        "enabled": True,
        "blackoutEnabled": True,
        "showChartMarkers": True,
        "showCountdown": True,
        "postNewsMonitoringEnabled": True,
        "blackoutMinutesBefore": 10,
        "blackoutMinutesAfter": 10,
        "blockHighImpact": True,
        "blockMediumImpact": True,
        "blockLowImpact": False,
        "postNewsMonitorMinutes": 30,
        "localTimezone": "UTC",
        "utcOffsetMinutes": 0,
    },
    "mt5_events": [],
    "manual_events": [],
    "calendar_status": "UNKNOWN",
    "calendar_message": "",
    "last_sync_utc": "",
    "post_news": {},
    "lock_status": {"isBlocked": False, "reason": ""},
    "preferences": {
        "pairs": [],
        "currencies": [],
        "impacts": ["HIGH", "MEDIUM"],
        "source": "ALL",
        "timeScope": "UPCOMING",
        "searchQuery": "",
    },
}

WAKE_EA_TIMEOUT: float = 0.0

# ==============================================================================
# RATE LIMITING & AUTH
# ==============================================================================
_rate_buckets: Dict[str, List[float]] = defaultdict(list)
RATE_LIMIT_WINDOW = 1.0
RATE_LIMIT_MAX = 10
RATE_LIMIT_MAX_BRIDGE = 60

async def rate_limit(request: Request, max_requests: int = RATE_LIMIT_MAX):
    ip = request.client.host if request.client else "unknown"
    now = time.monotonic()
    bucket = _rate_buckets[ip]
    while bucket and bucket[0] < now - RATE_LIMIT_WINDOW:
        bucket.pop(0)
    if len(bucket) >= max_requests:
        raise HTTPException(status_code=429, detail="Rate limit exceeded")
    bucket.append(now)

async def bridge_auth(request: Request):
    if not BRIDGE_API_KEY:
        return
    key = request.headers.get("X-Bridge-Key", "")
    if key != BRIDGE_API_KEY:
        raise HTTPException(status_code=401, detail="Invalid bridge key")

# ==============================================================================
# TIMEFRAME HELPERS
# ==============================================================================
TF_SECONDS = {
    "M1": 60, "M5": 300, "M15": 900, "M30": 1800,
    "H1": 3600, "H4": 14400, "D1": 86400,
}

def _infer_timeframe_from_candles(candles: List[Dict[str, Any]]) -> Optional[str]:
    if len(candles) < 2:
        return None
    tail = candles[-10:]
    gaps = []
    for i in range(len(tail) - 1):
        t1, t2 = tail[i].get("time"), tail[i + 1].get("time")
        if isinstance(t1, (int, float)) and isinstance(t2, (int, float)) and t2 > t1:
            gaps.append(t2 - t1)
    if not gaps:
        return None
    gaps.sort()
    median = gaps[len(gaps) // 2]
    
    best_tf = None
    best_diff = float('inf')
    for tf, secs in TF_SECONDS.items():
        diff = abs(median - secs)
        if diff < best_diff:
            best_diff = diff
            best_tf = tf
            
    if best_tf and best_diff <= TF_SECONDS[best_tf] * 0.1:
        return best_tf
    return None

def _is_247_symbol(symbol: str) -> bool:
    s = (symbol or "").upper()
    return any(k in s for k in ("BTC", "ETH", "SOL", "XRP", "LTC", "DOGE", "BNB", "ADA", "AVAX", "VOLATILITY", "CRASH", "BOOM", "STEP", "JUMP", "RANGE", "DEX", "V10", "V25", "V50", "V75", "V100"))

def _has_abnormal_recent_gap(candles: list, tf: str, symbol: str = "") -> bool:
    if not candles or len(candles) < 2:
        return False
    tf_sec = TF_SECONDS.get(tf, 300)
    is_247 = _is_247_symbol(symbol)
    start_idx = max(1, len(candles) - 60)
    max_weekday_gap = 4.5 * 86400 if tf == "D1" else (7.5 * 3600 if tf_sec >= 14400 else max(tf_sec * 2.5, 9000))
    for i in range(start_idx, len(candles)):
        prev_t = candles[i - 1].get("time")
        curr_t = candles[i].get("time")
        if not isinstance(prev_t, (int, float)) or not isinstance(curr_t, (int, float)):
            continue
        gap = curr_t - prev_t
        if gap <= 0:
            return True
        if tf == "D1":
            if gap > max_weekday_gap:
                return True
        elif gap >= max_weekday_gap and (is_247 or gap < 36 * 3600):
            return True
    return False

# ==============================================================================
# SYMBOLS ENDPOINT
# ==============================================================================
@app.post("/api/symbols")
async def post_symbols(payload: dict, _: None = Depends(bridge_auth)):
    global AVAILABLE_SYMBOLS
    async with _state_lock:
        symbols = payload.get("symbols", [])
        if isinstance(symbols, list) and len(symbols) > 0:
            AVAILABLE_SYMBOLS = sorted(symbols)
    return {"status": "ok", "count": len(AVAILABLE_SYMBOLS)}

@app.get("/api/symbols")
async def get_symbols(_: None = Depends(rate_limit)):
    return {"symbols": AVAILABLE_SYMBOLS}

# ==============================================================================
# CHART ENDPOINTS
# ==============================================================================
@app.get("/api/chart/config")
async def get_chart_config(_: None = Depends(rate_limit)):
    cached = CHART_DATA.get("candles", [])
    has_gap = _has_abnormal_recent_gap(cached, CHART_CONFIG.get("timeframe", "M5"), CHART_CONFIG.get("symbol", ""))
    return {**CHART_CONFIG, "cache_size": 0 if has_gap else len(cached)}

@app.get("/api/chart_config", include_in_schema=False)
async def get_chart_config_legacy(_: None = Depends(rate_limit)):
    return await get_chart_config()

@app.put("/api/chart/config")
async def put_chart_config(cfg: ChartConfig, _: None = Depends(rate_limit)):
    async with _state_lock:
        config_changed = (
            CHART_CONFIG["symbol"] != cfg.symbol.upper()
            or CHART_CONFIG["timeframe"] != cfg.timeframe
            or CHART_CONFIG["accountId"] != cfg.accountId
        )
        if config_changed or (cfg.cache_size == 0 and len(CHART_DATA.get("candles", [])) < 50):
            CHART_DATA["candles"] = []
            CHART_DATA["visuals"] = {}
            CHART_DATA["accountId"] = ""

        CHART_CONFIG.update(cfg.model_dump())
    return {"status": "ok", "config": CHART_CONFIG}

@app.post("/api/set_chart_config", include_in_schema=False)
async def set_chart_config_legacy(cfg: ChartConfig, _: None = Depends(rate_limit)):
    return await put_chart_config(cfg)

@app.patch("/api/chart/config")
async def patch_chart_config(update: ChartUpdate, _: None = Depends(rate_limit)):
    async with _state_lock:
        push_symbol = (update.symbol or CHART_CONFIG["symbol"]).upper()
        push_tf = update.timeframe or CHART_CONFIG["timeframe"]
        push_acc = update.accountId or CHART_CONFIG["accountId"]

        if update.candles:
            if push_symbol != CHART_CONFIG["symbol"].upper() or push_tf != CHART_CONFIG["timeframe"]:
                return {"status": "ignored", "reason": "config_mismatch"}

            inferred = _infer_timeframe_from_candles(update.candles)
            if inferred and inferred != push_tf:
                return {"status": "ignored", "reason": "timeframe_mismatch"}

            if CHART_DATA.get("symbol") != push_symbol or CHART_DATA.get("timeframe") != push_tf:
                CHART_DATA["symbol"] = push_symbol
                CHART_DATA["timeframe"] = push_tf
                CHART_DATA["accountId"] = push_acc
                CHART_DATA["candles"] = []
                CHART_DATA["visuals"] = {}

            if not CHART_DATA["candles"]:
                if len(update.candles) < 5:
                    return {"status": "ignored", "reason": "awaiting_full_batch"}
                CHART_DATA["candles"] = sorted(update.candles, key=lambda c: c.get("time", 0))
            elif len(update.candles) >= 50 and _has_abnormal_recent_gap(CHART_DATA["candles"], push_tf, push_symbol) and not _has_abnormal_recent_gap(sorted(update.candles, key=lambda c: c.get("time", 0)), push_tf, push_symbol):
                CHART_DATA["candles"] = sorted(update.candles, key=lambda c: c.get("time", 0))
            else:
                last_time = CHART_DATA["candles"][-1].get("time", 0)
                for c in update.candles:
                    t = c.get("time")
                    if t is None: continue
                    if t == last_time:
                        CHART_DATA["candles"][-1] = c
                    elif t > last_time:
                        CHART_DATA["candles"].append(c)
                        last_time = t
                    else:
                        for i in range(len(CHART_DATA["candles"]) - 1, max(-1, len(CHART_DATA["candles"]) - 21), -1):
                            if CHART_DATA["candles"][i].get("time") == t:
                                CHART_DATA["candles"][i] = c
                                break

        if update.visuals is not None:
            CHART_DATA["visuals"] = update.visuals
        CHART_DATA["updated_at"] = datetime.now(timezone.utc).isoformat()
    return {"status": "ok"}

@app.post("/api/update_chart", include_in_schema=False)
async def update_chart_legacy(update: ChartUpdate, _: None = Depends(rate_limit)):
    return await patch_chart_config(update)

def _build_chart_data_response(symbol: str, timeframe: str, accountId: str) -> Dict[str, Any]:
    stored_symbol = CHART_DATA.get("symbol") or ""
    stored_tf = CHART_DATA.get("timeframe") or ""
    matches = (stored_symbol == symbol.upper()) and (stored_tf == timeframe)

    return {
        "status": "ok",
        "symbol": stored_symbol or symbol.upper(),
        "timeframe": stored_tf or timeframe,
        "accountId": CHART_DATA.get("accountId") or accountId,
        "requested_symbol": symbol.upper(),
        "requested_timeframe": timeframe,
        "matches": matches,
        "candles": CHART_DATA.get("candles", []) if matches else [],
        "visuals": CHART_DATA.get("visuals", {}) if matches else {},
        "online": bool(CHART_DATA.get("candles")) and matches,
    }

@app.get("/api/chart/data")
async def get_chart_data(symbol: str = "XAUUSD", timeframe: str = "M5", accountId: str = "MASTER", _: None = Depends(rate_limit)):
    return _build_chart_data_response(symbol, timeframe, accountId)

@app.get("/api/chart_data", include_in_schema=False)
async def get_chart_data_legacy(symbol: str = "XAUUSD", timeframe: str = "M5", accountId: str = "MASTER", _: None = Depends(rate_limit)):
    return _build_chart_data_response(symbol, timeframe, accountId)

# ==============================================================================
# HISTORY
# ==============================================================================
@app.post("/api/request_history")
async def request_history(req: HistoryRequest, _: None = Depends(rate_limit)):
    global PENDING_HISTORY, HISTORY_RESPONSE, HISTORY_EXHAUSTED, HISTORY_META
    async with _state_lock:
        PENDING_HISTORY = req.model_dump()
        HISTORY_RESPONSE = []
        HISTORY_EXHAUSTED = False
        HISTORY_META = {"symbol": req.symbol.upper(), "timeframe": req.timeframe}
    return {"status": "requested"}

@app.get("/api/pending_history")
async def get_pending_history(_: None = Depends(bridge_auth)):
    global PENDING_HISTORY
    req = PENDING_HISTORY
    PENDING_HISTORY = None
    return {"request": req}

@app.post("/api/history_response")
async def post_history_response(resp: HistoryResponse, _: None = Depends(bridge_auth)):
    global HISTORY_RESPONSE, HISTORY_EXHAUSTED, HISTORY_META
    async with _state_lock:
        HISTORY_RESPONSE = resp.candles
        HISTORY_META = {"symbol": resp.symbol.upper(), "timeframe": resp.timeframe}
        HISTORY_EXHAUSTED = len(resp.candles) == 0
    return {"status": "ok"}

@app.get("/api/history_response")
async def get_history_response(symbol: Optional[str] = None, timeframe: Optional[str] = None, _: None = Depends(rate_limit)):
    global HISTORY_RESPONSE, HISTORY_EXHAUSTED
    async with _state_lock:
        if symbol and HISTORY_META["symbol"] and HISTORY_META["symbol"] != symbol.upper():
            return JSONResponse(status_code=202, content={"status": "pending", "reason": "symbol_mismatch"})
        if timeframe and HISTORY_META["timeframe"] and HISTORY_META["timeframe"] != timeframe:
            return JSONResponse(status_code=202, content={"status": "pending", "reason": "timeframe_mismatch"})

        if HISTORY_EXHAUSTED:
            return JSONResponse(status_code=200, content={"status": "exhausted", "candles": [], **HISTORY_META})
        if not HISTORY_RESPONSE:
            return JSONResponse(status_code=202, content={"status": "pending"})

        data = HISTORY_RESPONSE
        meta = dict(HISTORY_META)
        HISTORY_RESPONSE = []
        return {"status": "ok", "candles": data, **meta}

# ==============================================================================
# TELEMETRY / DATA
# ==============================================================================
@app.post("/api/webhook")
async def receive_data(payload: WebhookPayload, _: None = Depends(bridge_auth)):
    global VPS_LAST_SEEN, LIVE_DATA
    acc_id = payload.accountId
    async with _state_lock:
        VPS_LAST_SEEN = datetime.now(timezone.utc).isoformat()
        if acc_id != "heartbeat":
            LIVE_DATA["accounts"][acc_id] = payload.model_dump()
    return {"status": "ok"}

@app.get("/api/data")
async def get_data(_: None = Depends(rate_limit)):
    return {"status": "ok", "vps_last_seen": VPS_LAST_SEEN, **LIVE_DATA}

# ==============================================================================
# TRADING
# ==============================================================================
@app.post("/api/execute_trade")
async def execute_trade(trade: ExecuteTrade, _: None = Depends(rate_limit)):
    global PENDING_COMMANDS
    async with _state_lock:
        trade_cmd = {
            "id": f"trade_{uuid.uuid4().hex[:8]}",
            **trade.model_dump(),
            "timestamp": datetime.now(timezone.utc).isoformat(),
        }
        PENDING_COMMANDS.append(trade_cmd)
    return {"status": "queued", "trade": trade_cmd}

@app.get("/api/pending_trade")
async def get_pending_trade(_: None = Depends(bridge_auth)):
    global PENDING_COMMANDS
    async with _state_lock:
        trade = next((c for c in PENDING_COMMANDS if c.get("action") in ("BUY", "SELL")), None)
        if trade:
            PENDING_COMMANDS.remove(trade)
    return {"trade": trade}

# ==============================================================================
# WAKE-UP ENDPOINTS (No Rate Limit)
# ==============================================================================
@app.post("/api/wake_ea")
async def wake_ea():
    global WAKE_EA_TIMEOUT
    async with _state_lock:
        WAKE_EA_TIMEOUT = time.time() + 5.0
    return {"status": "pinged"}

@app.get("/api/check_wake_ea")
async def check_wake_ea():
    global WAKE_EA_TIMEOUT
    async with _state_lock:
        if time.time() < WAKE_EA_TIMEOUT:
            return {"wake": True}
    return {"wake": False}

# ==============================================================================
# ALERTS (FIXED)
# ==============================================================================
def _send_ntfy_alert(title: str, message: str, priority: str = "high", tags: str = "bell,chart_with_upwards_trend") -> bool:
    try:
        safe_title = (title or "Price Alert").encode("ascii", "ignore").decode("ascii").strip() or "Price Alert"
        resp = requests.post(
            NTFY_URL,
            data=message.encode("utf-8"),
            headers={"Title": safe_title, "Priority": priority, "Tags": tags},
            timeout=5,
        )
        return resp.status_code < 400
    except Exception:
        return False

@app.post("/api/alerts")
async def create_alert(alert: AlertCreate, _: None = Depends(rate_limit)):
    global ACTIVE_ALERTS
    async with _state_lock:
        c_ref = alert.clientRef or alert.id
        a_type = (alert.alertType or "price").strip().lower()
        new_alert: Dict[str, Any] = {
            "id": str(alert.id or c_ref or uuid.uuid4()),
            "clientRef": c_ref,
            "alertType": a_type,
            "symbol": alert.symbol.upper(),
            "price": float(alert.price or 0),
            "condition": alert.condition,
            "note": alert.note,
            "created_at": alert.createdAt or datetime.now(timezone.utc).isoformat(),
        }
        if a_type == "candle_reversal":
            new_alert.update({
                "timeframe": (alert.timeframe or "M5").upper(),
                "direction": alert.direction or "bullish",
                "minSeriesLength": max(2, int(alert.minSeriesLength or 2)),
                "startTime": alert.startTime or "14:00",
                "endTime": alert.endTime or "18:00",
                "tzOffsetMinutes": int(alert.tzOffsetMinutes or 0),
                "oneShot": bool(alert.oneShot),
            })
            if alert.brokerOffsetMs is not None:
                new_alert["brokerOffsetMs"] = int(alert.brokerOffsetMs)
            if alert.lastTriggeredCandleTs is not None:
                new_alert["lastTriggeredCandleTs"] = int(alert.lastTriggeredCandleTs)
            if alert.lastTriggeredAt is not None:
                new_alert["lastTriggeredAt"] = alert.lastTriggeredAt
        ACTIVE_ALERTS = [
            a for a in ACTIVE_ALERTS
            if (not c_ref or (a.get("clientRef") != c_ref and a.get("id") != c_ref))
            and a.get("id") != new_alert["id"]
        ]
        ACTIVE_ALERTS.append(new_alert)
    return {"status": "ok", "alert": new_alert}

@app.get("/api/alerts")
async def get_alerts(_: None = Depends(rate_limit)):
    return {"alerts": ACTIVE_ALERTS}

@app.post("/api/alerts/notify")
async def notify_alert(request: Request, _: None = Depends(rate_limit)):
    data = await request.json()
    sym = str(data.get("symbol", "ALERT")).upper()
    price_val = float(data.get("price", 0) or 0)
    cond = str(data.get("condition", "reached")).upper()
    note = str(data.get("note", "") or "").strip()
    is_reversal = "REVERSAL" in cond
    title = f"Candle Alert: {sym}" if is_reversal else f"Price Alert: {sym}"
    msg = (
        f"{note} @ {price_val:.2f}" if (is_reversal and note)
        else f"{sym} crossed {cond} {price_val:.2f}" + (f" ({note})" if note else "")
    )
    tags = "bell,chart_with_downwards_trend" if "BEARISH" in cond or cond == "BELOW" else "bell,chart_with_upwards_trend"
    ok = await asyncio.to_thread(_send_ntfy_alert, title, msg, "high", tags)
    if not ok:
        raise HTTPException(status_code=502, detail="Failed to deliver ntfy alert")
    return {"status": "sent"}

@app.get("/api/alerts/history")
async def get_alerts_history(_: None = Depends(rate_limit)):
    return {"history": FIRED_ALERTS}

@app.post("/api/alerts/fired")
async def record_fired_alert(request: Request, _: None = Depends(rate_limit)):
    global FIRED_ALERTS, ACTIVE_ALERTS
    data = await request.json()
    fired_id = str(data.get("id") or f"fired_{data.get('symbol', 'alert')}_{int(time.time())}")
    orig_id = str(data.get("originalId") or data.get("id") or "")
    a_type = str(data.get("alertType") or "price").lower()
    is_one_shot = bool(data.get("oneShot")) or a_type != "candle_reversal"
    fired_item = {
        "id": fired_id,
        "originalId": orig_id,
        "alertType": a_type,
        "symbol": str(data.get("symbol", "XAUUSD")).upper(),
        "price": float(data.get("price", 0) or 0),
        "condition": str(data.get("condition", "above")).lower(),
        "note": str(data.get("note", "")),
        "firedAt": data.get("firedAt", datetime.now(timezone.utc).isoformat()),
        "reason": str(data.get("reason", "Target price reached")),
    }
    if a_type == "candle_reversal":
        for opt_key in ("timeframe", "direction", "triggeredDirection", "minSeriesLength", "seriesCount", "candleTimestamp", "startTime", "endTime", "tzOffsetMinutes", "oneShot"):
            if data.get(opt_key) is not None:
                fired_item[opt_key] = data.get(opt_key)
    async with _state_lock:
        FIRED_ALERTS = [f for f in FIRED_ALERTS if f.get("id") != fired_id]
        FIRED_ALERTS.insert(0, fired_item)
        FIRED_ALERTS = FIRED_ALERTS[:100]
        if orig_id:
            if is_one_shot:
                ACTIVE_ALERTS = [a for a in ACTIVE_ALERTS if a.get("id") != orig_id and a.get("clientRef") != orig_id]
            elif data.get("candleTimestamp") is not None:
                for a in ACTIVE_ALERTS:
                    if a.get("id") == orig_id or a.get("clientRef") == orig_id:
                        a["lastTriggeredCandleTs"] = int(data.get("candleTimestamp"))
                        a["lastTriggeredAt"] = fired_item["firedAt"]
    return {"status": "ok", "fired": fired_item}

@app.post("/api/alerts/{alert_id}/triggered")
async def mark_alert_triggered(alert_id: str, request: Request, _: None = Depends(rate_limit)):
    data = await request.json()
    candle_ts = data.get("lastTriggeredCandleTs")
    fired_at = data.get("lastTriggeredAt") or datetime.now(timezone.utc).isoformat()
    async with _state_lock:
        for a in ACTIVE_ALERTS:
            if a.get("id") == alert_id or a.get("clientRef") == alert_id:
                if candle_ts is not None:
                    a["lastTriggeredCandleTs"] = int(candle_ts)
                a["lastTriggeredAt"] = fired_at
    return {"status": "ok"}

@app.delete("/api/alerts/{alert_id}")
async def delete_alert(alert_id: str, _: None = Depends(rate_limit)):
    global ACTIVE_ALERTS
    async with _state_lock:
        ACTIVE_ALERTS = [a for a in ACTIVE_ALERTS if a["id"] != alert_id and a.get("clientRef") != alert_id]
    return {"status": "deleted"}

# ==============================================================================
# FILL ECHO
# ==============================================================================
@app.post("/api/fill")
async def fill_echo(fill: FillEcho, _: None = Depends(bridge_auth)):
    global FILL_ECHOES
    async with _state_lock:
        FILL_ECHOES.append(fill.model_dump())
        if len(FILL_ECHOES) > 100:
            FILL_ECHOES = FILL_ECHOES[-100:]
    return {"status": "ok"}

@app.get("/api/fills")
async def get_fills(_: None = Depends(rate_limit)):
    return {"fills": FILL_ECHOES}

# ==============================================================================
# FUNDAMENTAL EVENTS FILTER RELAY
# ==============================================================================
@app.post("/api/fundamental/mt5_events")
async def post_fundamental_mt5_events(request: Request, _: None = Depends(bridge_auth)):
    payload = await request.json()
    async with _state_lock:
        if isinstance(payload.get("events"), list):
            FUNDAMENTAL_STATE["mt5_events"] = payload["events"]
        if "calendar_status" in payload:
            FUNDAMENTAL_STATE["calendar_status"] = payload["calendar_status"]
        if "calendar_message" in payload:
            FUNDAMENTAL_STATE["calendar_message"] = payload["calendar_message"]
        FUNDAMENTAL_STATE["last_sync_utc"] = payload.get("synced_at_utc") or datetime.now(timezone.utc).isoformat()
    return {"status": "ok", "count": len(FUNDAMENTAL_STATE["mt5_events"])}

@app.post("/api/fundamental/manual_events")
async def post_fundamental_manual_events(request: Request, _: None = Depends(rate_limit)):
    payload = await request.json()
    async with _state_lock:
        if isinstance(payload.get("events"), list):
            FUNDAMENTAL_STATE["manual_events"] = payload["events"]
    return {"status": "ok", "count": len(FUNDAMENTAL_STATE["manual_events"])}

@app.post("/api/fundamental/config")
async def post_fundamental_config(request: Request, _: None = Depends(rate_limit)):
    payload = await request.json()
    async with _state_lock:
        if isinstance(payload, dict):
            FUNDAMENTAL_STATE["config"].update(payload)
    return {"status": "ok", "config": FUNDAMENTAL_STATE["config"]}

@app.get("/api/fundamental/config")
async def get_fundamental_config(_: None = Depends(rate_limit)):
    return {"status": "ok", "config": FUNDAMENTAL_STATE["config"]}

@app.post("/api/fundamental/preferences")
async def post_fundamental_preferences(request: Request, _: None = Depends(rate_limit)):
    payload = await request.json()
    async with _state_lock:
        if isinstance(payload, dict):
            FUNDAMENTAL_STATE["preferences"].update(payload)
    return {"status": "ok", "preferences": FUNDAMENTAL_STATE["preferences"]}

@app.get("/api/fundamental/preferences")
async def get_fundamental_preferences(_: None = Depends(rate_limit)):
    return {"status": "ok", "preferences": FUNDAMENTAL_STATE["preferences"]}

@app.post("/api/fundamental/post_news")
async def post_fundamental_post_news(request: Request, _: None = Depends(bridge_auth)):
    payload = await request.json()
    async with _state_lock:
        if isinstance(payload.get("post_news"), dict):
            FUNDAMENTAL_STATE["post_news"] = payload["post_news"]
        if isinstance(payload.get("lock_status"), dict):
            FUNDAMENTAL_STATE["lock_status"] = payload["lock_status"]
    return {"status": "ok"}

@app.get("/api/fundamental/events")
async def get_fundamental_events(_: None = Depends(rate_limit)):
    return {
        "status": "ok",
        "config": FUNDAMENTAL_STATE["config"],
        "preferences": FUNDAMENTAL_STATE["preferences"],
        "mt5_events": FUNDAMENTAL_STATE["mt5_events"],
        "manual_events": FUNDAMENTAL_STATE["manual_events"],
        "calendar_status": FUNDAMENTAL_STATE["calendar_status"],
        "calendar_message": FUNDAMENTAL_STATE["calendar_message"],
        "last_sync_utc": FUNDAMENTAL_STATE["last_sync_utc"],
        "post_news": FUNDAMENTAL_STATE["post_news"],
        "lock_status": FUNDAMENTAL_STATE["lock_status"],
    }

@app.get("/api/fundamental/status")
async def get_fundamental_status(_: None = Depends(rate_limit)):
    return {
        "status": "ok",
        "config": FUNDAMENTAL_STATE["config"],
        "preferences": FUNDAMENTAL_STATE["preferences"],
        "calendar_status": FUNDAMENTAL_STATE["calendar_status"],
        "calendar_message": FUNDAMENTAL_STATE["calendar_message"],
        "last_sync_utc": FUNDAMENTAL_STATE["last_sync_utc"],
        "post_news": FUNDAMENTAL_STATE["post_news"],
        "lock_status": FUNDAMENTAL_STATE["lock_status"],
    }

# ==============================================================================
# HEALTH
# ==============================================================================
@app.get("/ping")
def health_check():
    return {"status": "running", "version": APP_VERSION}

if __name__ == "__main__":
    uvicorn.run("main:app", host="0.0.0.0", port=int(os.environ.get("PORT", 8000)), reload=False)
