"""
Claudio Trading Bot
-------------------
Bot de trading para Binance con:
  - Análisis técnico: RSI, MACD, Bollinger Bands
  - Control por Telegram: /estado /pausar /reanudar /vender /top
  - Auto-reinicio vía watchdog externo

Estrategias:
  1. Caída + Rebote  — caída fuerte con señal de recuperación
  2. Breakout        — rompe resistencia reciente con volumen
  3. Momentum        — tendencia alcista confirmada
  4. Acumulación     — lateralización con volumen creciente
"""

import os, time, json, logging, threading, requests, smtplib, hmac, hashlib
from datetime import datetime
from email.mime.text import MIMEText
from dotenv import load_dotenv
from binance.client import Client
from binance.exceptions import BinanceAPIException

# ── Configuración ─────────────────────────────────────────────────────────────
load_dotenv(dotenv_path=os.path.join(os.path.dirname(__file__), ".env"))

BINANCE_KEY    = os.getenv("BINANCE_API_KEY")
BINANCE_SECRET = os.getenv("BINANCE_API_SECRET")
TG_TOKEN       = os.getenv("TELEGRAM_TOKEN")
TG_CHAT_ID     = os.getenv("TELEGRAM_CHAT_ID")
SMTP_USER      = os.getenv("SMTP_USER")
SMTP_PASS      = os.getenv("SMTP_PASS")
EMAIL_DEST     = os.getenv("EMAIL_DESTINO")
MODO              = os.getenv("MODO", "paper")
OPERACION_PCT     = float(os.getenv("OPERACION_PCT", 0.30))  # 30% por posición (antes 50%)
RIESGO_PCT        = float(os.getenv("RIESGO_PCT", 0.03))
MAX_POSICIONES    = int(os.getenv("MAX_POSICIONES", 2))
SCORE_MINIMO      = float(os.getenv("SCORE_MINIMO", 100))
COOLDOWN_SEGUNDOS    = int(os.getenv("COOLDOWN_HORAS", 4)) * 3600
PERDIDAS_MAX         = int(os.getenv("PERDIDAS_MAX", 3))
TRAILING_TRIGGER_PCT = float(os.getenv("TRAILING_TRIGGER_PCT", 3.0))  # activa trailing tras +3%
TRAILING_DIST_PCT    = float(os.getenv("TRAILING_DIST_PCT", 1.5))     # SL queda 1.5×ATR bajo precio

DCA_MONTO      = float(os.getenv("DCA_MONTO", 6))        # USDT por compra DCA
DCA_INTERVALO  = int(os.getenv("DCA_INTERVALO", 2))      # días entre compras
DCA_ACTIVOS    = ["ETHUSDT", "SOLUSDT"]                    # alternar (BTCUSDT bloqueado en API key)

ALPACA_KEY     = os.getenv("ALPACA_API_KEY")
ALPACA_SECRET  = os.getenv("ALPACA_API_SECRET")
ALPACA_URL     = os.getenv("ALPACA_BASE_URL", "https://paper-api.alpaca.markets/v2")
ALPACA_DCA_MONTO    = float(os.getenv("ALPACA_DCA_MONTO", 50))    # USD por compra
ALPACA_DCA_INTERVALO = int(os.getenv("ALPACA_DCA_INTERVALO", 7))   # días entre compras
ALPACA_DCA_ACTIVOS   = ["SPY", "QQQ", "NVDA", "AAPL"]             # rotar entre estos
ALPACA_BEAR_ETFS     = ["SQQQ", "SPXS"]                           # inverse ETFs para bear market
ALPACA_BEAR_MONTO    = float(os.getenv("ALPACA_BEAR_MONTO", 25))  # USD por compra inverse
MAX_DRAWDOWN_PCT     = float(os.getenv("MAX_DRAWDOWN_PCT", 15))   # % máximo de drawdown antes de pausar

# Blacklist: pares con historial de pérdidas grandes en backtest
BLACKLIST_PARES = {"ZECUSDT", "LUNCUSDT", "LUNAUSDT", "USTCUSDT"}

BASE_DIR   = os.path.dirname(__file__)
LOG_FILE   = os.path.join(BASE_DIR, "logs", "claudio.log")
DATA_FILE  = os.path.join(BASE_DIR, "data", "historial.json")
PAPER_FILE = os.path.join(BASE_DIR, "data", "paper_wallet.json")
PID_FILE   = os.path.join(BASE_DIR, "data", "claudio.pid")
DCA_FILE   = os.path.join(BASE_DIR, "data", "dca_state.json")
ALPACA_DCA_FILE = os.path.join(BASE_DIR, "data", "alpaca_dca_state.json")
DRAWDOWN_FILE   = os.path.join(BASE_DIR, "data", "drawdown_state.json")
RENDIMIENTO_FILE = os.path.join(BASE_DIR, "data", "rendimiento.json")

# Garantizar que existan los directorios necesarios
os.makedirs(os.path.join(BASE_DIR, "logs"), exist_ok=True)
os.makedirs(os.path.join(BASE_DIR, "data"), exist_ok=True)

# Escribir PID para que hooks/scripts externos puedan matar solo este proceso
with open(PID_FILE, "w") as _pf:
    _pf.write(str(os.getpid()))
if not os.path.exists(DATA_FILE):
    with open(DATA_FILE, "w") as _f:
        _f.write("[]")

# ── Estado global ─────────────────────────────────────────────────────────────
bot_pausado             = False          # /pausar y /reanudar
forzar_venta            = False          # /vender
estado_lock             = threading.Lock()
_sell_orders_prev: set  = set()          # IDs de órdenes SELL conocidas (para detectar cierres)
_cooldown: dict         = {}             # {symbol: timestamp} cooldown post-cierre
_perdidas_consecutivas  = 0              # contador de SL consecutivos
_posicion_id: dict      = {}             # {symbol: posicion_id} para vincular compra↔venta

# ── Logger ────────────────────────────────────────────────────────────────────
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    handlers=[
        logging.FileHandler(LOG_FILE, encoding="utf-8"),
        logging.StreamHandler(),
    ],
)
log = logging.getLogger("claudio")

# ── Binance ───────────────────────────────────────────────────────────────────
def _offset_binance() -> int:
    try:
        srv = requests.get("https://api.binance.com/api/v3/time", timeout=5).json()["serverTime"]
        return srv - int(time.time() * 1000)
    except Exception:
        return 0

client = Client(BINANCE_KEY, BINANCE_SECRET)
client.timestamp_offset = _offset_binance()

_lot_cache: dict = {}

def get_lot_rules(symbol: str) -> dict:
    if symbol in _lot_cache:
        return _lot_cache[symbol]
    info = client.get_symbol_info(symbol)
    rules = {"stepSize": "1", "minQty": "1", "minNotional": "10", "tickSize": "0.00000001"}
    if info:
        for f in info["filters"]:
            if f["filterType"] == "LOT_SIZE":
                rules["stepSize"] = f["stepSize"]
                rules["minQty"]   = f["minQty"]
            if f["filterType"] in ("MIN_NOTIONAL", "NOTIONAL"):
                rules["minNotional"] = f.get("minNotional", f.get("notional", "10"))
            if f["filterType"] == "PRICE_FILTER":
                rules["tickSize"] = f["tickSize"]
    _lot_cache[symbol] = rules
    return rules

def ajustar_cantidad(symbol: str, qty: float) -> float:
    rules  = get_lot_rules(symbol)
    step   = float(rules["stepSize"])
    dec    = len(rules["stepSize"].rstrip("0").split(".")[-1]) if "." in rules["stepSize"] else 0
    return round(int(qty / step) * step, dec)

def ajustar_precio(symbol: str, precio: float) -> str:
    """Redondea el precio al tickSize correcto del par."""
    rules    = get_lot_rules(symbol)
    tick     = float(rules["tickSize"])
    dec      = len(rules["tickSize"].rstrip("0").split(".")[-1]) if "." in rules["tickSize"] else 0
    ajustado = round(round(precio / tick) * tick, dec)
    return f"{ajustado:.{dec}f}"

# ── Notificaciones ────────────────────────────────────────────────────────────
def telegram(msg: str):
    try:
        requests.post(
            f"https://api.telegram.org/bot{TG_TOKEN}/sendMessage",
            data={"chat_id": TG_CHAT_ID, "text": msg},
            timeout=5,
        )
    except Exception as e:
        log.warning(f"Telegram falló: {e}")

def email(asunto: str, cuerpo: str):
    try:
        msg = MIMEText(cuerpo, "plain", "utf-8")
        msg["Subject"] = asunto
        msg["From"]    = SMTP_USER
        msg["To"]      = EMAIL_DEST
        with smtplib.SMTP("smtp.gmail.com", 587, timeout=10) as s:
            s.starttls()
            s.login(SMTP_USER, SMTP_PASS)
            s.sendmail(SMTP_USER, EMAIL_DEST, msg.as_string())
    except Exception as e:
        log.warning(f"Email falló: {e}")

def notificar(msg: str):
    log.info(msg)
    telegram(msg)

# ── Indicadores técnicos ──────────────────────────────────────────────────────
def ema_serie(closes: list, periodo: int) -> list:
    k = 2 / (periodo + 1)
    emas = [closes[0]]
    for p in closes[1:]:
        emas.append(p * k + emas[-1] * (1 - k))
    return emas

def calcular_rsi(closes: list, periodo: int = 14) -> float:
    if len(closes) < periodo + 1:
        return 50.0
    deltas = [closes[i] - closes[i-1] for i in range(1, len(closes))]
    gains  = [max(d, 0) for d in deltas]
    losses = [max(-d, 0) for d in deltas]
    ag = sum(gains[-periodo:]) / periodo
    al = sum(losses[-periodo:]) / periodo
    if al == 0:
        return 100.0
    return round(100 - (100 / (1 + ag / al)), 2)

def calcular_macd(closes: list) -> tuple:
    """Retorna (macd, signal, histograma)"""
    if len(closes) < 35:
        return 0.0, 0.0, 0.0
    e12  = ema_serie(closes, 12)
    e26  = ema_serie(closes, 26)
    macd = [e12[i] - e26[i] for i in range(len(e26))]
    sig  = ema_serie(macd, 9)
    return round(macd[-1], 8), round(sig[-1], 8), round(macd[-1] - sig[-1], 8)

def calcular_bollinger(closes: list, periodo: int = 20) -> tuple:
    """Retorna (banda_superior, media, banda_inferior)"""
    if len(closes) < periodo:
        p = closes[-1]
        return p * 1.02, p, p * 0.98
    rec  = closes[-periodo:]
    med  = sum(rec) / periodo
    std  = (sum((x - med) ** 2 for x in rec) / periodo) ** 0.5
    return round(med + 2 * std, 8), round(med, 8), round(med - 2 * std, 8)

def calcular_atr(klines: list, periodo: int = 14) -> float:
    """ATR promedio de las últimas `periodo` velas."""
    if len(klines) < periodo + 1:
        return 0.0
    trs = []
    for i in range(1, len(klines)):
        high       = float(klines[i][2])
        low        = float(klines[i][3])
        prev_close = float(klines[i-1][4])
        trs.append(max(high - low, abs(high - prev_close), abs(low - prev_close)))
    return sum(trs[-periodo:]) / periodo

def tendencia_4h_alcista(symbol: str) -> bool:
    """Retorna True si el precio está sobre la EMA20 en 4h (tendencia alcista)."""
    try:
        klines = client.get_klines(symbol=symbol, interval="4h", limit=25)
        closes = [float(k[4]) for k in klines]
        ema20  = ema_serie(closes, 20)
        return closes[-1] > ema20[-1]
    except Exception as e:
        log.warning(f"tendencia_4h {symbol}: {e}")
        return True   # si falla la API, no bloquear

def obtener_indicadores(symbol: str) -> dict | None:
    """Obtiene velas de 1h y calcula RSI, MACD, Bollinger y ATR."""
    try:
        klines  = client.get_klines(symbol=symbol, interval="1h", limit=50)
        closes  = [float(k[4]) for k in klines]
        rsi     = calcular_rsi(closes)
        macd, signal, histo = calcular_macd(closes)
        bb_sup, bb_med, bb_inf = calcular_bollinger(closes)
        atr     = calcular_atr(klines)
        return {
            "rsi":    rsi,
            "macd":   macd,
            "signal": signal,
            "histo":  histo,
            "bb_sup": bb_sup,
            "bb_inf": bb_inf,
            "precio": closes[-1],
            "atr":    atr,
        }
    except Exception as e:
        log.warning(f"Indicadores {symbol}: {e}")
        return None

def confirmar_con_indicadores(symbol: str, estrategia: str, candidato: dict) -> tuple[bool, str]:
    """
    Valida la oportunidad con indicadores técnicos.
    Retorna (aprobado, razon). Muta `candidato` para agregar atr.
    """
    ind = obtener_indicadores(symbol)
    if not ind:
        return False, "no se pudieron obtener indicadores"

    rsi    = ind["rsi"]
    histo  = ind["histo"]
    precio = ind["precio"]
    bb_inf = ind["bb_inf"]
    bb_sup = ind["bb_sup"]
    atr    = ind["atr"]
    candidato["atr"] = atr   # pasar ATR al candidato para usarlo en comprar()

    # RSI sobrecomprado → no entrar
    if rsi > 72:
        return False, f"RSI sobrecomprado ({rsi:.1f})"

    if estrategia == "caida+rebote":
        if rsi > 40:   # más selectivo según backtest (antes era 55)
            return False, f"RSI demasiado alto para rebote ({rsi:.1f})"
        if precio < bb_inf * 0.99:
            return False, "precio por debajo de Bollinger inferior (caída libre)"
        return True, f"RSI={rsi:.1f} | MACD histo={histo:.6f} | en zona de rebote"

    if estrategia == "breakout":
        if histo <= 0:
            return False, f"MACD sin confirmación (histo={histo:.6f})"
        if rsi < 45:
            return False, f"RSI débil para breakout ({rsi:.1f})"
        # Filtro tendencia 4h
        if not tendencia_4h_alcista(symbol):
            return False, "tendencia 4h bajista — breakout en contra de la tendencia"
        return True, f"RSI={rsi:.1f} | MACD confirmado (histo={histo:.6f}) | 4h alcista"

    if estrategia == "momentum":
        if rsi < 45:
            return False, f"RSI sin impulso ({rsi:.1f})"
        if histo < 0:
            return False, "MACD negativo, momentum debilitándose"
        # Filtro tendencia 4h
        if not tendencia_4h_alcista(symbol):
            return False, "tendencia 4h bajista — no operar momentum en contra"
        return True, f"RSI={rsi:.1f} | MACD={histo:.6f} | 4h alcista"

    if estrategia == "acumulacion":
        rango = bb_sup - bb_inf
        if rango > 0 and abs(precio - (bb_inf + rango / 2)) / rango > 0.4:
            return False, "precio lejos de la media, no es acumulación real"
        return True, f"RSI={rsi:.1f} | dentro de bandas de acumulación"

    return True, "sin filtro específico"

# ── Análisis de mercado ───────────────────────────────────────────────────────
def cargar_dca_state() -> dict:
    if os.path.exists(DCA_FILE):
        try:
            with open(DCA_FILE) as f:
                return json.load(f)
        except Exception:
            pass
    return {"ultima_compra": None, "siguiente_activo": 0, "compras": []}

def guardar_dca_state(state: dict):
    tmp = DCA_FILE + ".tmp"
    with open(tmp, "w") as f:
        json.dump(state, f, indent=2)
    os.replace(tmp, DCA_FILE)

def calcular_monto_dca(symbol: str) -> float:
    """Value averaging: compra más cuando el precio cae más desde el máximo reciente.
    Caída 0-10% → monto base ($6), 10-20% → 1.5x ($9), 20-30% → 2x ($12), >30% → 2.5x ($15)."""
    try:
        klines = client.get_klines(symbol=symbol, interval="1d", limit=90)
        closes = [float(k[4]) for k in klines]
        maximo = max(closes)
        actual = closes[-1]
        caida_pct = (1 - actual / maximo) * 100

        if caida_pct >= 30:
            mult = 2.5
        elif caida_pct >= 20:
            mult = 2.0
        elif caida_pct >= 10:
            mult = 1.5
        else:
            mult = 1.0

        monto = round(DCA_MONTO * mult, 2)
        log.info(f"DCA {symbol}: caída {caida_pct:.0f}% desde máx → monto ${monto} ({mult}x)")
        return monto
    except Exception:
        return DCA_MONTO

def ejecutar_dca():
    """DCA inteligente (value averaging): compra más cuando más cae."""
    state = cargar_dca_state()
    ahora = datetime.now()

    # Verificar si pasó el intervalo
    if state["ultima_compra"]:
        ultima = datetime.fromisoformat(state["ultima_compra"])
        dias = (ahora - ultima).total_seconds() / 86400
        if dias < DCA_INTERVALO:
            return

    # Elegir activo (alternar)
    idx = state["siguiente_activo"] % len(DCA_ACTIVOS)
    symbol = DCA_ACTIVOS[idx]

    # Value averaging: calcular monto según caída
    monto = calcular_monto_dca(symbol)

    # Verificar saldo — sacar de Earn si no alcanza
    saldo = obtener_saldo_usdt()
    if saldo < monto:
        en_earn = obtener_saldo_earn()
        if en_earn >= monto:
            sacar_de_earn(monto + 0.5)
            time.sleep(3)
            saldo = obtener_saldo_usdt()
    if saldo < monto:
        # Intentar con monto base si no alcanza para el multiplicado
        if saldo >= DCA_MONTO:
            monto = DCA_MONTO
        else:
            log.info(f"DCA: saldo insuficiente ({saldo:.2f} USDT)")
            return

    if MODO == "paper":
        precio = float(client.get_symbol_ticker(symbol=symbol)["price"])
        log.info(f"[PAPER] DCA: compra ${monto} de {symbol} a ${precio}")
        registrar_operacion({"tipo": "dca_paper", "symbol": symbol,
                              "monto_usdt": monto, "precio": precio})
    else:
        try:
            orden = client.order_market_buy(symbol=symbol, quoteOrderQty=round(monto, 2))
            fills = orden.get("fills", [])
            p_real = float(fills[0]["price"]) if fills else 0
            q_real = sum(float(f["qty"]) for f in fills)
            notificar(
                f"📊 DCA Value Averaging\n"
                f"Compra: {symbol}\n"
                f"Monto: ${monto} {'(↑ descuento)' if monto > DCA_MONTO else ''}\n"
                f"Precio: ${p_real}\n"
                f"Cantidad: {q_real}\n"
                f"Próxima: {DCA_ACTIVOS[(idx + 1) % len(DCA_ACTIVOS)]} en {DCA_INTERVALO} días"
            )
            registrar_operacion({"tipo": "dca_real", "symbol": symbol,
                                  "monto_usdt": monto, "precio": p_real,
                                  "qty": q_real, "estrategia": "dca"})
        except BinanceAPIException as e:
            log.error(f"DCA error comprando {symbol}: {e.message}")
            return

    state["ultima_compra"] = ahora.isoformat()
    state["siguiente_activo"] = idx + 1
    state["compras"].append({"fecha": ahora.isoformat(), "symbol": symbol, "monto": monto})
    guardar_dca_state(state)
    log.info(f"DCA ejecutado: ${monto} en {symbol}")

def _earn_request(method: str, path: str, params: dict):
    """Helper para llamadas a Simple Earn API con firma HMAC."""
    params["timestamp"] = int(time.time() * 1000)
    from urllib.parse import urlencode
    qs = urlencode(params)
    sig = hmac.new(BINANCE_SECRET.encode(), qs.encode(), hashlib.sha256).hexdigest()
    url = f"https://api.binance.com{path}"
    headers = {"X-MBX-APIKEY": BINANCE_KEY}
    if method == "GET":
        r = requests.get(url, params=qs + "&signature=" + sig, headers=headers)
    else:
        r = requests.post(url, params=qs + "&signature=" + sig, headers=headers)
    return r

def mover_a_earn(monto: float) -> bool:
    """Mueve USDT libre a Flexible Earn."""
    if monto < 1:
        return False
    try:
        r = _earn_request("POST", "/sapi/v1/simple-earn/flexible/subscribe",
                          {"productId": "USDT001", "amount": round(monto, 2), "autoSubscribe": "true"})
        if r.status_code == 200 and r.json().get("success"):
            log.info(f"Earn: ${monto:.2f} USDT → Flexible Earn")
            return True
        log.warning(f"Earn subscribe error: {r.text[:200]}")
    except Exception as e:
        log.warning(f"Earn error: {e}")
    return False

def sacar_de_earn(monto: float) -> bool:
    """Saca USDT de Flexible Earn a spot."""
    if monto < 1:
        return False
    try:
        r = _earn_request("POST", "/sapi/v1/simple-earn/flexible/redeem",
                          {"productId": "USDT001", "amount": round(monto, 2)})
        if r.status_code == 200 and r.json().get("success"):
            log.info(f"Earn: ${monto:.2f} USDT ← Flexible Earn")
            return True
        log.warning(f"Earn redeem error: {r.text[:200]}")
    except Exception as e:
        log.warning(f"Earn error: {e}")
    return False

def obtener_saldo_earn() -> float:
    """Retorna USDT en Flexible Earn."""
    try:
        r = _earn_request("GET", "/sapi/v1/simple-earn/flexible/position", {"asset": "USDT"})
        if r.status_code == 200:
            rows = r.json().get("rows", [])
            return float(rows[0]["totalAmount"]) if rows else 0
    except Exception as e:
        log.warning(f"Earn balance error: {e}")
    return 0

def auto_earn():
    """Mueve USDT idle a Earn si hay más de $2 libres."""
    saldo = obtener_saldo_usdt()
    if saldo > 2:
        mover_a_earn(saldo - 0.5)  # dejar $0.50 de margen

# ── Alpaca (acciones US) ──────────────────────────────────────────────────────
def _alpaca_headers():
    return {"APCA-API-KEY-ID": ALPACA_KEY, "APCA-API-SECRET-KEY": ALPACA_SECRET}

def alpaca_cuenta() -> dict | None:
    try:
        r = requests.get(f"{ALPACA_URL}/account", headers=_alpaca_headers())
        return r.json() if r.status_code == 200 else None
    except Exception as e:
        log.warning(f"Alpaca cuenta error: {e}")
        return None

def alpaca_posiciones() -> list:
    try:
        r = requests.get(f"{ALPACA_URL}/positions", headers=_alpaca_headers())
        return r.json() if r.status_code == 200 else []
    except Exception:
        return []

def alpaca_comprar(symbol: str, monto_usd: float) -> dict | None:
    """Compra fraccionada por monto en USD."""
    try:
        r = requests.post(f"{ALPACA_URL}/orders", headers=_alpaca_headers(), json={
            "symbol": symbol,
            "notional": str(round(monto_usd, 2)),
            "side": "buy",
            "type": "market",
            "time_in_force": "day"
        })
        if r.status_code in (200, 201):
            return r.json()
        log.warning(f"Alpaca compra error {symbol}: {r.text[:200]}")
    except Exception as e:
        log.warning(f"Alpaca compra error: {e}")
    return None

def alpaca_mercado_abierto() -> bool:
    """Verifica si el mercado US está abierto."""
    try:
        r = requests.get(f"{ALPACA_URL}/clock", headers=_alpaca_headers())
        return r.json().get("is_open", False) if r.status_code == 200 else False
    except Exception:
        return False

def cargar_alpaca_dca_state() -> dict:
    if os.path.exists(ALPACA_DCA_FILE):
        try:
            with open(ALPACA_DCA_FILE) as f:
                return json.load(f)
        except Exception:
            pass
    return {"ultima_compra": None, "siguiente_activo": 0, "compras": []}

def guardar_alpaca_dca_state(state: dict):
    tmp = ALPACA_DCA_FILE + ".tmp"
    with open(tmp, "w") as f:
        json.dump(state, f, indent=2)
    os.replace(tmp, ALPACA_DCA_FILE)

def ejecutar_alpaca_dca():
    """DCA semanal en acciones US via Alpaca. $50 rotando SPY/QQQ/NVDA/AAPL."""
    if not ALPACA_KEY:
        return

    state = cargar_alpaca_dca_state()
    ahora = datetime.now()

    # Verificar intervalo
    if state["ultima_compra"]:
        ultima = datetime.fromisoformat(state["ultima_compra"])
        dias = (ahora - ultima).total_seconds() / 86400
        if dias < ALPACA_DCA_INTERVALO:
            return

    # Verificar mercado abierto
    if not alpaca_mercado_abierto():
        return

    # Verificar saldo
    cuenta = alpaca_cuenta()
    if not cuenta:
        return
    cash = float(cuenta.get("cash", 0))
    if cash < ALPACA_DCA_MONTO:
        log.info(f"Alpaca DCA: cash insuficiente (${cash:.2f})")
        return

    # Elegir activo (rotar)
    idx = state["siguiente_activo"] % len(ALPACA_DCA_ACTIVOS)
    symbol = ALPACA_DCA_ACTIVOS[idx]

    orden = alpaca_comprar(symbol, ALPACA_DCA_MONTO)
    if orden:
        notificar(
            f"📈 DCA Acciones US (paper)\n"
            f"Compra: {symbol}\n"
            f"Monto: ${ALPACA_DCA_MONTO}\n"
            f"Próxima: {ALPACA_DCA_ACTIVOS[(idx + 1) % len(ALPACA_DCA_ACTIVOS)]} en {ALPACA_DCA_INTERVALO} días"
        )
        registrar_operacion({"tipo": "alpaca_dca", "symbol": symbol,
                              "monto_usd": ALPACA_DCA_MONTO, "estrategia": "dca_acciones"})
        state["ultima_compra"] = ahora.isoformat()
        state["siguiente_activo"] = idx + 1
        state["compras"].append({"fecha": ahora.isoformat(), "symbol": symbol, "monto": ALPACA_DCA_MONTO})
        guardar_alpaca_dca_state(state)
        log.info(f"Alpaca DCA: ${ALPACA_DCA_MONTO} en {symbol}")

def ejecutar_alpaca_bear():
    """Compra inverse ETFs (SQQQ/SPXS) en bear market via Alpaca."""
    if not ALPACA_KEY or not alpaca_mercado_abierto():
        return
    # Solo en bear market
    if btc_tendencia_alcista():
        return
    state = cargar_alpaca_dca_state()
    # Usar campo separado para bear ETFs
    ultima_bear = state.get("ultima_bear", None)
    if ultima_bear:
        dias = (datetime.now() - datetime.fromisoformat(ultima_bear)).total_seconds() / 86400
        if dias < ALPACA_DCA_INTERVALO:
            return
    cuenta = alpaca_cuenta()
    if not cuenta or float(cuenta.get("cash", 0)) < ALPACA_BEAR_MONTO:
        return
    bear_idx = state.get("siguiente_bear", 0) % len(ALPACA_BEAR_ETFS)
    symbol = ALPACA_BEAR_ETFS[bear_idx]
    orden = alpaca_comprar(symbol, ALPACA_BEAR_MONTO)
    if orden:
        notificar(
            f"🐻 Inverse ETF (paper)\n"
            f"Compra: {symbol}\nMonto: ${ALPACA_BEAR_MONTO}\n"
            f"Estrategia: cobertura bear market"
        )
        registrar_operacion({"tipo": "alpaca_bear", "symbol": symbol,
                              "monto_usd": ALPACA_BEAR_MONTO, "estrategia": "inverse_etf"})
        state["ultima_bear"] = datetime.now().isoformat()
        state["siguiente_bear"] = bear_idx + 1
        guardar_alpaca_dca_state(state)
        log.info(f"Alpaca bear ETF: ${ALPACA_BEAR_MONTO} en {symbol}")

# ── Drawdown tracker ─────────────────────────────────────────────────────────
def cargar_drawdown_state() -> dict:
    if os.path.exists(DRAWDOWN_FILE):
        try:
            with open(DRAWDOWN_FILE) as f:
                return json.load(f)
        except Exception:
            pass
    return {"max_portfolio": 0, "drawdown_pausado": False}

def guardar_drawdown_state(state: dict):
    tmp = DRAWDOWN_FILE + ".tmp"
    with open(tmp, "w") as f:
        json.dump(state, f, indent=2)
    os.replace(tmp, DRAWDOWN_FILE)

def verificar_drawdown() -> bool:
    """Verifica si el drawdown excede el máximo. Retorna True si hay que pausar."""
    global bot_pausado
    try:
        saldo = obtener_saldo_usdt()
        earn = obtener_saldo_earn()
        # Valor de posiciones crypto
        valor_pos = 0
        for sym, qty in obtener_posiciones_abiertas():
            precio = float(client.get_symbol_ticker(symbol=sym)["price"])
            valor_pos += qty * precio
        total_crypto = saldo + earn + valor_pos

        state = cargar_drawdown_state()
        if total_crypto > state["max_portfolio"]:
            state["max_portfolio"] = total_crypto
            guardar_drawdown_state(state)

        if state["max_portfolio"] > 0:
            dd_pct = (1 - total_crypto / state["max_portfolio"]) * 100
            if dd_pct >= MAX_DRAWDOWN_PCT and not state.get("drawdown_pausado"):
                state["drawdown_pausado"] = True
                guardar_drawdown_state(state)
                bot_pausado = True
                notificar(
                    f"🚨 DRAWDOWN ALERT\n"
                    f"Portfolio: ${total_crypto:.2f}\n"
                    f"Máximo: ${state['max_portfolio']:.2f}\n"
                    f"Drawdown: -{dd_pct:.1f}%\n"
                    f"Bot PAUSADO. Usá /reanudar para continuar."
                )
                log.warning(f"Drawdown {dd_pct:.1f}% — bot pausado")
                return True
            elif dd_pct < MAX_DRAWDOWN_PCT and state.get("drawdown_pausado"):
                state["drawdown_pausado"] = False
                guardar_drawdown_state(state)
    except Exception as e:
        log.warning(f"Error drawdown check: {e}")
    return False

# ── Rendimiento tracker ───────────────────────────────────────────────────────
def cargar_rendimiento() -> dict:
    if os.path.exists(RENDIMIENTO_FILE):
        try:
            with open(RENDIMIENTO_FILE) as f:
                return json.load(f)
        except Exception:
            pass
    return {"snapshots": [], "capital_inicial": 99.0}

def guardar_rendimiento(state: dict):
    tmp = RENDIMIENTO_FILE + ".tmp"
    with open(tmp, "w") as f:
        json.dump(state, f, indent=2)
    os.replace(tmp, RENDIMIENTO_FILE)

def registrar_snapshot_diario():
    """Guarda un snapshot diario del portfolio para tracking."""
    state = cargar_rendimiento()
    hoy = datetime.now().strftime("%Y-%m-%d")
    # No duplicar si ya hay snapshot de hoy
    if state["snapshots"] and state["snapshots"][-1].get("fecha") == hoy:
        return
    try:
        saldo = obtener_saldo_usdt()
        earn = obtener_saldo_earn()
        valor_pos = 0
        for sym, qty in obtener_posiciones_abiertas():
            precio = float(client.get_symbol_ticker(symbol=sym)["price"])
            valor_pos += qty * precio
        total = saldo + earn + valor_pos

        # Precio BTC para comparar vs hold
        btc_price = float(client.get_symbol_ticker(symbol="BTCUSDT")["price"])

        state["snapshots"].append({
            "fecha": hoy,
            "total_crypto": round(total, 2),
            "btc_price": round(btc_price, 2)
        })
        # Mantener máximo 365 días
        if len(state["snapshots"]) > 365:
            state["snapshots"] = state["snapshots"][-365:]
        guardar_rendimiento(state)
    except Exception as e:
        log.warning(f"Error snapshot rendimiento: {e}")

def calcular_rendimiento() -> dict:
    """Calcula métricas de rendimiento del bot."""
    state = cargar_rendimiento()
    with open(DATA_FILE) as f:
        hist = json.load(f)

    # Operaciones de trading (no DCA)
    compras = [h for h in hist if h.get("tipo") in ("compra_real", "compra_paper")]
    ventas = [h for h in hist if h.get("tipo") in ("venta_real", "venta_paper")]
    dcas = [h for h in hist if "dca" in h.get("tipo", "")]

    total_ops = len(ventas)
    wins = sum(1 for v in ventas if (v.get("pnl_pct") or 0) > 0)
    wr = (wins / total_ops * 100) if total_ops > 0 else 0
    pnl_total = sum(v.get("pnl_usdt", 0) or 0 for v in ventas)
    pnl_pcts = [v.get("pnl_pct", 0) or 0 for v in ventas]
    mejor = max(pnl_pcts) if pnl_pcts else 0
    peor = min(pnl_pcts) if pnl_pcts else 0

    # Comparación vs hold BTC
    snapshots = state.get("snapshots", [])
    btc_change = 0
    bot_change = 0
    if len(snapshots) >= 2:
        primer = snapshots[0]
        ultimo = snapshots[-1]
        btc_change = (ultimo["btc_price"] - primer["btc_price"]) / primer["btc_price"] * 100
        capital_ini = state.get("capital_inicial", primer["total_crypto"])
        bot_change = (ultimo["total_crypto"] - capital_ini) / capital_ini * 100

    # Rendimiento por semana
    semanas = {}
    for v in ventas:
        ts = v.get("timestamp", "")
        try:
            sem = datetime.fromisoformat(ts).strftime("%Y-W%W")
            semanas.setdefault(sem, []).append(v.get("pnl_usdt", 0) or 0)
        except Exception:
            continue

    return {
        "total_ops": total_ops, "wins": wins, "wr": wr,
        "pnl_total": pnl_total, "mejor": mejor, "peor": peor,
        "dcas": len(dcas), "dca_invertido": sum(d.get("monto_usdt", d.get("monto_usd", 0)) or 0 for d in dcas),
        "btc_change": btc_change, "bot_change": bot_change,
        "semanas": semanas, "snapshots": snapshots
    }

# ── Alerta BTC bull signal ───────────────────────────────────────────────────
_btc_era_bajista = True  # empieza asumiendo bear para detectar el cruce

def btc_tendencia_alcista() -> bool:
    """Retorna True si BTC está sobre la EMA20 semanal (tendencia macro alcista)."""
    global _btc_era_bajista
    try:
        klines = client.get_klines(symbol="BTCUSDT", interval="1w", limit=25)
        closes = [float(k[4]) for k in klines]
        ema20 = ema_serie(closes, 20)
        alcista = closes[-1] > ema20[-1]
        if alcista and _btc_era_bajista:
            notificar(
                f"🟢 BTC BULL SIGNAL\n"
                f"BTC cruzó arriba de EMA20 semanal\n"
                f"Precio: ${closes[-1]:,.0f} > EMA20w: ${ema20[-1]:,.0f}\n"
                f"El bot retoma operaciones de momentum."
            )
            log.info(f"BTC bull signal: {closes[-1]:.0f} > EMA20w {ema20[-1]:.0f}")
        elif not alcista and not _btc_era_bajista:
            notificar(
                f"🔴 BTC BEAR SIGNAL\n"
                f"BTC cayó debajo de EMA20 semanal\n"
                f"Precio: ${closes[-1]:,.0f} < EMA20w: ${ema20[-1]:,.0f}\n"
                f"Bot en modo DCA / inverse ETFs."
            )
        _btc_era_bajista = not alcista
        if not alcista:
            log.info(f"Filtro BTC: tendencia bajista (precio={closes[-1]:.0f}, EMA20w={ema20[-1]:.0f})")
        return alcista
    except Exception as e:
        log.warning(f"Error filtro BTC semanal: {e}")
        return True  # si falla, no bloquear

def analizar_mercado() -> list[dict]:
    # Filtro macro: no operar si BTC está en tendencia bajista (EMA20 semanal)
    if not btc_tendencia_alcista():
        return []

    try:
        tickers = {t["symbol"]: t for t in client.get_ticker()}
    except Exception as e:
        log.error(f"Error obteniendo tickers: {e}")
        return []

    candidatos = []

    for symbol, t in tickers.items():
        if not symbol.endswith("USDT"):
            continue
        base = symbol.replace("USDT", "")
        if any(x in base for x in ["UP","DOWN","BULL","BEAR","BUSD","USDC","DAI","TUSD"]):
            continue
        if symbol in BLACKLIST_PARES:
            continue
        try:
            cambio  = float(t["priceChangePercent"])
            precio  = float(t["lastPrice"])
            high24  = float(t["highPrice"])
            low24   = float(t["lowPrice"])
            volumen = float(t["quoteVolume"])
            trades  = int(t["count"])

            if volumen < 500_000 or precio <= 0:
                continue
            # Filtrar stablecoins disfrazadas (precio entre $0.95 y $1.05)
            if 0.95 <= precio <= 1.05:
                continue

            score = 0
            estrategia = None
            rango = high24 - low24

            # Caída + Rebote — desactivada (falsos positivos en tendencia bajista)

            # Breakout — desactivada (WR 27% en backtest 90d, peor que momentum)

            # Momentum — bajar umbral para no perderse señales (WR 46%)
            if cambio > 3 and trades > 3000 and volumen > 800_000:
                s = cambio * (trades / 10_000)
                if s > score:
                    score, estrategia = s, "momentum"

            # Acumulación — desactivada (WR 30%, drag principal según backtest)

            if estrategia and score >= SCORE_MINIMO:
                candidatos.append({
                    "symbol":     symbol,
                    "estrategia": estrategia,
                    "score":      round(score, 4),
                    "precio":     precio,
                    "cambio_pct": cambio,
                    "volumen":    round(volumen),
                    "trades":     trades,
                })
        except (ValueError, KeyError):
            continue

    candidatos.sort(key=lambda x: x["score"], reverse=True)
    top = candidatos[:5]

    # Confirmar los candidatos con indicadores técnicos
    confirmados = []
    for c in top:
        ok, razon = confirmar_con_indicadores(c["symbol"], c["estrategia"], c)
        if ok:
            c["razon"] = razon
            confirmados.append(c)
            log.info(f"  ✅ {c['symbol']:12s} | {c['estrategia']:12s} | score={c['score']:.1f} | {razon}")
        else:
            log.info(f"  ❌ {c['symbol']:12s} | rechazado: {razon}")

    return confirmados

# ── Saldo y posición ──────────────────────────────────────────────────────────
def obtener_saldo_usdt() -> float:
    try:
        b = client.get_asset_balance(asset="USDT")
        return float(b["free"]) if b else 0
    except Exception as e:
        log.error(f"Error saldo: {e}")
        return 0

def obtener_posiciones_abiertas() -> list[tuple]:
    """Retorna lista de (symbol, qty) para todas las posiciones abiertas."""
    try:
        ordenes = client.get_open_orders()
        sells   = {}
        for o in ordenes:
            if o["side"] == "SELL":
                sym = o["symbol"]
                qty = float(o["origQty"]) - float(o["executedQty"])
                if qty > sells.get(sym, 0):
                    sells[sym] = qty
        if sells:
            return list(sells.items())

        # Fallback: saldo libre
        posiciones = []
        for b in client.get_account()["balances"]:
            asset = b["asset"]
            free  = float(b["free"])
            if asset not in ("USDT", "BNB") and free > 0:
                symbol = asset + "USDT"
                try:
                    precio = float(client.get_symbol_ticker(symbol=symbol)["price"])
                    if free * precio >= 10.0:
                        posiciones.append((symbol, free))
                except Exception:
                    continue
        return posiciones
    except Exception as e:
        log.error(f"Error posiciones: {e}")
    return []

def obtener_posicion_abierta() -> tuple:
    """Compatibilidad — retorna la primera posición abierta o (None, 0)."""
    pos = obtener_posiciones_abiertas()
    return pos[0] if pos else (None, 0)

def calcular_pnl(symbol: str, qty: float) -> float:
    """Calcula PnL de la posición activa usando posicion_id si está disponible."""
    try:
        precio_actual = float(client.get_symbol_ticker(symbol=symbol)["price"])
        with open(DATA_FILE) as f:
            hist = json.load(f)
        pid = _posicion_id.get(symbol)
        if pid:
            entradas = [h for h in hist if h.get("posicion_id") == pid and "compra" in h.get("tipo","")]
        else:
            entradas = [h for h in hist if h.get("symbol") == symbol and "compra" in h.get("tipo","")]
        if entradas:
            precio_entrada = float(entradas[-1]["precio"])
            return round(((precio_actual - precio_entrada) / precio_entrada) * 100, 2)
    except Exception:
        pass
    return 0.0

# ── Historial ─────────────────────────────────────────────────────────────────
def registrar_operacion(data: dict):
    historial = []
    if os.path.exists(DATA_FILE):
        with open(DATA_FILE) as f:
            historial = json.load(f)
    historial.append({**data, "timestamp": datetime.now().isoformat()})
    # Escritura atómica: escribir a .tmp y renombrar para evitar corrupción
    tmp_file = DATA_FILE + ".tmp"
    with open(tmp_file, "w") as f:
        json.dump(historial, f, indent=2, ensure_ascii=False)
    os.replace(tmp_file, DATA_FILE)

# ── Paper Trading ─────────────────────────────────────────────────────────────
def cargar_paper_wallet() -> dict:
    if os.path.exists(PAPER_FILE):
        with open(PAPER_FILE) as f:
            return json.load(f)
    return {"USDT": 1000.0}

def guardar_paper_wallet(w: dict):
    tmp_file = PAPER_FILE + ".tmp"
    with open(tmp_file, "w") as f:
        json.dump(w, f, indent=2, ensure_ascii=False)
    os.replace(tmp_file, PAPER_FILE)

# ── Ejecutar órdenes ──────────────────────────────────────────────────────────
def comprar(symbol: str, monto_usdt: float, estrategia: str, precio_ref: float, razon: str = "", atr: float = 0.0):
    # SL/TP dinámico basado en ATR (RR 1:2). Mínimo 2% para evitar SL demasiado ajustado.
    if atr > 0 and precio_ref > 0:
        sl_dist = max(atr * 1.5, precio_ref * 0.02)
    else:
        sl_dist = precio_ref * RIESGO_PCT
    tp_dist = sl_dist * 2
    sl = round(precio_ref - sl_dist, 8)
    tp = round(precio_ref + tp_dist, 8)

    if MODO == "paper":
        wallet = cargar_paper_wallet()
        if wallet.get("USDT", 0) < monto_usdt:
            log.warning("[PAPER] Saldo insuficiente")
            return
        qty = monto_usdt / precio_ref
        wallet["USDT"] -= monto_usdt
        wallet[symbol] = {"qty": qty, "entrada": precio_ref, "sl": sl, "tp": tp}
        guardar_paper_wallet(wallet)
        notificar(
            f"[PAPER] 📥 COMPRA SIMULADA\n"
            f"Par: {symbol}\nMonto: {monto_usdt:.2f} USDT\n"
            f"Precio: ${precio_ref}\nSL: ${sl} | TP: ${tp}\n"
            f"Estrategia: {estrategia}\n{razon}"
        )
        registrar_operacion({"tipo": "compra_paper", "symbol": symbol,
                              "monto_usdt": monto_usdt, "precio": precio_ref,
                              "sl": sl, "tp": tp, "estrategia": estrategia})
        return

    try:
        orden   = client.order_market_buy(symbol=symbol, quoteOrderQty=round(monto_usdt, 2))
        fills   = orden.get("fills", [])
        p_real  = float(fills[0]["price"]) if fills else precio_ref
        q_real  = sum(float(f["qty"]) for f in fills)
        q_adj   = ajustar_cantidad(symbol, q_real)
        if q_adj <= 0:
            log.error(f"Cantidad ajustada 0 para {symbol}")
            return
        if atr > 0 and p_real > 0:
            sl_dist_r = max(atr * 1.5, p_real * 0.02)
        else:
            sl_dist_r = p_real * RIESGO_PCT
        sl_r = ajustar_precio(symbol, p_real - sl_dist_r)
        tp_r = ajustar_precio(symbol, p_real + sl_dist_r * 2)
        client.create_order(symbol=symbol, side="SELL", type="STOP_LOSS_LIMIT",
                            quantity=q_adj, price=sl_r, stopPrice=sl_r,
                            timeInForce="GTC")
        client.create_order(symbol=symbol, side="SELL", type="LIMIT",
                            quantity=q_adj, price=tp_r, timeInForce="GTC")
        msg = (f"📥 COMPRA EJECUTADA\n"
               f"Par: {symbol}\nMonto: {monto_usdt:.2f} USDT\n"
               f"Precio: ${p_real}\nSL: ${sl_r} | TP: ${tp_r}\n"
               f"Estrategia: {estrategia}\n{razon}")
        notificar(msg)
        email("✅ Claudio: Compra", msg)
        pid = datetime.now().strftime("%Y%m%d%H%M%S") + f"_{symbol}"
        _posicion_id[symbol] = pid
        registrar_operacion({"tipo": "compra_real", "symbol": symbol,
                              "monto_usdt": monto_usdt, "precio": p_real,
                              "qty": q_adj, "sl": float(sl_r), "tp": float(tp_r),
                              "estrategia": estrategia, "orden_id": orden["orderId"],
                              "posicion_id": pid})
    except BinanceAPIException as e:
        msg = f"❌ Error comprando {symbol}: {e.message} (cod {e.code})"
        notificar(msg)

def vender_posicion(symbol: str, qty: float, motivo: str = "manual"):
    if MODO == "paper":
        wallet = cargar_paper_wallet()
        if symbol not in wallet:
            return
        precio_actual = float(client.get_symbol_ticker(symbol=symbol)["price"])
        entrada = wallet[symbol]["entrada"]
        monto   = wallet[symbol]["qty"] * precio_actual
        pnl     = ((precio_actual - entrada) / entrada) * 100
        wallet["USDT"] += monto
        del wallet[symbol]
        guardar_paper_wallet(wallet)
        notificar(f"[PAPER] 📤 VENTA SIMULADA\nPar: {symbol}\n"
                  f"Recuperado: {monto:.2f} USDT\nPnL: {pnl:+.2f}%\nMotivo: {motivo}")
        registrar_operacion({"tipo": "venta_paper", "symbol": symbol,
                              "precio": precio_actual, "pnl_pct": pnl, "motivo": motivo})
        return
    try:
        q_adj = ajustar_cantidad(symbol, qty)
        if q_adj <= 0:
            return
        orden = client.order_market_sell(symbol=symbol, quantity=q_adj)
        p_real = float(orden["fills"][0]["price"]) if orden.get("fills") else 0
        notificar(f"📤 VENTA EJECUTADA\nPar: {symbol} | Precio: ${p_real} | Motivo: {motivo}")
        email("📤 Claudio: Venta", f"Vendido {symbol} a ${p_real}\nMotivo: {motivo}")
        registrar_operacion({"tipo": "venta_real", "symbol": symbol,
                              "precio": p_real, "motivo": motivo,
                              "orden_id": orden["orderId"]})
    except BinanceAPIException as e:
        log.error(f"Error vendiendo {symbol}: {e.message}")

# ── Control por Telegram ──────────────────────────────────────────────────────
_tg_offset = 0

def manejar_comando(texto: str):
    global bot_pausado, forzar_venta
    texto = texto.strip().lower()

    if texto == "/estado":
        saldo = obtener_saldo_usdt() if MODO == "real" else cargar_paper_wallet().get("USDT", 0)
        sym, qty = obtener_posicion_abierta() if MODO == "real" else (None, 0)
        if MODO == "paper":
            wallet = cargar_paper_wallet()
            posiciones = {k: v for k, v in wallet.items() if k != "USDT"}
            if posiciones:
                sym = list(posiciones.keys())[0]
        estado_str = "⏸ PAUSADO" if bot_pausado else "▶️ ACTIVO"
        modo_str   = "REAL" if MODO == "real" else "PAPER"
        pos_str = ""
        if MODO == "real":
            posiciones = obtener_posiciones_abiertas()
        else:
            wallet     = cargar_paper_wallet()
            posiciones = [(s, v["qty"]) for s, v in wallet.items() if s != "USDT"]
        if posiciones:
            try:
                with open(DATA_FILE) as _f:
                    _hist = json.load(_f)
                for _sym, _qty in posiciones:
                    precio_actual = float(client.get_symbol_ticker(symbol=_sym)["price"])
                    entradas = [h for h in _hist if h.get("symbol") == _sym and "compra" in h.get("tipo","")]
                    if entradas:
                        p_entrada = float(entradas[-1]["precio"])
                        pnl_pct   = (precio_actual - p_entrada) / p_entrada * 100
                        pnl_usdt  = _qty * (precio_actual - p_entrada)
                        emoji     = "🟢" if pnl_pct >= 0 else "🔴"
                        orders    = client.get_open_orders(symbol=_sym)
                        sl_p      = next((o["stopPrice"] for o in orders if "STOP" in o["type"]), "—")
                        tp_p      = next((o["price"] for o in orders if o["type"] in ("LIMIT","LIMIT_MAKER") and "STOP" not in o["type"]), "—")
                        pos_str  += (f"\n\n📊 {_sym}\n"
                                     f"Entrada: ${p_entrada:.5f} → ${precio_actual:.5f}\n"
                                     f"{emoji} PnL: {pnl_pct:+.2f}% ({pnl_usdt:+.2f} USDT)\n"
                                     f"SL: ${sl_p} | TP: ${tp_p}")
                    else:
                        pos_str += f"\n\n📊 {_sym} (sin entrada registrada)"
            except Exception as _e:
                pos_str = f"\nError obteniendo posiciones: {_e}"
        else:
            pos_str = "\n\nSin posiciones abiertas."
        telegram(f"🤖 Claudio Bot — {estado_str}\n"
                 f"Modo: {modo_str}\n"
                 f"Saldo libre: {saldo:.2f} USDT"
                 f"{pos_str}")

    elif texto == "/pausar":
        with estado_lock:
            bot_pausado = True
        telegram("⏸ Bot pausado. No abrirá nuevas posiciones.")

    elif texto == "/reanudar":
        global _perdidas_consecutivas
        with estado_lock:
            bot_pausado = False
        _perdidas_consecutivas = 0
        telegram("▶️ Bot reanudado. Contador de pérdidas reseteado.")

    elif texto == "/vender" or texto.startswith("/vender "):
        partes = texto.split()
        if len(partes) >= 2:
            sym_target = partes[1].upper()
            if not sym_target.endswith("USDT"):
                sym_target += "USDT"
            posiciones = obtener_posiciones_abiertas()
            match = [(s, q) for s, q in posiciones if s == sym_target]
            if match:
                sym, qty = match[0]
                vender_posicion(sym, qty, motivo="orden manual /vender")
                telegram(f"🔴 Vendiendo {sym_target} ahora.")
            else:
                telegram(f"⚠️ No hay posición abierta en {sym_target}.")
        else:
            with estado_lock:
                forzar_venta = True
            telegram("🔴 Orden de venta recibida. Se ejecutará en el próximo ciclo.")

    elif texto == "/top":
        telegram("🔍 Analizando mercado, un momento...")
        opps = analizar_mercado()
        if not opps:
            telegram("Sin oportunidades que pasen los filtros ahora.")
        else:
            lineas = ["📊 Top oportunidades confirmadas:"]
            for o in opps[:5]:
                lineas.append(f"• {o['symbol']} | {o['estrategia']} | score={o['score']:.1f} | {o['cambio_pct']:+.1f}%")
            telegram("\n".join(lineas))

    elif texto == "/historial":
        try:
            with open(DATA_FILE) as _f:
                _hist = json.load(_f)
            ops = [h for h in _hist if h.get("tipo") in ("compra_real", "venta_real", "compra_paper", "venta_paper")]
            if not ops:
                telegram("Sin operaciones registradas aún.")
            else:
                ultimas = ops[-5:][::-1]
                lineas  = ["📋 Últimas operaciones:"]
                for op in ultimas:
                    ts    = op.get("timestamp", "")[:16].replace("T", " ")
                    tipo  = op.get("tipo", "")
                    sym   = op.get("symbol", "")
                    precio= op.get("precio", 0)
                    if "compra" in tipo:
                        sl  = op.get("sl", "—")
                        tp  = op.get("tp", "—")
                        lineas.append(f"📥 {ts}\n   {sym} @ ${precio}\n   SL: ${sl} | TP: ${tp}")
                    else:
                        motivo = op.get("motivo", "")
                        pnl    = op.get("pnl_pct", "")
                        pnl_str = f" | PnL: {pnl:+.2f}%" if pnl != "" else ""
                        lineas.append(f"📤 {ts}\n   {sym} @ ${precio}{pnl_str}\n   {motivo}")
                telegram("\n\n".join(lineas))
        except Exception as _e:
            telegram(f"Error leyendo historial: {_e}")

    elif texto == "/rendimiento":
        try:
            r = calcular_rendimiento()
            msg = (
                f"📊 RENDIMIENTO\n"
                f"{'═' * 26}\n\n"
                f"🎯 Trading:\n"
                f"  Operaciones cerradas: {r['total_ops']}\n"
                f"  Win rate: {r['wr']:.0f}% ({r['wins']}W / {r['total_ops'] - r['wins']}L)\n"
                f"  PnL realizado: ${r['pnl_total']:+.2f}\n"
                f"  Mejor op: {r['mejor']:+.2f}%\n"
                f"  Peor op: {r['peor']:+.2f}%\n\n"
                f"📊 DCA:\n"
                f"  Compras: {r['dcas']}\n"
                f"  Total invertido: ${r['dca_invertido']:.2f}\n\n"
                f"📈 Bot vs Hold BTC:\n"
                f"  Bot: {r['bot_change']:+.1f}%\n"
                f"  BTC: {r['btc_change']:+.1f}%\n"
            )
            if r["snapshots"]:
                ultimo = r["snapshots"][-1]
                msg += f"\n  Portfolio actual: ${ultimo['total_crypto']:.2f}"

            # Últimas semanas
            semanas = sorted(r["semanas"].items())[-4:]
            if semanas:
                msg += "\n\n📅 PnL por semana:"
                for sem, pnls in semanas:
                    total_sem = sum(pnls)
                    msg += f"\n  {sem}: ${total_sem:+.2f} ({len(pnls)} ops)"

            telegram(msg)
        except Exception as e:
            telegram(f"Error rendimiento: {e}")

    elif texto == "/portfolio":
        try:
            port = obtener_portfolio_total()
            dd = cargar_drawdown_state()
            dd_pct = (1 - port["crypto"]["total"] / dd["max_portfolio"]) * 100 if dd.get("max_portfolio", 0) > 0 else 0

            msg = (
                f"💼 PORTFOLIO TOTAL: ${port['total_usd']:,.2f}\n"
                f"{'─' * 28}\n\n"
                f"🪙 Crypto: ${port['crypto']['total']:.2f}\n"
                f"  USDT: ${port['crypto']['usdt_libre']:.2f}\n"
                f"  Earn: ${port['crypto']['earn']:.2f}"
            )
            for p in port["crypto"]["posiciones"]:
                emoji = "🟢" if p["pnl"] >= 0 else "🔴"
                msg += f"\n  {p['symbol']}: ${p['valor']:.2f} {emoji} {p['pnl']:+.1f}%"

            if ALPACA_KEY:
                msg += f"\n\n📈 Acciones: ${port['alpaca']['total']:,.2f}"
                for p in port["alpaca"]["posiciones"]:
                    emoji = "🟢" if p["pnl"] >= 0 else "🔴"
                    msg += f"\n  {p['symbol']}: ${p['valor']:.2f} {emoji} {p['pnl']:+.1f}%"

            msg += f"\n\n📉 Drawdown: {dd_pct:.1f}% (max: ${dd.get('max_portfolio', 0):.2f})"
            btc_ok = btc_tendencia_alcista()
            msg += f"\n🌡️ BTC macro: {'🟢 BULL' if btc_ok else '🔴 BEAR'}"
            telegram(msg)
        except Exception as e:
            telegram(f"Error portfolio: {e}")

    elif texto == "/acciones":
        if not ALPACA_KEY:
            telegram("Alpaca no configurado.")
            return
        cuenta = alpaca_cuenta()
        posiciones = alpaca_posiciones()
        state = cargar_alpaca_dca_state()
        total_compras = len(state.get("compras", []))
        invertido = sum(c["monto"] for c in state.get("compras", []))
        ultima = state.get("ultima_compra", "nunca")
        if ultima and ultima != "nunca":
            ultima = ultima[:10]
        idx = state.get("siguiente_activo", 0) % len(ALPACA_DCA_ACTIVOS)

        lineas = [f"📈 Alpaca (Paper Trading)\n"
                  f"Cash: ${float(cuenta.get('cash', 0)):,.2f}\n"
                  f"Portfolio: ${float(cuenta.get('portfolio_value', 0)):,.2f}\n"
                  f"DCA: ${ALPACA_DCA_MONTO} cada {ALPACA_DCA_INTERVALO} días\n"
                  f"Compras: {total_compras} | Invertido: ${invertido:.2f}\n"
                  f"Última: {ultima} | Próximo: {ALPACA_DCA_ACTIVOS[idx]}"]
        if posiciones:
            lineas.append("\nPosiciones:")
            for p in posiciones:
                sym = p["symbol"]
                qty = float(p["qty"])
                pnl = float(p.get("unrealized_pl", 0))
                pnl_pct = float(p.get("unrealized_plpc", 0)) * 100
                lineas.append(f"  {sym}: {qty:.4f} | PnL: ${pnl:+.2f} ({pnl_pct:+.1f}%)")
        telegram("\n".join(lineas))

    elif texto == "/dca":
        state = cargar_dca_state()
        total = len(state.get("compras", []))
        invertido = sum(c["monto"] for c in state.get("compras", []))
        ultima = state.get("ultima_compra", "nunca")
        if ultima and ultima != "nunca":
            ultima = ultima[:10]
        idx = state.get("siguiente_activo", 0) % len(DCA_ACTIVOS)
        proximo = DCA_ACTIVOS[idx]
        btc_compras = sum(1 for c in state.get("compras", []) if c["symbol"] == "BTCUSDT")
        eth_compras = sum(1 for c in state.get("compras", []) if c["symbol"] == "ETHUSDT")
        telegram(
            f"📊 DCA Bear Market\n"
            f"Monto: ${DCA_MONTO} cada {DCA_INTERVALO} días\n"
            f"Compras: {total} ({btc_compras} BTC, {eth_compras} ETH)\n"
            f"Total invertido: ${invertido:.2f}\n"
            f"Última compra: {ultima}\n"
            f"Próximo: {proximo}"
        )

    elif texto == "/ayuda":
        telegram(
            "🤖 Comandos disponibles:\n"
            "/portfolio — vista total de inversiones\n"
            "/rendimiento — métricas y WR del bot\n"
            "/estado    — saldo y posición actual\n"
            "/historial — últimas 5 operaciones\n"
            "/dca       — estado del DCA crypto\n"
            "/acciones  — portfolio acciones US\n"
            "/pausar    — detener nuevas operaciones\n"
            "/reanudar  — volver a operar\n"
            "/vender    — cerrar todas las posiciones\n"
            "/vender BTC — cerrar solo BTCUSDT\n"
            "/top       — ver mejores oportunidades\n"
            "/ayuda     — este mensaje"
        )

def enviar_resumen_diario():
    """Resumen diario de operaciones y saldo. Se llama a las 20:00."""
    try:
        hoy   = datetime.now().date().isoformat()
        saldo = obtener_saldo_usdt()
        with open(DATA_FILE) as f:
            hist = json.load(f)

        ops_hoy = [h for h in hist if h.get("timestamp", "").startswith(hoy)]
        compras = [h for h in ops_hoy if "compra" in h.get("tipo", "")]
        ventas  = [h for h in ops_hoy if "venta"  in h.get("tipo", "")]

        pnl_total = 0.0
        for v in ventas:
            pnl_total += v.get("pnl_usdt", 0) or 0

        sym, qty = obtener_posicion_abierta()
        pos_str  = ""
        if sym:
            precio_actual = float(client.get_symbol_ticker(symbol=sym)["price"])
            entradas = [h for h in hist if h.get("symbol") == sym and "compra" in h.get("tipo","")]
            if entradas:
                p_e     = float(entradas[-1]["precio"])
                pnl_pct = (precio_actual - p_e) / p_e * 100
                emoji   = "🟢" if pnl_pct >= 0 else "🔴"
                pos_str = f"\n\n📊 Posición abierta:\n{sym} {emoji} {pnl_pct:+.2f}% (entrada ${p_e:.5f} → actual ${precio_actual:.5f})"

        resumen = (
            f"📅 Resumen del día — {hoy}\n"
            f"{'─'*28}\n"
            f"Compras: {len(compras)} | Ventas: {len(ventas)}\n"
            f"PnL realizado: {pnl_total:+.2f} USDT\n"
            f"Saldo libre: {saldo:.2f} USDT"
            f"{pos_str}"
        )
        telegram(resumen)
    except Exception as e:
        log.warning(f"Error en resumen diario: {e}")

_ultimo_resumen_dia: str = ""      # fecha del último resumen diario
_ultimo_resumen_semana: str = ""   # fecha del último resumen semanal

def obtener_portfolio_total() -> dict:
    """Calcula el portfolio total: Binance (spot + earn + posiciones) + Alpaca."""
    saldo_usdt = obtener_saldo_usdt()
    earn_usdt = obtener_saldo_earn()
    valor_pos = 0
    posiciones_crypto = []
    for sym, qty in obtener_posiciones_abiertas():
        precio = float(client.get_symbol_ticker(symbol=sym)["price"])
        val = qty * precio
        valor_pos += val
        pnl = calcular_pnl(sym, qty)
        posiciones_crypto.append({"symbol": sym, "valor": val, "pnl": pnl})
    total_crypto = saldo_usdt + earn_usdt + valor_pos

    # Alpaca
    total_alpaca = 0
    posiciones_alpaca = []
    if ALPACA_KEY:
        cuenta = alpaca_cuenta()
        if cuenta:
            total_alpaca = float(cuenta.get("portfolio_value", 0))
        for p in alpaca_posiciones():
            posiciones_alpaca.append({
                "symbol": p["symbol"],
                "valor": float(p.get("market_value", 0)),
                "pnl": float(p.get("unrealized_plpc", 0)) * 100
            })

    return {
        "crypto": {"usdt_libre": saldo_usdt, "earn": earn_usdt, "posiciones": posiciones_crypto, "total": total_crypto},
        "alpaca": {"posiciones": posiciones_alpaca, "total": total_alpaca},
        "total_usd": total_crypto + total_alpaca
    }

def enviar_resumen_semanal():
    """Resumen semanal completo. Se llama los domingos a las 20:00."""
    try:
        port = obtener_portfolio_total()
        with open(DATA_FILE) as f:
            hist = json.load(f)

        # Operaciones de la semana
        hace_7d = (datetime.now().timestamp() - 7 * 86400)
        ops_semana = []
        for h in hist:
            ts = h.get("timestamp", "")
            try:
                if datetime.fromisoformat(ts).timestamp() >= hace_7d:
                    ops_semana.append(h)
            except Exception:
                continue

        compras = [h for h in ops_semana if "compra" in h.get("tipo", "")]
        ventas = [h for h in ops_semana if "venta" in h.get("tipo", "")]
        dcas = [h for h in ops_semana if "dca" in h.get("tipo", "")]
        pnl_realizado = sum(v.get("pnl_usdt", 0) or 0 for v in ventas)

        # Mejor y peor operación
        mejor, peor = None, None
        for v in ventas:
            pnl = v.get("pnl_pct", 0) or 0
            if mejor is None or pnl > mejor.get("pnl_pct", 0):
                mejor = v
            if peor is None or pnl < peor.get("pnl_pct", 0):
                peor = v

        dd_state = cargar_drawdown_state()

        resumen = (
            f"📊 RESUMEN SEMANAL\n"
            f"{'═' * 28}\n\n"
            f"💰 Portfolio total: ${port['total_usd']:,.2f}\n\n"
            f"🪙 Crypto (Binance):\n"
            f"  USDT libre: ${port['crypto']['usdt_libre']:.2f}\n"
            f"  En Earn: ${port['crypto']['earn']:.2f}\n"
            f"  Posiciones: ${sum(p['valor'] for p in port['crypto']['posiciones']):.2f}\n"
            f"  Total: ${port['crypto']['total']:.2f}\n\n"
        )

        if ALPACA_KEY:
            resumen += (
                f"📈 Acciones (Alpaca paper):\n"
                f"  Total: ${port['alpaca']['total']:,.2f}\n"
                f"  Posiciones: {len(port['alpaca']['posiciones'])}\n\n"
            )

        resumen += (
            f"📋 Actividad semana:\n"
            f"  Compras: {len(compras)} | Ventas: {len(ventas)} | DCAs: {len(dcas)}\n"
            f"  PnL realizado: ${pnl_realizado:+.2f}\n"
        )

        if mejor:
            resumen += f"  Mejor op: {mejor.get('symbol')} {mejor.get('pnl_pct', 0):+.2f}%\n"
        if peor:
            resumen += f"  Peor op: {peor.get('symbol')} {peor.get('pnl_pct', 0):+.2f}%\n"

        resumen += f"\n📉 Max drawdown: {dd_state.get('max_portfolio', 0):.2f} → actual ${port['crypto']['total']:.2f}"

        telegram(resumen)
        log.info("Resumen semanal enviado")
    except Exception as e:
        log.warning(f"Error resumen semanal: {e}")

def telegram_polling():
    global _tg_offset
    log.info("Telegram polling iniciado.")
    while True:
        try:
            url  = f"https://api.telegram.org/bot{TG_TOKEN}/getUpdates"
            resp = requests.get(url, params={"offset": _tg_offset, "timeout": 25}, timeout=30)
            for upd in resp.json().get("result", []):
                _tg_offset = upd["update_id"] + 1
                msg  = upd.get("message", {})
                text = msg.get("text", "")
                cid  = str(msg.get("chat", {}).get("id", ""))
                if cid == TG_CHAT_ID and text.startswith("/"):
                    log.info(f"Comando Telegram: {text}")
                    manejar_comando(text)
        except Exception as e:
            log.warning(f"Error polling Telegram: {e}")
            time.sleep(5)

# ── Monitoreo de cierre de posición ───────────────────────────────────────────
def verificar_cierre_posicion():
    """Detecta cuando una orden SELL se ejecutó, notifica el resultado y actualiza cooldown/pérdidas."""
    global _sell_orders_prev, _perdidas_consecutivas, _cooldown, _posicion_id
    try:
        ordenes_actuales = {
            o["orderId"]
            for o in client.get_open_orders()
            if o["side"] == "SELL"
        }
        cerradas = _sell_orders_prev - ordenes_actuales
        if cerradas and _sell_orders_prev:
            historial = []
            if os.path.exists(DATA_FILE):
                with open(DATA_FILE) as f:
                    historial = json.load(f)
            simbolos = list({h["symbol"] for h in historial if "symbol" in h})
            for order_id in cerradas:
                try:
                    for sym in simbolos:
                        try:
                            orden = client.get_order(symbol=sym, orderId=order_id)
                            if orden["status"] != "FILLED":
                                continue
                            precio_fill = float(orden["price"]) or float(orden.get("stopPrice", 0))
                            qty         = float(orden["origQty"])
                            tipo        = orden["type"]
                            es_sl       = "STOP" in tipo
                            motivo      = "🛑 SL ejecutado" if es_sl else "🎯 TP alcanzado"

                            entradas = [h for h in historial if h.get("symbol") == sym and "compra" in h.get("tipo","")]
                            pnl_str  = ""
                            if entradas:
                                p_entrada = float(entradas[-1]["precio"])
                                pnl_pct   = ((precio_fill - p_entrada) / p_entrada) * 100
                                pnl_usdt  = qty * (precio_fill - p_entrada)
                                pnl_str   = f"\nPnL: {pnl_pct:+.2f}% ({pnl_usdt:+.2f} USDT)"

                            notificar(f"{motivo}\nPar: {sym} | Precio: ${precio_fill}\nCantidad: {qty}{pnl_str}")
                            venta_data = {"tipo": "venta_real", "symbol": sym,
                                          "precio": precio_fill, "qty": qty,
                                          "motivo": motivo, "orden_id": order_id}
                            if entradas:
                                venta_data["pnl_pct"]  = round(pnl_pct, 4)
                                venta_data["pnl_usdt"] = round(pnl_usdt, 4)
                            pid = _posicion_id.get(sym)
                            if pid:
                                venta_data["posicion_id"] = pid
                                _posicion_id.pop(sym, None)
                            registrar_operacion(venta_data)

                            # Cooldown: no re-entrar este símbolo por COOLDOWN_SEGUNDOS
                            _cooldown[sym] = time.time()
                            log.info(f"Cooldown activado para {sym} por {COOLDOWN_SEGUNDOS//3600}h")

                            # Contador de pérdidas consecutivas
                            if es_sl:
                                _perdidas_consecutivas += 1
                                log.warning(f"Pérdidas consecutivas: {_perdidas_consecutivas}/{PERDIDAS_MAX}")
                            else:
                                _perdidas_consecutivas = 0
                            break
                        except (BinanceAPIException, KeyError):
                            continue
                except Exception as e:
                    log.warning(f"Error chequeando orden cerrada {order_id}: {e}")
        _sell_orders_prev = ordenes_actuales
    except Exception as e:
        log.warning(f"Error en verificar_cierre_posicion: {e}")

# ── Trailing Stop ─────────────────────────────────────────────────────────────
def actualizar_trailing_stop(symbol: str, qty: float):
    """
    Si el precio subió TRAILING_TRIGGER_PCT desde la entrada,
    sube el SL siguiendo el precio (nunca baja). Cancela el OCO y coloca uno nuevo.
    """
    try:
        with open(DATA_FILE) as f:
            historial = json.load(f)
        entradas = [h for h in historial if h.get("symbol") == symbol and "compra" in h.get("tipo","")]
        if not entradas:
            return
        p_entrada     = float(entradas[-1]["precio"])
        precio_actual = float(client.get_symbol_ticker(symbol=symbol)["price"])
        ganancia_pct  = (precio_actual - p_entrada) / p_entrada * 100

        if ganancia_pct < TRAILING_TRIGGER_PCT:
            return  # todavía no alcanzó el umbral para activar trailing

        orders   = client.get_open_orders(symbol=symbol)
        sl_order = next((o for o in orders if "STOP" in o["type"] and o["side"] == "SELL"), None)
        tp_order = next((o for o in orders if o["type"] in ("LIMIT", "LIMIT_MAKER") and o["side"] == "SELL"), None)
        if not sl_order:
            return

        sl_actual  = float(sl_order["stopPrice"])
        klines     = client.get_klines(symbol=symbol, interval="1h", limit=20)
        atr        = calcular_atr(klines)
        dist_sl    = max(atr * TRAILING_DIST_PCT, p_entrada * 0.02)
        nuevo_sl   = precio_actual - dist_sl

        if nuevo_sl <= sl_actual:
            return  # SL nuevo no mejora al actual — no hacer nada

        tp_precio = float(tp_order["price"]) if tp_order else precio_actual * 1.06
        qty_adj   = ajustar_cantidad(symbol, qty)

        # Cancelar OCO actual
        for o in orders:
            try:
                client.cancel_order(symbol=symbol, orderId=o["orderId"])
            except Exception:
                pass
        time.sleep(0.5)

        # Colocar nuevo OCO con SL más alto
        nuevo_sl_str    = ajustar_precio(symbol, nuevo_sl)
        nuevo_sl_lim    = ajustar_precio(symbol, nuevo_sl * 0.999)
        tp_str          = ajustar_precio(symbol, tp_precio)

        API_KEY    = BINANCE_KEY
        API_SECRET = BINANCE_SECRET
        srv        = requests.get("https://api.binance.com/api/v3/time", timeout=5).json()["serverTime"]
        ts         = srv
        params     = (f"symbol={symbol}&side=SELL&quantity={qty_adj}"
                      f"&aboveType=LIMIT_MAKER&abovePrice={tp_str}"
                      f"&belowType=STOP_LOSS_LIMIT&belowStopPrice={nuevo_sl_str}"
                      f"&belowPrice={nuevo_sl_lim}&belowTimeInForce=GTC&timestamp={ts}")
        sig = hmac.new(API_SECRET.encode(), params.encode(), hashlib.sha256).hexdigest()
        r   = requests.post(
            f"https://api.binance.com/api/v3/orderList/oco?{params}&signature={sig}",
            headers={"X-MBX-APIKEY": API_KEY}, timeout=10
        )
        if r.status_code == 200:
            notificar(f"📈 Trailing stop actualizado\n{symbol}\nSL anterior: ${sl_actual} → nuevo: ${nuevo_sl_str}\nGanancia actual: {ganancia_pct:+.2f}%")
            log.info(f"Trailing stop {symbol}: SL {sl_actual} → {nuevo_sl_str} (ganancia {ganancia_pct:+.2f}%)")
        else:
            log.warning(f"Error actualizando trailing stop: {r.text[:200]}")
    except Exception as e:
        log.warning(f"Error en trailing stop: {e}")

# ── Loop principal ────────────────────────────────────────────────────────────
def loop_principal():
    global forzar_venta, bot_pausado

    modo_str = "💰 REAL" if MODO == "real" else "📄 PAPER"
    notificar(
        f"🤖 Claudio Bot iniciado\n"
        f"Modo: {modo_str}\n"
        f"Capital por operación: {int(OPERACION_PCT*100)}% del saldo\n"
        f"Score mínimo: {SCORE_MINIMO}\n"
        f"Comandos: /ayuda"
    )

    while True:
        try:
            # Resumen diario a las 20:00 + semanal los domingos
            global _ultimo_resumen_dia, _ultimo_resumen_semana
            ahora = datetime.now()
            if ahora.hour == 20 and ahora.strftime("%Y-%m-%d") != _ultimo_resumen_dia:
                _ultimo_resumen_dia = ahora.strftime("%Y-%m-%d")
                enviar_resumen_diario()
                registrar_snapshot_diario()
                # Resumen semanal los domingos
                if ahora.weekday() == 6 and ahora.strftime("%Y-%W") != _ultimo_resumen_semana:
                    _ultimo_resumen_semana = ahora.strftime("%Y-%W")
                    enviar_resumen_semanal()

            # Drawdown check
            verificar_drawdown()

            # Detectar si cerró alguna orden (TP/SL ejecutado)
            verificar_cierre_posicion()

            # Trailing stop en todas las posiciones abiertas
            if MODO == "real":
                for sym_ts, qty_ts in obtener_posiciones_abiertas():
                    actualizar_trailing_stop(sym_ts, qty_ts)

            # Venta forzada por Telegram (vende todas las posiciones)
            with estado_lock:
                forzar = forzar_venta
                if forzar:
                    forzar_venta = False

            if forzar:
                posiciones_abiertas = obtener_posiciones_abiertas()
                if posiciones_abiertas:
                    for sym, qty in posiciones_abiertas:
                        vender_posicion(sym, qty, motivo="orden manual /vender")
                else:
                    telegram("No hay posiciones abiertas para vender.")

            # Si está pausado, esperar
            if bot_pausado:
                log.info("Bot pausado, esperando...")
                time.sleep(60)
                continue

            log.info("── Analizando mercado ──")
            oportunidades = analizar_mercado()

            if not oportunidades:
                log.info("Sin oportunidades que pasen todos los filtros.")
                # En bear market, ejecutar DCA en BTC/ETH
                if not btc_tendencia_alcista():
                    ejecutar_dca()
            else:
                mejor = oportunidades[0]
                log.info(f"Oportunidad elegida: {mejor['symbol']} | {mejor['estrategia']} | score={mejor['score']}")

                # Límite de pérdidas consecutivas
                if _perdidas_consecutivas >= PERDIDAS_MAX:
                    if not bot_pausado:
                        bot_pausado = True
                        notificar(f"⚠️ Bot pausado: {_perdidas_consecutivas} pérdidas consecutivas.\nUsá /reanudar para volver a operar.")
                    log.warning(f"Bot pausado por pérdidas consecutivas ({_perdidas_consecutivas})")
                    time.sleep(300)
                    continue

                # Obtener posiciones actuales
                if MODO == "real":
                    posiciones_actuales = obtener_posiciones_abiertas()
                else:
                    wallet = cargar_paper_wallet()
                    posiciones_actuales = [(s, v["qty"]) for s, v in wallet.items() if s != "USDT"]

                simbolos_actuales = {s for s, _ in posiciones_actuales}

                # Si ya tenemos MAX_POSICIONES, evaluar si rotar la peor
                if len(posiciones_actuales) >= MAX_POSICIONES:
                    # Encontrar la posición con peor PnL
                    peor_sym, peor_qty, peor_pnl = None, 0, float("inf")
                    for s, q in posiciones_actuales:
                        pnl = calcular_pnl(s, q)
                        if pnl < peor_pnl:
                            peor_sym, peor_qty, peor_pnl = s, q, pnl
                    # Solo rotar si la peor está negativa Y la nueva es mejor candidata
                    if peor_sym and peor_sym != mejor["symbol"] and peor_pnl < -1.0:
                        log.info(f"Rotando {peor_sym} (PnL {peor_pnl:+.2f}%) → {mejor['symbol']}")
                        vender_posicion(peor_sym, peor_qty, motivo="rotación")
                        time.sleep(3)
                        simbolos_actuales.discard(peor_sym)
                    else:
                        log.info(f"Máx posiciones alcanzado ({MAX_POSICIONES}), sin rotación favorable")
                        time.sleep(120)
                        continue

                # Verificar que la nueva oportunidad no esté ya abierta ni en cooldown
                sym_objetivo = mejor["symbol"]
                if sym_objetivo in simbolos_actuales:
                    log.info(f"{sym_objetivo} ya está en cartera — saltando")
                elif sym_objetivo in _cooldown and time.time() - _cooldown[sym_objetivo] < COOLDOWN_SEGUNDOS:
                    horas = (COOLDOWN_SEGUNDOS - (time.time() - _cooldown[sym_objetivo])) / 3600
                    log.info(f"Cooldown activo para {sym_objetivo}: {horas:.1f}h restantes")
                else:
                    # Abrir nueva posición — sacar de Earn si no alcanza
                    saldo = cargar_paper_wallet()["USDT"] if MODO == "paper" else obtener_saldo_usdt()
                    monto = round(saldo * OPERACION_PCT, 2)
                    if monto < 10 and MODO == "real":
                        en_earn = obtener_saldo_earn()
                        if en_earn > 1:
                            sacar_de_earn(en_earn)
                            time.sleep(3)  # esperar acreditación
                            saldo = obtener_saldo_usdt()
                            monto = round(saldo * OPERACION_PCT, 2)
                    if monto >= 10:
                        comprar(sym_objetivo, monto, mejor["estrategia"],
                                mejor["precio"], mejor.get("razon", ""),
                                atr=mejor.get("atr", 0.0))
                    else:
                        log.info(f"Saldo insuficiente para nueva posición: {saldo:.2f} USDT")

            # Mover USDT idle a Earn
            if MODO == "real":
                auto_earn()

            # DCA acciones US via Alpaca + inverse ETFs en bear
            ejecutar_alpaca_dca()
            ejecutar_alpaca_bear()

        except Exception as e:
            log.exception(f"Error en loop: {e}")

        log.info("Esperando 2 minutos...")
        time.sleep(120)

# ── Entry point ───────────────────────────────────────────────────────────────
if __name__ == "__main__":
    t = threading.Thread(target=telegram_polling, daemon=True)
    t.start()
    loop_principal()
