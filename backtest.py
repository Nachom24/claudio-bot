"""
Backtest de Claudio Bot
-----------------------
Descarga velas históricas de Binance (últimos N días) y simula
las estrategias sobre datos reales. Muestra señales generadas,
tasa de acierto y PnL simulado.

Uso:
    python backtest.py                  # últimos 30 días, top 10 pares por volumen
    python backtest.py --dias 60        # últimos 60 días
    python backtest.py --symbol BTCUSDT # solo un par
"""

import os, sys, argparse, time
from datetime import datetime, timedelta
from dotenv import load_dotenv
import requests
from binance.client import Client

load_dotenv()
client = Client(os.getenv("BINANCE_API_KEY"), os.getenv("BINANCE_API_SECRET"))
srv    = requests.get("https://api.binance.com/api/v3/time", timeout=5).json()["serverTime"]
client.timestamp_offset = srv - int(time.time() * 1000)

# ── Parámetros ─────────────────────────────────────────────────────────────────
RIESGO_PCT        = float(os.getenv("RIESGO_PCT", 0.03))
TRAILING_TRIGGER  = float(os.getenv("TRAILING_TRIGGER_PCT", 3.0))
SCORE_MINIMO      = float(os.getenv("SCORE_MINIMO", 200))
COMISION          = 0.001   # 0.1% por lado (Binance spot estándar)

# ── Indicadores (copiados del bot) ─────────────────────────────────────────────
def ema_serie(closes, periodo):
    k = 2 / (periodo + 1)
    emas = [closes[0]]
    for p in closes[1:]:
        emas.append(p * k + emas[-1] * (1 - k))
    return emas

def calcular_rsi(closes, periodo=14):
    if len(closes) < periodo + 1:
        return 50.0
    deltas = [closes[i] - closes[i-1] for i in range(1, len(closes))]
    gains  = [max(d, 0) for d in deltas]
    losses = [max(-d, 0) for d in deltas]
    ag = sum(gains[-periodo:]) / periodo
    al = sum(losses[-periodo:]) / periodo
    return 50.0 if al == 0 else 100 - (100 / (1 + ag / al))

def calcular_macd(closes):
    if len(closes) < 35:
        return 0, 0, 0
    e12  = ema_serie(closes, 12)
    e26  = ema_serie(closes, 26)
    macd = [e12[i] - e26[i] for i in range(len(e26))]
    sig  = ema_serie(macd, 9)
    return macd[-1], sig[-1], macd[-1] - sig[-1]

def calcular_atr(klines, periodo=14):
    if len(klines) < periodo + 1:
        return 0
    trs = []
    for i in range(1, len(klines)):
        h, l, c = float(klines[i][2]), float(klines[i][3]), float(klines[i-1][4])
        trs.append(max(h - l, abs(h - c), abs(l - c)))
    return sum(trs[-periodo:]) / periodo

def tendencia_4h_alcista(klines_4h):
    closes = [float(k[4]) for k in klines_4h]
    if len(closes) < 20:
        return True
    ema20 = ema_serie(closes, 20)
    return closes[-1] > ema20[-1]

# ── Obtener datos históricos ────────────────────────────────────────────────────
def get_klines_historico(symbol, interval, dias):
    """Descarga todas las velas del período usando paginación."""
    fin    = int(time.time() * 1000)
    inicio = fin - dias * 24 * 3600 * 1000
    todas  = []
    while inicio < fin:
        batch = client.get_klines(symbol=symbol, interval=interval,
                                  startTime=inicio, endTime=fin, limit=1000)
        if not batch:
            break
        todas.extend(batch)
        inicio = int(batch[-1][0]) + 1
    return todas

# ── Simular una operación ───────────────────────────────────────────────────────
def simular_operacion(klines_1h, idx_entrada, atr, estrategia):
    """
    Dada la vela de entrada y el ATR, simula la evolución de la posición
    vela a vela hasta que toca SL, TP, o se acaban los datos.
    Retorna dict con resultado.
    """
    p_entrada = float(klines_1h[idx_entrada][4])  # close de la vela de señal
    sl_dist   = max(atr * 1.5, p_entrada * 0.02)
    sl        = p_entrada - sl_dist
    tp        = p_entrada + sl_dist * 2

    for i in range(idx_entrada + 1, min(idx_entrada + 72, len(klines_1h))):  # máx 72h
        high = float(klines_1h[i][2])
        low  = float(klines_1h[i][3])

        # Trailing: si sube TRAILING_TRIGGER%, subir SL
        close_actual = float(klines_1h[i][4])
        ganancia_pct = (close_actual - p_entrada) / p_entrada * 100
        if ganancia_pct >= TRAILING_TRIGGER:
            nuevo_sl = close_actual - atr * 1.5
            if nuevo_sl > sl:
                sl = nuevo_sl

        if low <= sl:
            pnl_pct = (sl - p_entrada) / p_entrada * 100 - COMISION * 200
            return {"resultado": "SL", "pnl_pct": round(pnl_pct, 2),
                    "duracion_h": i - idx_entrada, "estrategia": estrategia}
        if high >= tp:
            pnl_pct = (tp - p_entrada) / p_entrada * 100 - COMISION * 200
            return {"resultado": "TP", "pnl_pct": round(pnl_pct, 2),
                    "duracion_h": i - idx_entrada, "estrategia": estrategia}

    # Sin resolver en 72h → cerrar al último precio
    p_cierre = float(klines_1h[min(idx_entrada + 71, len(klines_1h)-1)][4])
    pnl_pct  = (p_cierre - p_entrada) / p_entrada * 100 - COMISION * 200
    return {"resultado": "TIMEOUT", "pnl_pct": round(pnl_pct, 2),
            "duracion_h": 72, "estrategia": estrategia}

# ── Evaluar señales en un símbolo ──────────────────────────────────────────────
def btc_macro_alcista(klines_btc_1w, fecha_ms):
    """Verifica si BTC estaba sobre EMA20 semanal en una fecha dada."""
    velas_antes = [k for k in klines_btc_1w if int(k[0]) <= fecha_ms]
    if len(velas_antes) < 21:
        return True
    closes = [float(k[4]) for k in velas_antes]
    ema20 = ema_serie(closes, 20)
    return closes[-1] > ema20[-1]

def backtest_symbol(symbol, klines_1h, klines_4h, klines_btc_1w=None):
    resultados  = []
    ventana     = 50   # velas necesarias para indicadores
    next_entry  = 0    # índice mínimo para la próxima entrada (simula cooldown/posición abierta)

    for i in range(ventana, len(klines_1h) - 72):
        if i < next_entry:
            continue

        k_ventana = klines_1h[i - ventana: i + 1]
        closes    = [float(k[4]) for k in k_ventana]

        precio           = closes[-1]

        # Filtrar stablecoins disfrazadas
        if 0.95 <= precio <= 1.05:
            continue

        # Filtro BTC macro: solo operar si BTC está en tendencia alcista
        if klines_btc_1w:
            fecha_ms = int(klines_1h[i][0])
            if not btc_macro_alcista(klines_btc_1w, fecha_ms):
                continue

        rsi              = calcular_rsi(closes)
        _, _, histo      = calcular_macd(closes)
        atr              = calcular_atr(k_ventana)
        high24           = max(float(k[2]) for k in k_ventana[-24:])
        low24            = min(float(k[3]) for k in k_ventana[-24:])
        cambio_24h       = (precio - closes[-24]) / closes[-24] * 100 if len(closes) >= 24 else 0
        tendencia_ok     = tendencia_4h_alcista(klines_4h[:i]) if len(klines_4h) > 20 else True

        estrategia = None
        score = 0

        # Breakout — desactivada (WR 27%)
        # Caída + Rebote — desactivada (falsos positivos en tendencia bajista)
        # Acumulación — desactivada (WR 30%)

        # Solo Momentum
        if cambio_24h > 3 and rsi > 45 and histo > 0 and tendencia_ok and rsi < 72:
            # Simular score (usando trades estimado de volumen como proxy)
            vol_proxy = float(klines_1h[i][5])  # volume
            score = cambio_24h * (vol_proxy / 10_000)
            estrategia = "momentum"

        if estrategia and score >= SCORE_MINIMO:
            res = simular_operacion(klines_1h, i, atr, estrategia)
            res["symbol"]  = symbol
            res["fecha"]   = datetime.fromtimestamp(int(klines_1h[i][0]) / 1000).strftime("%Y-%m-%d %H:%M")
            res["precio"]  = round(precio, 6)
            res["score"]   = round(score, 1)
            resultados.append(res)
            # Avanzar hasta después del cierre de esta operación (evita señales solapadas)
            next_entry = i + res["duracion_h"] + 1

    return resultados

# ── Main ───────────────────────────────────────────────────────────────────────
def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--dias",   type=int, default=30)
    parser.add_argument("--symbol", type=str, default=None)
    args = parser.parse_args()

    if args.symbol:
        simbolos = [args.symbol.upper()]
    else:
        # Top 10 pares USDT por volumen (excluye stablecoins y leveraged)
        print("Obteniendo top pares por volumen...")
        tickers = client.get_ticker()
        usdt = [t for t in tickers if t["symbol"].endswith("USDT")
                and not any(x in t["symbol"] for x in ["UP","DOWN","BULL","BEAR","BUSD","USDC","DAI","TUSD"])]
        usdt.sort(key=lambda x: float(x["quoteVolume"]), reverse=True)
        simbolos = [t["symbol"] for t in usdt[:10]]

    print(f"\nBacktest — últimos {args.dias} días | {len(simbolos)} pares\n")

    todos_resultados = []

    # Descargar BTC semanal para filtro macro
    print("  Descargando BTC semanal para filtro macro...", flush=True)
    klines_btc_1w = get_klines_historico("BTCUSDT", "1w", args.dias + 200)

    for sym in simbolos:
        print(f"  Descargando {sym}...", end=" ", flush=True)
        try:
            klines_1h = get_klines_historico(sym, "1h", args.dias + 5)
            klines_4h = get_klines_historico(sym, "4h", args.dias + 10)
            resultados = backtest_symbol(sym, klines_1h, klines_4h, klines_btc_1w)
            todos_resultados.extend(resultados)
            wins = sum(1 for r in resultados if r["pnl_pct"] > 0)
            print(f"{len(resultados)} señales | {wins} wins")
        except Exception as e:
            print(f"ERROR: {e}")

    if not todos_resultados:
        print("\nSin señales en el período.")
        return

    # ── Resultados globales ──
    total    = len(todos_resultados)
    wins     = [r for r in todos_resultados if r["pnl_pct"] > 0]
    losses   = [r for r in todos_resultados if r["pnl_pct"] <= 0]
    pnl_prom = sum(r["pnl_pct"] for r in todos_resultados) / total
    pnl_wins = sum(r["pnl_pct"] for r in wins) / len(wins) if wins else 0
    pnl_loss = sum(r["pnl_pct"] for r in losses) / len(losses) if losses else 0
    winrate  = len(wins) / total * 100
    dur_prom = sum(r["duracion_h"] for r in todos_resultados) / total

    print(f"\n{'═'*50}")
    print(f"  RESULTADOS GLOBALES ({args.dias} días)")
    print(f"{'═'*50}")
    print(f"  Señales totales : {total}")
    print(f"  Win rate        : {winrate:.1f}%  ({len(wins)}W / {len(losses)}L)")
    print(f"  PnL promedio    : {pnl_prom:+.2f}%")
    print(f"  Ganancia media  : {pnl_wins:+.2f}%")
    print(f"  Pérdida media   : {pnl_loss:+.2f}%")
    print(f"  Duración media  : {dur_prom:.0f}h")

    # ── Por estrategia ──
    estrategias = sorted(set(r["estrategia"] for r in todos_resultados))
    print(f"\n{'─'*50}")
    print(f"  POR ESTRATEGIA")
    print(f"{'─'*50}")
    for est in estrategias:
        sub     = [r for r in todos_resultados if r["estrategia"] == est]
        w       = sum(1 for r in sub if r["pnl_pct"] > 0)
        pnl_e   = sum(r["pnl_pct"] for r in sub) / len(sub)
        wr_e    = w / len(sub) * 100
        print(f"  {est:<15} {len(sub):>3} señales | WR: {wr_e:.0f}% | PnL medio: {pnl_e:+.2f}%")

    # ── Mejores y peores ──
    todos_resultados.sort(key=lambda x: x["pnl_pct"], reverse=True)
    print(f"\n{'─'*50}")
    print(f"  TOP 5 OPERACIONES")
    print(f"{'─'*50}")
    for r in todos_resultados[:5]:
        print(f"  {r['fecha']}  {r['symbol']:<14} {r['estrategia']:<15} {r['pnl_pct']:+.2f}%  ({r['resultado']})")

    print(f"\n{'─'*50}")
    print(f"  PEORES 5 OPERACIONES")
    print(f"{'─'*50}")
    for r in todos_resultados[-5:]:
        print(f"  {r['fecha']}  {r['symbol']:<14} {r['estrategia']:<15} {r['pnl_pct']:+.2f}%  ({r['resultado']})")

    print(f"\n{'═'*50}\n")

if __name__ == "__main__":
    main()
