#!/usr/bin/env python3
"""
Revisión diaria automática de Claudio Bot.
Analiza logs, historial, métricas y manda resumen por Telegram.
Se ejecuta vía Task Scheduler a las 20:00 todos los días.
"""
import os, json, re, requests
from datetime import datetime, timedelta
from collections import Counter
from dotenv import load_dotenv

BASE_DIR = os.path.dirname(os.path.abspath(__file__))
load_dotenv(os.path.join(BASE_DIR, ".env"))

TG_TOKEN = os.getenv("TELEGRAM_TOKEN")
TG_CHAT_ID = os.getenv("TELEGRAM_CHAT_ID")
LOG_FILE = os.path.join(BASE_DIR, "logs", "claudio.log")
HISTORIAL_FILE = os.path.join(BASE_DIR, "data", "historial.json")
REVIEW_FILE = os.path.join(BASE_DIR, "data", "daily_review.json")


def telegram(msg: str):
    try:
        requests.post(
            f"https://api.telegram.org/bot{TG_TOKEN}/sendMessage",
            data={"chat_id": TG_CHAT_ID, "text": msg, "parse_mode": "Markdown"},
            timeout=10,
        )
    except Exception as e:
        print(f"Telegram falló: {e}")


def analizar_log_24h():
    """Analiza las últimas 24h del log buscando errores y patrones."""
    errores = []
    warnings = []
    reinicios = 0
    saldo_insuficiente = 0
    rotaciones = 0
    hace_24h = datetime.now() - timedelta(hours=24)

    try:
        with open(LOG_FILE, encoding="utf-8", errors="ignore") as f:
            for line in f:
                # Parsear timestamp
                match = re.match(r"(\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2})", line)
                if not match:
                    continue
                try:
                    ts = datetime.strptime(match.group(1), "%Y-%m-%d %H:%M:%S")
                except ValueError:
                    continue
                if ts < hace_24h:
                    continue

                if "[ERROR]" in line:
                    errores.append(line.strip()[-120:])
                elif "[WARNING]" in line:
                    warnings.append(line.strip()[-120:])
                if "Saldo insuficiente" in line:
                    saldo_insuficiente += 1
                if "Rotando de" in line:
                    rotaciones += 1
                if "Bot iniciado" in line:
                    reinicios += 1
    except FileNotFoundError:
        return {"errores": ["Log no encontrado"], "warnings": [], "reinicios": 0,
                "saldo_insuficiente": 0, "rotaciones": 0}

    return {
        "errores": errores[-10:],  # últimos 10
        "warnings": warnings[-5:],
        "reinicios": reinicios,
        "saldo_insuficiente": saldo_insuficiente,
        "rotaciones": rotaciones,
    }


def analizar_historial():
    """Calcula métricas del historial de operaciones."""
    try:
        with open(HISTORIAL_FILE, encoding="utf-8") as f:
            historial = json.load(f)
    except (FileNotFoundError, json.JSONDecodeError):
        return {"total_ops": 0, "mensaje": "Sin historial"}

    if not historial:
        return {"total_ops": 0, "mensaje": "Historial vacío"}

    hace_7d = (datetime.now() - timedelta(days=7)).isoformat()
    hace_30d = (datetime.now() - timedelta(days=30)).isoformat()

    compras = [op for op in historial if "compra" in op.get("tipo", "")]
    ventas_tp = [op for op in historial if op.get("tipo") == "venta_tp"]
    ventas_sl = [op for op in historial if op.get("tipo") == "venta_sl"]
    ventas_total = len(ventas_tp) + len(ventas_sl)

    # Win rate global
    wr_global = (len(ventas_tp) / ventas_total * 100) if ventas_total > 0 else 0

    # Win rate últimos 7 días
    ops_7d = [op for op in historial if op.get("timestamp", "") >= hace_7d]
    tp_7d = sum(1 for op in ops_7d if op.get("tipo") == "venta_tp")
    sl_7d = sum(1 for op in ops_7d if op.get("tipo") == "venta_sl")
    ventas_7d = tp_7d + sl_7d
    wr_7d = (tp_7d / ventas_7d * 100) if ventas_7d > 0 else 0

    # Por estrategia
    por_estrategia = {}
    for op in historial:
        est = op.get("estrategia", "desconocida")
        if est not in por_estrategia:
            por_estrategia[est] = {"compras": 0, "tp": 0, "sl": 0}
        if "compra" in op.get("tipo", ""):
            por_estrategia[est]["compras"] += 1
        elif op.get("tipo") == "venta_tp":
            por_estrategia[est]["tp"] += 1
        elif op.get("tipo") == "venta_sl":
            por_estrategia[est]["sl"] += 1

    # Última operación
    ultima = historial[-1]

    return {
        "total_ops": len(historial),
        "compras": len(compras),
        "tp": len(ventas_tp),
        "sl": len(ventas_sl),
        "wr_global": round(wr_global, 1),
        "wr_7d": round(wr_7d, 1),
        "ops_7d": len(ops_7d),
        "ventas_7d": ventas_7d,
        "por_estrategia": por_estrategia,
        "ultima_op": {
            "tipo": ultima.get("tipo"),
            "symbol": ultima.get("symbol"),
            "timestamp": ultima.get("timestamp"),
        },
    }


def generar_alertas(log_info, hist_info):
    """Genera alertas basadas en las métricas."""
    alertas = []

    # Errores en el log
    if log_info["errores"]:
        alertas.append(f"!! {len(log_info['errores'])} errores en últimas 24h")

    # Win rate bajo
    if hist_info.get("ventas_7d", 0) >= 5 and hist_info.get("wr_7d", 100) < 30:
        alertas.append(f"!! WR 7d muy bajo: {hist_info['wr_7d']}% ({hist_info['ventas_7d']} ops)")

    # Muchas rotaciones (señal de indecisión)
    if log_info["rotaciones"] > 20:
        alertas.append(f"!! {log_info['rotaciones']} rotaciones en 24h — posible indecisión")

    # Muchos reinicios
    if log_info["reinicios"] > 5:
        alertas.append(f"!! {log_info['reinicios']} reinicios en 24h — posible inestabilidad")

    # Estrategia underperforming
    for est, data in hist_info.get("por_estrategia", {}).items():
        total = data["tp"] + data["sl"]
        if total >= 10:
            wr = data["tp"] / total * 100
            if wr < 25:
                alertas.append(f"!! Estrategia '{est}' WR={wr:.0f}% en {total} ops — considerar desactivar")

    return alertas


def guardar_review(log_info, hist_info, alertas):
    """Guarda el review en daily_review.json (append al array)."""
    review = {
        "fecha": datetime.now().isoformat()[:19],
        "log": {
            "errores": len(log_info["errores"]),
            "warnings": len(log_info["warnings"]),
            "reinicios": log_info["reinicios"],
            "rotaciones": log_info["rotaciones"],
        },
        "metricas": {
            "total_ops": hist_info.get("total_ops", 0),
            "wr_global": hist_info.get("wr_global"),
            "wr_7d": hist_info.get("wr_7d"),
            "ops_7d": hist_info.get("ops_7d", 0),
        },
        "alertas": alertas,
    }

    # Leer reviews existentes o crear array
    reviews = []
    try:
        if os.path.exists(REVIEW_FILE):
            with open(REVIEW_FILE, encoding="utf-8") as f:
                reviews = json.load(f)
                if not isinstance(reviews, list):
                    reviews = [reviews]
    except (json.JSONDecodeError, Exception):
        reviews = []

    reviews.append(review)
    # Mantener solo últimos 30 días
    reviews = reviews[-30:]

    with open(REVIEW_FILE, "w", encoding="utf-8") as f:
        json.dump(reviews, f, indent=2, ensure_ascii=False)

    return review


def main():
    print(f"[{datetime.now():%Y-%m-%d %H:%M}] Ejecutando revisión diaria...")

    log_info = analizar_log_24h()
    hist_info = analizar_historial()
    alertas = generar_alertas(log_info, hist_info)
    review = guardar_review(log_info, hist_info, alertas)

    # Armar mensaje Telegram
    lines = ["*Claudio — Revisión Diaria*", f"_{datetime.now():%Y-%m-%d %H:%M}_", ""]

    # Métricas
    if hist_info.get("total_ops", 0) > 0:
        lines.append(f"*Operaciones:* {hist_info['total_ops']} total")
        lines.append(f"  TP: {hist_info.get('tp', 0)} | SL: {hist_info.get('sl', 0)} | WR: {hist_info.get('wr_global', 'N/A')}%")
        if hist_info.get("ventas_7d", 0) > 0:
            lines.append(f"  7d: {hist_info['ops_7d']} ops, WR {hist_info['wr_7d']}%")
    else:
        lines.append("Sin operaciones registradas")

    lines.append("")

    # Log 24h
    lines.append(f"*Log 24h:* {len(log_info['errores'])} errores, {log_info['rotaciones']} rotaciones, {log_info['reinicios']} reinicios")

    # Alertas
    if alertas:
        lines.append("")
        lines.append("*ALERTAS:*")
        for a in alertas:
            lines.append(f"  {a}")
    else:
        lines.append("\nSin alertas")

    msg = "\n".join(lines)
    telegram(msg)
    print(f"Review completado. {len(alertas)} alertas.")


if __name__ == "__main__":
    main()
