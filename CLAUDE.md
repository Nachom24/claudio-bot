# Claudio Trading Bot — Contexto para Claude

## Qué es este proyecto
Bot de trading automático para Binance spot. Corre 24/7 en Windows via `iniciar.bat` (loop que reinicia `claudio_bot.py` cada 15s si se cae). El usuario lo monitorea y controla por Telegram.

## Archivos clave
```
claudio_bot.py     — bot principal, todo en un archivo
iniciar.bat        — watchdog que mantiene el bot corriendo
daily_review.py    — revisión diaria automática (Task Scheduler 20:00)
backtest.py        — backtester de estrategias
.env               — configuración y credenciales
.gitignore         — excluye .env, logs/, data/
logs/claudio.log   — log en tiempo real
data/historial.json — registro de operaciones
data/claudio.pid   — PID del proceso del bot (para restart seguro)
data/daily_review.json — historial de revisiones diarias
data/paper_wallet.json — wallet para modo paper
```

## Variables de entorno (.env)
| Variable | Descripción | Default |
|---|---|---|
| `MODO` | `real` o `paper` | `paper` |
| `OPERACION_PCT` | % del saldo USDT por operación | `0.50` |
| `RIESGO_PCT` | % de riesgo para SL (fallback si ATR falla) | `0.03` |
| `SCORE_MINIMO` | Score mínimo para considerar oportunidad | `100` |
| `COOLDOWN_HORAS` | Horas de cooldown por símbolo post-cierre | `4` |
| `PERDIDAS_MAX` | SL consecutivos antes de auto-pausar | `3` |
| `TRAILING_TRIGGER_PCT` | % de ganancia para activar trailing stop | `3.0` |
| `TRAILING_DIST_PCT` | Multiplicador ATR para distancia del trailing SL | `1.5` |

## Arquitectura del bot

### Loop principal (cada 5 minutos)
1. `verificar_cierre_posicion()` — detecta si se ejecutó TP o SL
2. Check de venta forzada por Telegram (`/vender`)
3. Check de pausa (`/pausar`)
4. `analizar_mercado()` — escanea todos los pares USDT en Binance
5. Lógica de rotación / apertura de posición

### Estrategias de entrada
- **caida+rebote** — caída >4% con rebote desde mínimo, RSI<55
- **breakout** — precio cerca del máximo 24h con volumen, MACD positivo, tendencia 4h alcista
- **momentum** — cambio >3% con muchos trades, RSI>45, MACD positivo, tendencia 4h alcista
- **acumulacion** — lateralización con alto volumen, precio cerca de la media de Bollinger

### Confirmación técnica (1h)
- RSI, MACD, Bollinger Bands
- ATR para SL/TP dinámico: `SL = 1.5×ATR` (mín 2%), `TP = 3×ATR` (RR 1:2)
- Filtro tendencia 4h (EMA20): solo para momentum y breakout

### Protecciones activas
- **Cooldown por símbolo**: 4h después de cerrar una posición en ese símbolo
- **No rotar si PnL > 1%**: mantiene la posición ganadora
- **Auto-pausa**: tras 3 SL consecutivos → bot se pausa y notifica por Telegram
- **Reset con /reanudar**: también resetea el contador de pérdidas

### Órdenes de protección
Usa OCO (One Cancels the Other) via API directa:
```
POST /api/v3/orderList/oco
side=SELL, aboveType=LIMIT_MAKER (TP), belowType=STOP_LOSS_LIMIT (SL)
```
La librería `python-binance` tiene el método `order_oco_sell` obsoleto — hay que usar requests directos con firma HMAC.

## Estado de la cuenta (última vez revisado: 2026-03-23)
- Capital inicial: ~99 USDT
- Posición activa: 1825 NIGHT con OCO (SL: 0.04586 / TP: 0.05012)
- USDT libre: ~12.44 (no suficiente para nueva operación hasta que cierre NIGHT)
- BTC dust: 0.00000954 BTC (residuo sin valor real, ignorado por el bot)

## Comandos Telegram disponibles
`/estado` `/pausar` `/reanudar` `/vender` `/top` `/ayuda`

## Cómo reiniciar el bot
```bash
taskkill /F /IM python.exe
# iniciar.bat lo levanta solo en ~15 segundos
```

## Cómo verificar que está corriendo
```bash
tasklist | grep python
tail -20 logs/claudio.log
```

## Historial de mejoras implementadas
1. Fix `obtener_posicion_abierta()` — ahora detecta coins bloqueadas en OCO/SL
2. Fix BTC dust — umbral subido a $10 para ignorar residuos
3. Notificación automática al ejecutarse TP o SL
4. ATR dinámico para SL/TP (en lugar de % fijo)
5. No rotación de posiciones ganadoras (PnL > 1%)
6. Filtro tendencia 4h (EMA20) para momentum y breakout
7. Cooldown 4h por símbolo post-cierre
8. Auto-pausa tras 3 pérdidas consecutivas
9. Trailing stop — sube SL automáticamente cuando la posición supera +3%
10. `/estado` mejorado — muestra entrada, precio actual, PnL%, SL y TP activos
11. Ciclo reducido a 2 minutos
12. historial.json se crea automáticamente al iniciar
13. Fix registrar_operacion — SL/TP guardados como float + qty incluida
14. `/historial` — últimas 5 operaciones por Telegram
15. Resumen diario automático a las 20:00 por Telegram
16. 2 posiciones simultáneas (MAX_POSICIONES=2, OPERACION_PCT=0.30)
17. posicion_id — vincula compra↔venta en historial para multi-posición
18. /vender SYMBOL — cierra solo una posición específica por Telegram
19. Breakout desactivada — WR 27% en backtest 90d
20. Backtest corregido — `next_entry` evita señales solapadas en el mismo símbolo
21. PID file (`data/claudio.pid`) — permite matar solo el proceso del bot, no todos los python.exe
22. Fix `verificar_cierre_posicion` — `break` → `continue` cuando status ≠ FILLED (antes cortaba búsqueda prematuramente)
23. Fix `bare except:` → `except Exception:` en 5 lugares — ya no traga KeyboardInterrupt/SystemExit
24. Escritura atómica en `registrar_operacion` y `guardar_paper_wallet` — escribe a .tmp y renombra
25. MCP Server Binance (`~/.claude/mcp/binance_mcp.py`) — 11 herramientas para consulta directa
26. Revisión diaria automática (`daily_review.py`) — Task Scheduler 20:00 → resumen por Telegram
27. Git inicializado + reglas de autonomía en CLAUDE.md

## Resultados backtest (últimos resultados: 90 días, top 10 pares)
| Config | Señales | Win rate | PnL medio |
|---|---|---|---|
| Original (con acumulación) | 2076 | 34% | -0.16% |
| Sin acumulación (30d) | 504 | 45% | -0.04% momentum |
| **Sin breakout ni acumulación (90d, sin solapamiento)** | **327** | **36%** | **-0.55%** |

- Acumulación desactivada — WR 30%, drag principal
- Breakout desactivada — WR 27% en 90d, peor que momentum
- USD1USDT y stablecoins ($0.95-$1.05) filtradas
- caida+rebote: RSI < 40, rebote > 20%
- RR 1:2 (confirmado óptimo vs 1:2.5 que empeoró)
- Backtest con `next_entry` — evita señales solapadas en el mismo símbolo
- El 30d mostraba 45% WR por sesgo de período favorable
- WR 36% con RR 1:2: breakeven teórico 33.3% → margen muy estrecho
- Las 5 mejores ops son todas del crash del 5-feb-2026 (evento excepcional)

## Pendiente / Ideas a futuro
- Subir SCORE_MINIMO (actualmente 100) para filtrar señales de baja calidad — backtest no aplica score
- Analizar solo momentum (41% WR) — caida+rebote tiene muchos falsos positivos en tendencia bajista
- Filtro adicional: solo operar cuando BTC está en tendencia alcista (EMA semanal)

## Reglas de autonomía para Claude

### Actuar SIN preguntar (reversible / bajo riesgo)
- **Bug evidente en el código** → fixear y reiniciar el bot
- **Error de sintaxis** → corregir y reiniciar
- **Bot caído sin razón** → reiniciar via `taskkill /F /IM python.exe`
- **Optimizar logs o formateo** → aplicar directo
- **Agregar métricas al historial** → aplicar directo
- **Ajustar SCORE_MINIMO** entre 50-200 → aplicar directo
- **Agregar filtros técnicos nuevos** (RSI, MACD, EMA) → aplicar y testear
- **Mejorar hooks o scripts auxiliares** → aplicar directo

### Actuar CON aviso breve (medio riesgo)
- **Activar/desactivar una estrategia** → hacerlo y avisar por qué
- **Cambiar OPERACION_PCT o RIESGO_PCT** → hacerlo y avisar
- **Cambiar lógica de SL/TP** → hacerlo y avisar el impacto
- **Rotar de 1 a 2 posiciones o viceversa** → hacerlo y avisar

### Preguntar ANTES (alto riesgo / irreversible)
- **Cambiar MODO de paper a real o viceversa**
- **Ejecutar órdenes manuales en Binance**
- **Borrar historial o datos**
- **Cambiar credenciales o API keys**

### Criterios de rendimiento (guías para decisiones)
- **Win rate < 30% en últimas 20 ops** → considerar pausar estrategia, avisar
- **3+ SL consecutivos** → el bot se auto-pausa (ya implementado), revisar si hay patrón
- **Score promedio de operaciones ganadoras vs perdedoras** → usar para ajustar SCORE_MINIMO
- **Si BTC cae >5% en 24h** → considerar subir SCORE_MINIMO temporalmente
- **Si una estrategia tiene WR < 25% en 30 ops** → desactivarla y avisar

### Ante errores del bot
- **API error (timeout, rate limit)** → no tocar, el bot reintenta solo
- **Error de lógica (excepción en el log)** → diagnosticar, fixear, reiniciar
- **Bot en loop de "saldo insuficiente"** → es normal si todo el capital está en posición, no hacer nada
- **OCO rechazada por Binance** → revisar parámetros de precio (tickSize, minNotional)

## Notas importantes
- El bot corre en **modo REAL** sobre Binance
- Nunca modificar órdenes activas sin cancelar primero (Binance rechaza edición)
- El `historial.json` usa escritura atómica (write→tmp→rename) para evitar corrupción
- Bug fijo: `verificar_cierre_posicion` ahora busca correctamente entre todos los símbolos
- Siempre verificar sintaxis con `python -c "import ast; ast.parse(open('claudio_bot.py').read())"` antes de reiniciar
