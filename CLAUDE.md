# Claudio Trading Bot — Contexto para Claude

## Qué es este proyecto
Bot de inversión automático multi-plataforma. Opera en Binance spot (modo real) y Alpaca (paper trading acciones US). Corre 24/7 en Windows via `iniciar.bat`. Monitoreo y control por Telegram.

## Archivos clave
```
claudio_bot.py     — bot principal, todo en un archivo
iniciar.bat        — watchdog que mantiene el bot corriendo
daily_review.py    — revisión diaria automática (Task Scheduler 20:00)
backtest.py        — backtester con filtro BTC macro + SCORE_MINIMO
.env               — configuración y credenciales (Binance + Alpaca)
.gitignore         — excluye .env, logs/, data/
logs/claudio.log   — log en tiempo real
data/historial.json      — registro de todas las operaciones
data/claudio.pid         — PID del proceso del bot
data/dca_state.json      — estado DCA crypto (última compra, siguiente activo)
data/alpaca_dca_state.json — estado DCA acciones + inverse ETFs
data/drawdown_state.json — max portfolio y estado drawdown
data/rendimiento.json    — snapshots diarios para tracking
data/daily_review.json   — historial de revisiones diarias
data/paper_wallet.json   — wallet para modo paper
```

## Variables de entorno (.env)
| Variable | Descripción | Valor actual |
|---|---|---|
| `MODO` | `real` o `paper` | `real` |
| `OPERACION_PCT` | % del saldo USDT por operación | `0.50` |
| `RIESGO_PCT` | % de riesgo para SL (fallback si ATR falla) | `0.03` |
| `SCORE_MINIMO` | Score mínimo para considerar oportunidad | `200` |
| `COOLDOWN_HORAS` | Horas de cooldown por símbolo post-cierre | `4` |
| `PERDIDAS_MAX` | SL consecutivos antes de auto-pausar | `3` |
| `TRAILING_TRIGGER_PCT` | % de ganancia para activar trailing stop | `3.0` |
| `TRAILING_DIST_PCT` | Multiplicador ATR para distancia del trailing SL | `1.5` |
| `DCA_MONTO` | USDT base por compra DCA crypto | `6` |
| `DCA_INTERVALO` | Días entre compras DCA | `2` |
| `ALPACA_DCA_MONTO` | USD por compra DCA acciones | `50` |
| `ALPACA_DCA_INTERVALO` | Días entre compras Alpaca | `7` |
| `ALPACA_BEAR_MONTO` | USD por compra inverse ETFs | `25` |
| `MAX_DRAWDOWN_PCT` | % máximo de drawdown antes de pausar | `15` |

## Arquitectura del bot

### Loop principal (cada 2 minutos)
1. Resumen diario (20:00) + semanal (domingos 20:00) + snapshot rendimiento
2. `verificar_drawdown()` — pausa si drawdown > 15%
3. `verificar_cierre_posicion()` — detecta TP/SL ejecutados
4. Trailing stop en posiciones abiertas
5. Check venta forzada / pausa por Telegram
6. `analizar_mercado()` — filtro BTC macro → escaneo → confirmación técnica
7. Si no hay oportunidades en bear market → `ejecutar_dca()` (value averaging)
8. `ejecutar_alpaca_dca()` + `ejecutar_alpaca_bear()` — acciones US
9. `auto_earn()` — mueve USDT idle a Flexible Earn

### Estrategia activa: Solo Momentum
- **momentum** — cambio >3%, trades >3000, volumen >800k, RSI 45-72, MACD positivo, tendencia 4h alcista
- Breakout, caida+rebote, acumulación: **desactivadas** (WR bajo en backtest)

### Filtros de entrada
- **BTC macro (EMA20 semanal)**: no opera momentum si BTC está bajista
- **SCORE_MINIMO = 200**: filtra señales débiles
- **Blacklist**: ZEC, LUNC, LUNA, USTC (historial de pérdidas grandes)
- **Tendencia 4h alcista** (EMA20 4h por símbolo)
- **Stablecoins filtradas** ($0.95-$1.05)

### Confirmación técnica (1h)
- RSI, MACD, Bollinger Bands
- ATR para SL/TP dinámico: `SL = 1.5×ATR` (mín 2%), `TP = 3×ATR` (RR 1:2)

### DCA Crypto (bear market)
- **Value averaging**: compra más cuando más cae el activo
  - Caída 0-10% → $6 (1x), 10-20% → $9 (1.5x), 20-30% → $12 (2x), >30% → $15 (2.5x)
- Cada 2 días, alterna ETH y SOL (BTC bloqueado en API key)
- Solo se activa cuando BTC está bajo EMA20 semanal
- Saca de Binance Earn automáticamente si no hay saldo libre

### Binance Earn
- USDT idle se mueve automáticamente a Flexible Earn (~0.77% APR)
- Se saca automáticamente cuando el bot necesita comprar (DCA o momentum)

### Alpaca (acciones US — paper trading)
- **DCA semanal**: $50 rotando SPY → QQQ → NVDA → AAPL
- **Inverse ETFs**: $25 en SQQQ/SPXS cuando BTC está en bear market
- Solo ejecuta cuando el mercado US está abierto
- Cuenta paper con $100,000

### Protecciones activas
- **Filtro BTC macro**: no abre posiciones de momentum en bear market
- **Drawdown tracker**: pausa el bot si el portfolio cae >15% desde máximo
- **Cooldown por símbolo**: 4h después de cerrar una posición
- **No rotar si PnL > 1%**: mantiene posiciones ganadoras
- **Auto-pausa**: tras 3 SL consecutivos
- **Trailing stop**: sube SL cuando posición supera +3%
- **Alertas automáticas**: notifica por Telegram cuando BTC cruza EMA20w (bull/bear signal)

### Órdenes de protección
SL + TP como órdenes separadas (STOP_LOSS_LIMIT + LIMIT) en Binance.

## Estado de la cuenta (última vez revisado: 2026-03-23)
- Capital inicial: ~99 USDT
- Portfolio crypto: ~92 USDT (posición NIGHT + USDT en Earn + ETH DCA)
- Posición activa: NIGHT con SL/TP
- BTC macro: BAJISTA (70.7k vs EMA20w 80.9k) → bot en modo DCA
- Alpaca: $100,000 paper (sin posiciones aún, mercado cerrado)

## Comandos Telegram
| Comando | Descripción |
|---|---|
| `/portfolio` | Vista total: crypto + acciones + drawdown |
| `/rendimiento` | WR, PnL, bot vs hold BTC, PnL por semana |
| `/estado` | Saldo y posiciones Binance |
| `/historial` | Últimas 5 operaciones |
| `/dca` | Estado DCA crypto |
| `/acciones` | Portfolio acciones Alpaca |
| `/top` | Mejores oportunidades ahora |
| `/pausar` | Detener operaciones |
| `/reanudar` | Reanudar + reset contador pérdidas |
| `/vender` | Cerrar todas las posiciones |
| `/vender BTC` | Cerrar solo BTCUSDT |
| `/ayuda` | Lista de comandos |

## Cómo reiniciar el bot
```bash
taskkill /F /IM python.exe
# iniciar.bat lo levanta solo en ~15 segundos
```

## Resultados backtest
| Config | Período | Señales | Win rate | PnL medio |
|---|---|---|---|---|
| Original (todas las estrategias) | 90d | 327 | 36% | -0.55% |
| **Solo momentum + filtro BTC + SCORE 200** | **180d** | **10** | **40%** | **-2.75%** |

- Filtro BTC macro elimina todas las señales en bear market (correcto)
- Solo 10 señales en 180d = muy selectivo
- ZEC generó la peor operación (-16.44%) → ahora en blacklist
- Muestra chica, necesita más datos reales

## Historial de mejoras implementadas
1-27. (ver git log para historial completo pre-2026-03-23)
28. Solo momentum — desactivada caida+rebote (falsos positivos en bear)
29. SCORE_MINIMO subido a 200
30. Filtro BTC macro (EMA20 semanal) — no opera en bear market
31. DCA crypto bear market (ETH/SOL cada 2 días)
32. Binance Earn automático (USDT idle → Flexible Earn)
33. Alpaca integrado — DCA acciones US (SPY/QQQ/NVDA/AAPL paper)
34. Inverse ETFs bear market (SQQQ/SPXS via Alpaca)
35. `/portfolio` — vista unificada de todas las inversiones
36. `/acciones` — portfolio Alpaca por Telegram
37. `/dca` — estado DCA por Telegram
38. Alertas BTC bull/bear signal automáticas
39. Drawdown tracker + auto-pausa si >15%
40. Resumen semanal (domingos 20:00)
41. Blacklist de pares (ZEC, LUNC, LUNA, USTC)
42. `/rendimiento` — WR, PnL, bot vs hold BTC, tracking semanal
43. Value averaging — DCA inteligente que compra más cuando más cae
44. Snapshot diario de portfolio para tracking histórico
45. Backtest actualizado con filtro BTC macro + SCORE_MINIMO
46. Fix bug `bot_pausado` — faltaba `global` en loop_principal
47. Fix hook restart — rutas absolutas para taskkill/tasklist

## Pendiente / Ideas a futuro
- Acumular datos reales del DCA y momentum para evaluar rendimiento
- Cuando Alpaca pase a real, ajustar montos
- Evaluar agregar más pares a blacklist según resultados reales
- Grid trading para mercado lateral (si se identifica rango claro)
- Filtro de correlación (no comprar múltiples alts correlacionadas)

## Reglas de autonomía para Claude

### Actuar SIN preguntar (reversible / bajo riesgo)
- **Bug evidente en el código** → fixear y reiniciar el bot
- **Error de sintaxis** → corregir y reiniciar
- **Bot caído sin razón** → reiniciar via `taskkill /F /IM python.exe`
- **Optimizar logs o formateo** → aplicar directo
- **Agregar métricas al historial** → aplicar directo
- **Ajustar SCORE_MINIMO** entre 50-300 → aplicar directo
- **Agregar filtros técnicos nuevos** (RSI, MACD, EMA) → aplicar y testear
- **Mejorar hooks o scripts auxiliares** → aplicar directo
- **Agregar pares a la blacklist** → aplicar directo
- **Ajustar montos DCA** → aplicar directo

### Actuar CON aviso breve (medio riesgo)
- **Activar/desactivar una estrategia** → hacerlo y avisar por qué
- **Cambiar OPERACION_PCT o RIESGO_PCT** → hacerlo y avisar
- **Cambiar lógica de SL/TP** → hacerlo y avisar el impacto
- **Cambiar activos del DCA** → hacerlo y avisar
- **Modificar lógica de Alpaca** → hacerlo y avisar

### Preguntar ANTES (alto riesgo / irreversible)
- **Cambiar MODO de paper a real o viceversa**
- **Ejecutar órdenes manuales en Binance**
- **Borrar historial o datos**
- **Cambiar credenciales o API keys**
- **Pasar Alpaca de paper a real**

### Ante errores del bot
- **API error (timeout, rate limit)** → no tocar, el bot reintenta solo
- **Error de lógica (excepción en el log)** → diagnosticar, fixear, reiniciar
- **Bot en loop de "saldo insuficiente"** → normal si capital está en posición/earn
- **OCO rechazada por Binance** → revisar parámetros (tickSize, minNotional)
- **Alpaca error** → verificar si mercado está abierto, revisar API key

## Notas importantes
- El bot corre en **modo REAL** sobre Binance, **paper** en Alpaca
- BTCUSDT está bloqueado en la API key de Binance (no se puede operar)
- Nunca modificar órdenes activas sin cancelar primero
- Escritura atómica en todos los archivos de estado (write→tmp→rename)
- Siempre verificar sintaxis antes de reiniciar
- El hook de restart usa rutas absolutas (`C:\Windows\System32\taskkill.exe`)
