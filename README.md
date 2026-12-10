# BOTKLINE · bots de ratio de top traders (Binance USDⓈ-M Futures)

Servicio web para Render que vigila los perpetuos USDT que más se mueven en 24 h, consulta el *Top Trader Long/Short Ratio* y manda señales de apertura y cierre al **Executor** externo, que es quien abre las órdenes en Binance. En el mismo proceso viven además dos bots de velas 1m, apagados por defecto (`KLINE_BOTS_ENABLED=false`).

## Estructura

| Archivo | Qué hace |
| --- | --- |
| `app.py` | Todo el bot: estrategia (reglas puras, con pruebas en `tests/`), bots, API Flask y panel web (tema claro / oscuro / automático). |
| `WS.py` | Precio en vivo por WebSocket, solo de los símbolos con posición abierta. |
| `KlineWebSocketCache_v4.py` | Caché de velas (versión anterior, no la usa `app.py`). |
| `kline_ws.py` | Velas 1m por WebSocket (solo si los bots de velas están activos). |
| `state_store.py` | Copia en disco de posiciones e historial para recuperarse tras un reinicio. |

## Bots de ratio de top traders

Tres bots de ratio operan en paralelo con **la misma entrada** y salidas distintas. Con cada señal, cada uno abre su propia operación (si no está pausado ni tiene esa dirección bloqueada):

| Bot | Salida |
| --- | --- |
| **Ratio TP/SL** (`ratio`) | TP y SL por precio + TP por ratio, todo configurable. |
| **Ratio solo TP ratio** (`ratio_tp`) | Sin TP ni SL de precio: cierra solo cuando el ratio recupera el % que se movió. |
| **Ratio + venganza** (`ratio_rev`) | TP/SL propios (independientes del primero) + trade de venganza. |

1. **Exploración por WebSocket**: en cada ciclo de 5 min se abre `!miniTicker@arr` y se lee el 24 h de todo el mercado; se cierra en cuanto un mensaje ya casi no trae símbolos nuevos (2-4 s). Solo la exploración diaria dura los 30 s completos (`TICKER_SCAN_S`). La misma exploración descubre los símbolos: una vez al día la lista se rehace (salen los deslistados) y entre medias se añaden los nuevos; se guarda en `KNOWN_SYMBOLS_FILE`.
   **Vigilados**: los perpetuos con variación 24 h ≥ +10 % (`RATIO_WATCH_MIN_PCT`, editable en la web). Con LONG activo, también los ≤ −10 %.
2. **Entrada**: cada 5 min se consulta el ratio de cuentas de los top traders de cada vigilado, **3 min después** del cierre del bloque de 5 min (a las :03 y :08; `RATIO_POLL_DELAY_S=180`), porque Binance tarda unos 3 min en publicar el punto de todos los pares; los que aún falten se reintentan cada 25 s hasta antes del siguiente ciclo. Si **cae** entre 13 % y 100 % de un punto de 5 min al siguiente en un ganador (24 h ≥ +X %) → **SHORT**. Si **sube** entre 13 % y 100 % en un perdedor (24 h ≤ −X %) → **LONG**. Las dos direcciones están activas por defecto (`RATIO_LONG_DEFAULT=false` deja el LONG bloqueado al arrancar) y cada una se bloquea desde la web.
3. **Salida** (lo que llegue antes):
   - **Take profit por precio**: **+10 %** a favor desde la entrada (`RATIO_TP_PCT`).
   - **Stop loss por precio**: **−4,8 %** en contra desde la entrada (`RATIO_SL_PCT`).
   - **TP por ratio** (desactivable): el ratio recupera el mismo % que cayó.

El TP, el SL y la salida por ratio del bot **Ratio TP/SL** se cambian **en caliente** desde la web (*Bots → Bot ratio TP/SL*), o con:

```bash
curl -X POST https://<bot>/api/ratio -H 'Content-Type: application/json' \
     -d '{"tp_pct": 10, "sl_pct": -5, "ratio_exit": true}'
```

`0` apaga el TP o el SL; el SL se puede mandar como `5` o `-5`. Los niveles nuevos se aplican también a las posiciones abiertas de ese bot (se recalculan desde su precio de entrada) y se guardan en `SETTINGS_FILE`. El cierre sale con motivo `TP`, `SL`, `TP_RATIO` o `TP_RSI_VWAP`.

### Filtro por zonas de ratio_entry (bots *Ratio TP/SL* y *Ratio + venganza*)

Cada uno de estos dos bots tiene su propio filtro, que se enciende, se apaga y se ajusta **en caliente** desde la web (*Bots → Bot ratio TP/SL* y *Bots → Bot ratio + venganza → Filtro por zonas de ratio_entry*). Al abrir cada señal **nueva** mira el ratio que la disparó (`ratio_entry`):

| Zona | Condición (por defecto) | Qué abre |
| --- | --- | --- |
| **INVERTIR** | `ratio_entry ≤ 1.3` (`limite_invertir`) | La dirección **contraria** a la señal, con el TP y el SL **intercambiados**: TP = \|SL\| del bot y SL = TP del bot (con TP 10 % / SL 5 %: TP 5 %, SL 10 %). Sin SL configurado la invertida queda sin TP; sin TP, sin SL. |
| **NORMAL** | `1.3 < ratio_entry ≤ 2.0` (`limite_normal`) | Como siempre. |
| **ALTA** | `ratio_entry > 2.0` | `zona_alta_modo`: `normal` (por defecto, como siempre) o `no_operar` (no abre). |

- **TP por ratio en las invertidas** (`tp_ratio_en_invertidas`, activo por defecto): la condición se evalúa con la dirección **original** de la señal, así que la invertida se cierra en el mismo momento en que la original habría cerrado por TP por ratio. Ese cierre sale con motivo `RATIO_INV` y no se frena aunque la invertida vaya en pérdida (no es un TP). Apagado, la invertida solo sale por precio (y no gasta REST de ratio).
- Las posiciones abiertas **no cambian de dirección** al tocar el filtro. Si se cambian el TP/SL del bot, a las invertidas abiertas les llega **intercambiado** (el TP nuevo pasa a ser su SL y viceversa).
- «Cerrar todas», el objetivo global y los cierres manuales funcionan igual para todas.
- Los bloqueos LONG/SHORT se aplican a la dirección que se abre de verdad.
- Con `filtro_ratio_activo = false` el bot funciona exactamente como antes.
- El CSV de trades lleva `zona_ratio`, `direccion_senal` (antes de invertir), `direction` (la abierta), `tp_pct_aplicado`, `sl_pct_aplicado` e `inverted`.
- **Bot ratio normal/invertido (`ratio_nv`)**: misma entrada que los demás; TP/SL propios para las NORMALES y otros para las INVERTIDAS (no se intercambian), iguales en LONG y SHORT. Por defecto normal +10 % / -2,7 %, invertida +4,9 % / -6,9 %. `POST /api/ratio {"engine": "ratio_nv", "tp_normal", "sl_normal", "tp_invertido", "sl_invertido", "ratio_exit"}`.
- **Bot ratio por dirección (`ratio_dir`)**: TP/SL por (NORMAL|INVERTIDA) × (LONG|SHORT de la posición abierta). `POST /api/ratio {"engine": "ratio_dir", "tp_sl": {"INVERTIDA_SHORT": {"tp": 4.9, "sl": 8}}}` (parcial: lo que no se manda no cambia). Los dos tienen su filtro de zonas y se aplican en caliente a las abiertas.
- **Bot ratio + parcial (`ratio_p50`)**: igual que `ratio` (misma entrada, TP +10 % / SL −5 %, TP por ratio, filtro de zonas propio) y además, cuando el precio avanza **+3 %** a favor, cierra el **50 %** de la cantidad. El resto sigue con su TP/SL. Una sola vez por posición.
- **Bot ratio + parcial + SL a entrada (`ratio_be`)**: igual que `ratio_p50` y, tras el parcial, el SL del resto pasa a la **entrada +0,2 %** a favor (cubre las fees de entrada y salida; `be_offset`, 0 = entrada exacta). Si salta ese SL el cierre sale con motivo `SL_ENTRADA`.
  - En caliente desde la web o `POST /api/ratio {"engine": "ratio_be", "tp_pct": 10, "sl_pct": 5, "partial_pct": 3, "partial_size": 50, "be_offset": 0.2, "ratio_exit": true}` (todo opcional; `be_offset` solo en `ratio_be`). TP/SL y `be_offset` se aplican a las abiertas; el % del parcial, a las que aún no lo hicieron.
  - La parte cerrada va al historial y al CSV como un cierre propio con `reason = TP_PARCIAL` y `parcial = True` (mismas columnas de señal). El cierre del resto lleva `parcial_hecho`, `parcial_qty`, `parcial_precio` y `qty_inicial`.
  - Al executor sale `{"action": "close", "trade_id": …, "quantity": <la mitad>, "partial": true, "reason": "TP_PARCIAL"}` y, si la posición tenía TP en Binance, un `open_tp` con `"quantity"` = lo que queda. **El executor tiene que cerrar solo esa cantidad y mantener abierto el lote de ese `trade_id`** con el resto. La cantidad se redondea hacia abajo al `stepSize`; si no se puede partir, la posición sigue entera.
- **Señal de apertura** (al final del CSV, para analizar qué señales funcionan): `senal_ratio_previo` → `senal_ratio` y `senal_cambio_pct` (el cambio del ratio que disparó; en los bots de velas, el cuerpo de la vela; en el de funding, la tasa), `senal_pct_24h` (el 24 h con el que se decidió), `senal_pct_5m`, `senal_pct_1h`, `senal_pct_4h` (variación del precio hasta la señal), `senal_rsi` (RSI 1m de Wilder, mismo periodo que el TP RSI/VWAP, al precio de la señal) y `senal_fuente`. Se calculan al abrir con **una** petición de velas 1m de **Binance USDⓈ-M** (`/fapi/v1/klines`, peso 2, ~10 KB) por par, aunque abran varios bots a la vez; si el REST de Binance está vetado, se usa otro exchange de futuros (nunca Coinbase, que es spot). Viajan con la posición (sobreviven a reinicios) y se escriben en la fila del cierre. Vacío = sin dato.

```bash
curl -X POST https://<bot>/api/ratio_zones -H 'Content-Type: application/json' \
     -d '{"engine": "ratio", "filtro_ratio_activo": true, "limite_invertir": 1.3, "limite_normal": 2.0,
          "zona_alta_modo": "normal", "tp_ratio_en_invertidas": true}'
```

Valores iniciales por variable de entorno: `RATIO_ZONE_FILTER`, `RATIO_ZONE_INVERT_MAX`, `RATIO_ZONE_NORMAL_MAX`, `RATIO_ZONE_HIGH_MODE`, `RATIO_ZONE_TP_RATIO_INV`.

### TP por RSI + VWAP ±σ (los tres bots de ratio)

Una salida más, que se enciende y apaga **por bot** y en caliente (*Bots → Bots de ratio → TP por RSI + VWAP*; apagada por defecto):

- **SHORT**: cierra cuando una vela 1m cierra con **RSI(14) < 13** y el cierre **≤ VWAP − 2,5σ**.
- **LONG**: lo simétrico, **RSI > 87** y cierre **≥ VWAP + 2,5σ**.
- El VWAP es el del **día UTC** (se reinicia a las 00:00 UTC), con precio típico (H+L+C)/3 y su desviación típica ponderada por volumen. El RSI es el de Wilder.
- Periodo, nivel y σ son comunes a los tres bots y editables en la web; también se puede exigir solo el RSI o solo el VWAP. Solo cuentan las velas que cierran **después** de abrir; las venganzas no lo usan.

**Velas**: al abrir una posición en un bot con esta salida encendida se piden por REST, **una sola vez**, `max(minutos desde las 00:00 UTC, 10 × periodo) + 1` velas 1m (las de hoy para el VWAP y al menos 140 para que el RSI de Wilder ya esté asentado; la última, aún abierta, se descarta). Ej.: 00:45 UTC → 141 velas; 12:00 → 721; máximo 1440. Después se sigue **vela a vela** por WebSocket (`<par>@kline_1m`, solo los pares con posición, ~2 MB/h por par) y el RSI y las bandas se actualizan cada minuto sin más REST. Si el WebSocket se corta y falta alguna vela, se recarga por REST.

**Velas de otros exchanges**: las velas se piden por REST a **Bybit → KuCoin (futuros) → Coinbase → MEXC (futuros)** en ese orden (el primero que tenga el par; `IND_EXCHANGES`) y **Binance solo como último recurso**, para que el único REST a Binance sea el del ratio. Cada exchange se pagina a su máximo (Bybit 1000, KuCoin 500, Coinbase 290, MEXC 1000 por petición) y después se sigue con una petición pequeña por minuto **al mismo exchange**: nunca se mezclan velas de mercados distintos (el volumen del VWAP no sería comparable). Los minutos sin operaciones que Coinbase (spot) no publica se rellenan planos y sin volumen. Un `1000PEPE` se busca también sin el prefijo (la escala del precio da igual: RSI y bandas se calculan con velas del mismo sitio). Si vienen de Binance, se piden en tramos de 499 con `startTime`/`endTime` (peso 2 cada uno; 1500 de golpe pesan 10) y siguen por su WebSocket `kline_1m`.

```bash
curl -X POST https://<bot>/api/indicators -H 'Content-Type: application/json' -d '{"engine": "ratio_tp", "enabled": true}'
curl -X POST https://<bot>/api/indicators -H 'Content-Type: application/json' -d '{"rsi_period": 14, "rsi_level": 13, "vwap_k": 2.5}'
```

### Demora mínima y precio de ejecución en papel

- **REST a Binance y bloqueos (418/429)**: el único REST a Binance es el del **ratio** (más `exchangeInfo` al arrancar). Va por la IP directa; si recibe un 418/429, esa ruta descansa **`REST_BAN_RETRY_CYCLES` ciclos del ratio (2 × 5 min)**, nunca el baneo entero que anuncia Binance en `Retry-After` (puede ser de horas o días), y las peticiones pasan a las **proxies** (`REST_PROXY_URLS`, por defecto las 5 de Fixie), **rotando una distinta en cada petición** y saltando las vetadas. Al vencer el descanso la IP pública se vuelve a probar con **una sola petición**: si responde, el ratio vuelve a ella; si llega otro 418, otro descanso igual. Lo mismo vale para cada proxy, así que ni con todas vetadas se espera más de 10 min. El log dice cuánto pedía Binance, el peso visto antes del bloqueo y el mensaje de Binance, para saber la causa. Además se lee el peso usado que Binance devuelve en `X-MBX-USED-WEIGHT-1M`: si una ruta pasa de `REST_WEIGHT_BUDGET` (80 % de 2400) descansa hasta el minuto siguiente, **antes** de que llegue el 429. Las proxies no se usan para nada más.
- **Demora mínima**: ninguna posición se cierra por TP/SL, ratio o RSI/VWAP antes de **2 s** desde que abrió (`MIN_HOLD_S`, editable en *Sistema → Ajustes generales*). Si la señal llega antes, se vuelve a mirar al cumplirse la demora. Los cierres manuales, «Cerrar todas» y el objetivo global no esperan.
- **Precio en vivo para abrir y cerrar**: la entrada y la salida en papel son el **precio en vivo** del par (`aggTrade`, o `markPrice@1s` sin *precio rápido*). El TP/SL se revisa en cada tick y, en cuanto se toca, la orden sale al executor y el cierre se contabiliza **en el acto con ese precio**: sin foto del libro ni consultas al executor, que metían demora y dejaban pasar el nivel en los movimientos rápidos. Las aperturas usan el precio en vivo (o el de la señal si aún no hay) y el TP/SL se calcula desde él; ya no se corrige después. La venganza sale en el mismo instante que el cierre que la dispara.
- **Un TP nunca cierra en negativo**: si un cierre por TP (`TP`, `TP_RATIO` o `TP_RSI_VWAP`) saldría a ese precio con **PnL neto negativo** (fees incluidas), se **cancela** y la posición sigue abierta; queda en el log y en `tp_rejects`. El SL y los cierres por objetivo, funding, «Cerrar todas» o manuales no se frenan.

### Trade de venganza (bot `ratio_rev`)

Cuando una operación de este bot cierra **en pérdida** por cualquier motivo (SL, TP por ratio, cierre manual…), abre otra en el mismo par para recuperarla:

- **Notional**: el de la operación cerrada **× `rev_mult`** (×1, ×2, ×3, ×4 o ×10 desde la web).
- **Dirección**: `opposite` (contraria a la perdedora, por defecto) o `same`.
- **TP**: `rev_recover_pct` % de la pérdida, en USD netos de fees (64 % por defecto).
- **SL**: `rev_sl_pct` % de (pérdida × `rev_mult`), en USD (150 % por defecto).
- Si la venganza pierde, **no se encadena otra**. Tampoco se dispara al alcanzar el objetivo global ni con «Cerrar todas».

**Contraria: ya puesta en Binance desde la apertura.** Con `rev_dir=opposite`, en cuanto el bot abre la operación (y la manda al executor), le manda también la venganza como **entrada STOP_MARKET pendiente** (`"action": "open_stop"`) en el **SL de esa operación**, con su TP y su SL ya calculados con la pérdida que tendría al cerrar ahí. Binance la dispara por último precio (`CONTRACT_PRICE`) en el mismo instante en que se toca el SL, sin esperar al bot; al llenarse, el executor le pone su TP y su SL. En el bot:

- Si la operación cierra **por SL**, la venganza se registra en papel con el trade_id de la stop, sin mandar otra apertura.
- Si cierra por **cualquier otro motivo** (TP, manual, objetivo, «Cerrar todas»…), se manda `cancel_stop` y la stop se quita; si cerró en pérdida antes del SL (p. ej. manual), la venganza sale a mercado como antes.
- Si se cambia el SL o la venganza (×N, %, dirección, apagarla), la stop se mueve o se quita en caliente.
- Necesita el executor con `open_stop` y la cuenta en **modo Hedge**. Si los envíos al executor están pausados (simuladas), no se pone nada y la venganza sale a mercado al cerrar.

**Misma dirección**: se espera al cierre y entonces se abre la nueva a mercado, con su TP.

Su salida y su venganza se ajustan en *Bots → Bot ratio + venganza*, o con:

```bash
curl -X POST https://<bot>/api/ratio -H 'Content-Type: application/json' \
     -d '{"engine": "ratio_rev", "tp_pct": 10, "sl_pct": -5, "ratio_exit": true,
          "revenge": true, "rev_mult": 10, "rev_recover_pct": 65, "rev_sl_pct": 100, "rev_dir": "opposite"}'
```

## Bot de funding alto (`funding`)

Gana el funding de los pares con tasas extremas abriendo justo antes del cobro y cerrando justo después:

1. **Consulta**: `FUNDING_SCAN_BEFORE_S` (30 s) antes de cada hora en punto UTC (Binance cobra en horas en punto, cada 1, 4 u 8 h según el par) se pide **una vez** `GET /fapi/v1/premiumIndex` de todos los pares (peso 10, gzip; ~24 peticiones al día). La misma respuesta trae la hora de Binance, con la que se corrige el reloj local para programar la entrada.
2. **Entrada**: los pares con `|funding| ≥ 0,3 %` (`min_pct`) que cobran en esa hora abren en el lado que **cobra**: funding positivo → **SHORT** (los LONG pagan), negativo → **LONG**. Se abre **2 s antes** del cobro (`open_before_s`) con un notional de **20 USDT** (`notional`). Desde la consulta se suscribe el precio en vivo del par (aggTrade), así que al llegar el momento la orden sale **al executor al instante con el precio en vivo**, sin esperar a nada más; la entrada en papel es ese mismo precio.
3. **Salida**: **1 s después** del cobro (`close_after_s`), motivo `FUNDING`. Si el bot se reinicia con una abierta cuyo cobro ya pasó, la cierra al volver. No lleva TP ni SL.
4. **PnL**: el neto suma el funding cobrado (notional × tasa vista al entrar; solo si estaba abierta en el momento del cobro). El historial lo guarda en `funding_usd`.

Todo se cambia en caliente en *Bots → Bot funding alto* (también pausar y bloquear SHORT/LONG), o con:

```bash
curl -X POST https://<bot>/api/funding -H 'Content-Type: application/json' \
     -d '{"min_pct": 0.3, "notional": 20, "open_before_s": 2, "close_after_s": 1, "scan_before_s": 30}'
```

Respeta el límite de abiertas, la pausa de envíos al executor y el objetivo global como el resto de bots.

## Ancho de banda

El tráfico de red venía casi todo de streams de *todo el mercado* abiertos las 24 h y del panel pidiendo el estado completo cada 1,5 s. Ahora:

| Antes | Ahora |
| --- | --- |
| `!markPrice@arr@1s` + `!ticker@arr` en `WS.py` (~250 KB/s siempre) | Apagados por defecto (`WS_ALL_MARKET`, `WS_ALL_TICKER`). |
| `!miniTicker@arr` abierto siempre para el 24 h (~80 KB/s) | Exploración de 30 s por WebSocket en cada ciclo de 5 min (`TICKER_MODE=scan`, ~10 % del tráfico; `ws` = abierto siempre). |
| `bookTicker` de cada vigilado, sin darlo de baja nunca | Vigilados (24 h ≥ ±X %): `markPrice` (cada 3 s; `WATCH_PRICE_STREAM=markPrice@1s` para cada segundo). Con posición: además `aggTrade` (último precio operado, cada 100 ms como máximo). Todo se da de baja al salir de la lista o cerrar. Los bots de velas usan `bookTicker`. |
| REST sin comprimir (`exchangeInfo` ≈ 1,5 MB en cada arranque) | Solo queda REST para el ratio (no existe por WebSocket) y para los filtros de cantidad de `exchangeInfo` (al arrancar si no hay caché, y luego cada 10 días), todo con gzip. |
| Panel: estado completo de los 3 bots cada 1,5 s, sin comprimir | Cada 3 s, gzip, solo el detalle del bot que se ve, y pausa con la pestaña oculta. La página tiene ETag (recarga = 304). |
| Executor: `GET /api/state` cada 20 s por hilo | `HEAD` (sin cuerpo). |

El bloque *Red* de la web (y `GET /health`) muestra los bytes recibidos y enviados desde el arranque y el ritmo por hora.

### Ahorro de datos (botones en la web)

En *Bots → Bots de ratio · entrada común → Ahorro de datos* hay dos interruptores que se guardan y se aplican al momento:

- **Vigilados: precio en vivo** (`watch_live_price`). Encendido, cada vigilado recibe `markPrice` cada 3 s. Apagado, su 24 h se lee solo en la exploración de cada 5 min, y el precio para entrar se pide solo cuando el ratio da señal. Con muchos vigilados es lo que más tráfico ahorra.
- **Abiertas: precio rápido** (`fast_prices`). Encendido, usa `aggTrade` (~100 ms). Apagado, usa `markPrice@1s`. Con el precio a 1 s, el TP puesto en Binance (si la posición va sola) cubre los picos.

También con `POST /api/global` (`{"watch_live_price": false, "fast_prices": false}`).

## Panel web

Menú con seis secciones; cada una tiene paneles desplegables (se recuerda cuáles dejaste abiertos) y tema claro, oscuro o automático:

| Sección | Qué hay |
| --- | --- |
| **Resumen** | Cifras de la sesión, una tarjeta por bot (estado, parámetros, pausar), acciones generales (invertir, pausar el executor, poner a cero, cerrar todo) y las operaciones activas en tarjetas. |
| **Operaciones** | Tarjetas de las posiciones abiertas, filtrables por bot, con PnL, barra SL → TP, MFE/MAE y botón de cierre; vista en tabla y señales recientes. |
| **Bots** | Un panel por bot: entrada común de los de ratio, salida de cada uno, tarjeta de la venganza, umbral/TP/bloqueos de los de velas, encender las velas y el modo invertido. |
| **Mercado** | Vigilados de los bots de ratio y evaluaciones de velas. |
| **Historial** | Cierres y MFE/MAE por bot, CSV. |
| **Sistema** | Objetivo, límite de abiertas, fee, executor, tráfico de red y eventos. |

El panel solo pide al servidor los datos de la sección abierta (`/api/status?view=`).

## Bots de velas 1m

Se encienden y apagan en caliente desde *Bots → Encender velas* (o `POST /api/global` con `{"klines_enabled": true}`); `KLINE_BOTS_ENABLED` es solo el valor inicial. Las velas son el stream con más tráfico (~0,5 MB/s).

### Dos bots en paralelo

En el mismo proceso y la misma web corren dos bots con la misma estrategia y distinto momento de entrada:

| Bot | Entra | Nombre en la API |
| --- | --- | --- |
| **Bot al cierre** | cuando la vela 1m **cierra** con cuerpo ≥ umbral | `close` |
| **Bot en vivo** | en cuanto la vela 1m **en curso** supera el umbral, sin esperar al cierre (Binance manda la vela abierta cada ~250 ms) | `live` |

Cada bot tiene su umbral, su TP, sus bloqueos LONG/SHORT, sus posiciones, sus señales, su MFE/MAE y su historial. Comparten los WebSockets, el executor y la web. El bot en vivo entra una sola vez por símbolo y vela; si el umbral se cruza justo en el último tick, entra con el cierre. Como el bot en vivo parsea todos los mensajes de velas (no solo los cierres), usa algo más de CPU.

En la web, las pestañas *Bot al cierre* / *Bot en vivo* eligen qué bot se ve y se configura; la tabla *Los dos bots* los compara. El executor y los eventos son comunes.

### Estrategia de velas

1. **Velas por WebSocket** (`kline_ws.py`): una conexión con `<símbolo>@kline_1m` de todos los perpetuos. Se guardan las dos últimas velas cerradas de cada símbolo. Sin REST.
2. **Señal**: se mide el cuerpo de la vela, `(cierre o último precio − apertura) / apertura` (al cierre para el bot al cierre; en cada actualización para el bot en vivo).
   - Sube **≥ 3 %** → abre **LONG**.
   - Baja **≥ 3 %** → abre **SHORT**.
3. **Tamaño**: notional fijo de **10 USDT** (todos los bots de velas y de ratio; antes 5: con 10 el cierre parcial del 50 % sigue por encima del mínimo de 5 USDT de Binance). La cantidad se redondea hacia arriba al `stepSize` del par para no quedar por debajo del mínimo de Binance. Los pares que exigen más de 10 USDT, o cuyo `stepSize` obliga a más de 1,5× el notional, se saltan y quedan anotados en la tabla de señales.
4. **Varias posiciones por símbolo**: cada señal abre su propia posición aunque ya haya otras abiertas en ese par, en la misma dirección o en la contraria (cada una con su `trade_id`, su TP y su cierre). Solo se evita repetir la señal de una misma vela.
5. **Salida**: se cierra cuando el precio avanza **2 % o más** a favor desde la entrada (precio en tiempo real de `WS.py`: bookTicker del símbolo + `!markPrice@arr`). **No hay stop loss**; solo cierre manual desde la web.

Las cifras se configuran con variables de entorno (tabla abajo). El **% de la señal** y el **% del TP** de cada bot también se cambian en caliente desde el bloque *Parámetros* de la web o con `POST /api/config` (`{"engine": "live", "threshold_pct": 3, "tp_pct": 2}`; sin `engine` se cambia el bot al cierre). El umbral aplica desde la siguiente señal; el TP nuevo también se aplica a las posiciones abiertas de ese bot. Los valores se guardan en `SETTINGS_FILE` (los ajustes de la versión anterior pasan al bot al cierre).

### Modo invertido (botón, para los dos bots)

En el bloque *Modo y objetivo* de la web hay un botón **Invertir** (o `POST /api/global` con `{"inverted": true}`):

| | Modo normal | Modo invertido |
| --- | --- | --- |
| Vela verde ≥ umbral | LONG | **SHORT** |
| Vela roja ≥ umbral | SHORT | **LONG** |
| El % de *TP* de cada bot | take profit | **stop loss** |
| Take profit | sí | **no** |

El cambio aplica a las entradas nuevas de los dos bots. Cada posición guarda el modo con el que se abrió: las abiertas en modo normal siguen con su TP, y las invertidas con su SL, aunque se vuelva a cambiar. Al cerrar por SL el motivo es `SL`.

### Objetivo global de ganancia

Si **PnL realizado + PnL abierto** (de los dos bots, netos de fees, contados desde el último objetivo) llega a **+12 USD**, se cierran **todas** las posiciones de los dos bots (motivo `OBJETIVO`) y el contador vuelve a cero. El objetivo se cambia en la web o con `POST /api/global` (`{"profit_target_usd": 12}`; `0` lo apaga). El botón *Poner a cero* (o `POST /api/session/reset`) reinicia el contador a mano.

### Fees

Todo el PnL (abierto, realizado, el enviado al executor y el del objetivo) es **neto**: resta la comisión de entrada y la de salida, `FEE_PCT` % del notional en cada lado (0,05 %, taker de Binance). Se cambia en la web o con `POST /api/global` (`{"fee_pct": 0.05}`). El historial guarda `pnl` (neto), `pnl_gross` y `fees`.

### Pausar un bot, cerrar todo y límite de abiertas

- **Pausar**: cada bot tiene su botón *Pausar / Reanudar* en el bloque *Control* (o `POST /api/pause` con `{"engine": "live", "paused": true}`). Un bot pausado no abre entradas nuevas (sus señales salen como *pausado*); sus posiciones abiertas siguen hasta su TP/SL.
- **Cerrar todo**: *Cerrar TODAS las posiciones* cierra a mercado las de los dos bots, y *Cerrar todas las de este bot* las del bot elegido (`POST /api/close-all`, con `{"engine": "close"}` para un solo bot).
- **Límite de abiertas**: máximo de posiciones abiertas a la vez sumando los dos bots, editable en caliente (`POST /api/global` con `{"max_open": 10}`; `0` = sin límite). Al llegar al límite las señales salen como *ignorada: límite de N abiertas*.

- **Pausar entradas al executor (modo prueba)**: con el botón *Pausar entradas al executor* (o `POST /api/global` con `{"executor_paused": true}`) los bots siguen operando igual pero en simulación: las entradas nuevas aparecen como *SIMULADA* y no se manda nada al executor, ni la apertura ni su cierre. Las posiciones que ya se habían mandado siguen y su cierre sí se envía. Al reanudar, las simuladas que sigan abiertas tampoco se mandan.

La web agrupa todo en secciones plegables; recuerda cuáles dejaste abiertas y qué bot estabas viendo.

### Bloquear longs o shorts

En el bloque *Parámetros* de cada bot hay un botón por dirección (o `POST /api/block` con `{"engine": "close", "direction": "LONG", "blocked": true}`). Solo afecta a ese bot. Una dirección bloqueada no abre entradas nuevas; sus señales aparecen como *bloqueada* en la tabla de señales. Las posiciones ya abiertas siguen hasta su TP o cierre manual. El estado se guarda en `SETTINGS_FILE`.

### MFE / MAE

Cada posición registra su máximo a favor (**MFE**) y su máximo en contra (**MAE**), en % y en USDT, con el momento en que se marcaron y el precio máximo y mínimo vistos. La web los muestra en las posiciones abiertas y en las cerradas, más un resumen (medias, mejor MFE, peor MAE, tiempo hasta el MAE) total y por dirección. `GET /api/trades.csv?engine=close|live` descarga el historial de un bot con estas columnas (sin `engine`, los dos, con la columna `strategy`).

### Evaluaciones

La web muestra todas las velas evaluadas, no solo las que generan señal:
- **Mayores cuerpos** de la última vela 1m cerrada (los `EVAL_TOP_N` primeros, por defecto 15), con la señal que daría con el umbral actual.
- **Resumen por minuto** (últimos `EVAL_MINUTES_KEPT`, por defecto 30): velas evaluadas, cuántas pasaron el umbral en cada dirección y la mayor subida y caída.

Se cuentan con el umbral del bot seleccionado y miden el cuerpo al cierre.

## Executor

Cada apertura y cierre se manda con `POST <EXECUTOR_URL>/signal` y la cabecera `X-Signal-Secret`, con el mismo formato de antes:

```json
{"action": "open",  "trade_id": 1791908572, "symbol": "FOOUSDT", "direction": "LONG",
 "price": 1.04, "quantity": 5, "notional": 5.2, "level": 4.0, "strategy": "live"}
{"action": "close", "trade_id": 1791908572, "symbol": "FOOUSDT", "direction": "LONG",
 "reason": "TP", "close_price": 1.0609, "pnl": 0.1045, "strategy": "live"}
```

`direction` puede ser `LONG` o `SHORT`, `level` lleva el % del cuerpo de la vela (o del cambio del ratio) que disparó la señal y `strategy` dice qué bot la mandó (`ratio`, `ratio_tp`, `ratio_rev`, `funding`, `close` o `live`; en `funding`, `level` es la tasa de funding en %). Los `trade_id` son únicos entre todos los bots.

El executor suma en **una** posición de Binance las de todos los bots en el mismo par y dirección (los tres bots de ratio abren con la misma señal). Por eso, mientras otro bot siga con ese par y dirección abierto, el `close` lleva `"quantity"` con la cantidad de esa operación y el executor cierra solo esa parte; el último en cerrar manda el cierre sin `quantity` y cierra todo lo que quede. La venganza en dirección contraria y los bots con posiciones opuestas en el mismo par necesitan la cuenta en **modo cobertura (Hedge Mode)**: en modo unidireccional Binance las netea.

### TP en Binance

Cada apertura con TP por precio lleva `"tp"` con el take profit de esa posición. El executor lo pone en Binance con **la cantidad de esa posición** y lo identifica por su `trade_id`, así que hay un TP por posición aunque varios bots compartan par y dirección (los tres de ratio abren juntos), y el TP salta aunque el bot o la red fallen. El bot *solo TP ratio* no lleva TP por precio. Si el TP cambia en caliente, se manda `open_tp` del `trade_id` con el nuevo nivel (o `close_tp` si se apagó). Se enciende y apaga en caliente desde la web (*Ahorro de datos* → «TP al executor», para todos los bots): al apagarlo se quita el TP en Binance de las abiertas y las aperturas nuevas van sin TP; al encenderlo se les pone. `SEND_TP` solo fija el valor inicial.

### Latencia

Las señales salen por conexiones HTTP persistentes (keep-alive): `EXECUTOR_WORKERS` hilos (4 por defecto) mantienen abierta su conexión con el executor y la refrescan con un `HEAD /api/state` cada `EXECUTOR_WARM_S` segundos (20) si no hay señales. Así cada señal paga solo el viaje de red, sin abrir TCP+TLS de nuevo. Cada par va siempre por el mismo hilo, así sus señales llegan en el orden en que se mandaron (un cierre parcial antes que el total, un cierre antes de la venganza en el mismo par) y los pares distintos salen en paralelo. La entrada usa el último precio de la vela. La web muestra los ms de decisión de cada bot y, para la última señal, los ms del HTTP al executor y el total desde que llegó el mensaje de Binance.

### Cambiar el link en caliente

- **Web**: bloque *Executor* → pegar el link nuevo (y el secreto si cambia) → *Cambiar link*. La web avisa si el executor nuevo responde.
- **API**:

  ```bash
  curl -X POST https://<bot>/api/executor -H 'Content-Type: application/json' \
       -d '{"url": "https://nuevo-executor.onrender.com", "secret": "opcional"}'
  ```

  `url` vacío deja de mandar señales. Si `ADMIN_TOKEN` está definido, añade `-H 'X-Admin-Token: <token>'`.

El cambio aplica a la siguiente señal, sin reiniciar, y se guarda en disco local (`SETTINGS_FILE`). En Render free ese disco se borra al reiniciar, así que tras un redeploy vuelve a `EXECUTOR_URL`. Los cierres de posiciones ya abiertas van al link vigente en el momento del cierre.

## Variables de entorno

| Variable | Default | Descripción |
| --- | --- | --- |
| `SIGNAL_THRESHOLD_PCT` | `3` | Bot al cierre: cuerpo mínimo de la vela 1m para abrir. |
| `TAKE_PROFIT_PCT` | `2` | Bot al cierre: avance a favor para cerrar. |
| `LIVE_SIGNAL_THRESHOLD_PCT` | = `SIGNAL_THRESHOLD_PCT` | Bot en vivo: cuerpo de la vela en curso para abrir. |
| `LIVE_TAKE_PROFIT_PCT` | = `TAKE_PROFIT_PCT` | Bot en vivo: avance a favor para cerrar. |
| `NOTIONAL_USDT` | `10` | USDT por entrada (velas y ratio; el funding tiene el suyo). |
| `PARTIAL_PCT` / `PARTIAL_SIZE_PCT` / `BE_OFFSET_PCT` | `3` / `50` / `0.2` | Valores iniciales de `ratio_p50` y `ratio_be`: parcial al +3 %, cierra el 50 %, SL del resto a entrada +0,2 % (solo `ratio_be`). Luego se editan en la web. |
| `MAX_NOTIONAL_OVER` | `1.5` | Si el redondeo al `stepSize` supera notional × esto, se salta el par. |
| `INVERT_SIGNALS` | `false` | Arrancar en modo invertido (luego manda el botón de la web). |
| `FEE_PCT` | `0.05` | Comisión por lado (% del notional) que se resta al PnL. |
| `PROFIT_TARGET_USD` | `12` | Realizado + abierto con el que se cierra todo. `0` = apagado. |
| `MAX_OPEN_POSITIONS` | `0` | Límite inicial de posiciones abiertas (los dos bots). `0` = sin límite. |
| `COOLDOWN_SECONDS` | `0` | Pausa tras un cierre antes de que ese bot vuelva a operar el símbolo. |
| `SIGNAL_MAX_DELAY_S` | `10` | Un cierre de vela que llega más tarde que esto no genera señal. |
| `PRICE_MAX_AGE_S` | `5` | Antigüedad máxima del precio usado para el TP. |
| `EXECUTOR_URL` | `https://executor-5lu0.onrender.com` | Link inicial del Executor (se puede cambiar desde la web). |
| `EXECUTOR_SECRET` | `clave-secreta-aleatoria` | Valor de `X-Signal-Secret`. |
| `ADMIN_TOKEN` | vacío | Si se define, cambiar el executor y cerrar desde la web lo exige. |
| `KLINE_HISTORY` | `2` | Velas cerradas guardadas por símbolo. |
| `REST_PROXY_URLS` | 5 proxies Fixie | Proxies (separadas por comas) para el REST de Binance cuando la IP directa está vetada; rotan. `REST_PROXY_URL` añade una más. |
| `REST_BAN_RETRY_CYCLES` | `2` | Tras un 418/429, ciclos del ratio (5 min) que descansa esa ruta antes de volver a probarla con 1 petición. |
| `FUNDING_CLOCK_SYNC_BEFORE_S` | `300` | Sincronización completa del reloj con Binance antes de cada cobro (5 min). |
| `FUNDING_CLOCK_RECHECK_BEFORE_S` | `120` | Segunda sincronización completa del reloj, 2 min antes del cobro. `0` la apaga. |
| `FUNDING_CLOCK_RESYNC_S` | `600` | Re-medición rápida del reloj (solo Binance, ~1 KB) cada 10 min aunque no haya cobro cerca. `0` la apaga. |
| `SYMBOL_REFRESH_HOURS` | `240` | Cada cuánto se renueva `exchangeInfo` (filtros de cantidad): 10 días. |
| `RATIO_TP_PCT` | `10` | Bots `ratio` y `ratio_rev`: take profit por precio, % a favor (0 = sin TP). |
| `RATIO_SL_PCT` | `4.8` | Bots `ratio` y `ratio_rev`: stop loss por precio, % en contra (0 = sin SL). |
| `RATIO_EXIT_BY_RATIO` | `true` | Cerrar también cuando el ratio recupera el % que cayó. |
| `REVENGE_ENABLED` | `true` | Bot `ratio_rev`: trade de venganza activo al arrancar. |
| `REVENGE_MULT` | `11` | Venganza: multiplicador del notional de la operación perdedora. |
| `REVENGE_RECOVER_PCT` | `64` | Venganza: % de la pérdida que busca recuperar (TP en USD). |
| `REVENGE_SL_PCT` | `150` | Venganza: SL en % de (pérdida × multiplicador). |
| `REVENGE_DIR` | `opposite` | Venganza: `opposite` (contraria) o `same`. |
| `FUNDING_ENABLED` | `true` | Bot de funding en marcha al arrancar por primera vez (luego manda el botón Pausar). |
| `FUNDING_MIN_PCT` / `FUNDING_NOTIONAL` | `0.3` / `20` | Valores iniciales del funding mínimo (± %) y del notional en USDT (luego se editan en la web). |
| `FUNDING_OPEN_BEFORE_S` / `FUNDING_CLOSE_AFTER_S` / `FUNDING_SCAN_BEFORE_S` | `2` / `1` / `30` | Segundos antes del cobro para abrir, después para cerrar y antes para consultar el funding. |
| `KLINE_BOTS_ENABLED` | `false` | Activa los dos bots de velas 1m (abre el stream de velas). |
| `TICKER_MODE` | `scan` | 24 h por WebSocket: exploración cada 5 min (`scan`) o abierto siempre (`ws`). |
| `TICKER_SCAN_S` | `30` | Segundos máximos de cada exploración del mercado (la diaria los usa enteros). |
| `TICKER_SCAN_QUICK` | `true` | Corta las exploraciones de cada ciclo en cuanto llegó todo el mercado activo. |
| `SYMBOL_SCAN_HOURS` | `24` | Cada cuánto la exploración rehace la lista de símbolos. |
| `MIN_HOLD_S` | `2` | Segundos mínimos entre la apertura y un cierre por TP/SL, ratio o RSI/VWAP (editable en la web). |
| `EXECUTOR_RECOVER` | `true` | Tras un reinicio sin estado guardado, recupera del executor (`GET /api/state`) las abiertas del bot. Es la única consulta al executor. |
| `IND_RSI_PERIOD` / `IND_RSI_LEVEL` / `IND_VWAP_K` | `14` / `13` / `2.5` | Valores iniciales del TP por RSI + VWAP (luego se editan en la web). |
| `RATIO_POLL_DELAY_S` | `180` | Segundos tras cada bloque de 5 min (:00/:05) antes de consultar el ratio. |
| `IND_EXCHANGES` | `bybit,kucoin,coinbase,mexc,binance` | Orden de los exchanges para las velas del RSI/VWAP. |
| `ENTRY_SIGNAL_STATS` | `true` | Guarda la señal de apertura (5 m, 1 h, 4 h, RSI 1m) con una petición de velas de futuros por apertura. |
| `BINANCE_KLINES_CHUNK` | `499` | Velas por petición cuando hay que pedirlas a Binance (≤499 = peso 2). |
| `REST_WEIGHT_BUDGET` | `1920` | Peso por minuto (`X-MBX-USED-WEIGHT-1M`) a partir del cual una ruta de Binance descansa hasta el minuto siguiente. |
| `WATCH_LIVE_PRICE` | `true` | Precio en vivo `markPrice` (cada 3 s) para los vigilados sin posición (`false` = solo los que tienen posición). |
| `WS_SYMBOL_STREAM` | auto | Stream de precio por posición: `aggTrade` (solo ratio) o `bookTicker` (con velas). |
| `WS_ALL_MARKET` / `WS_ALL_TICKER` | `false` | Streams de todo el mercado en `WS.py` (mucho tráfico). |
| `STATUS_POLL_MS` | `3000` | Intervalo de consulta del panel. |
| `RECOVERY_FILE` | `/tmp/botkline_recovery.json` | Copia local de posiciones abiertas e historial. Upstash está desactivado por ahora: en Render free las posiciones abiertas se pierden al reiniciar. |

## Endpoints

| Ruta | Uso |
| --- | --- |
| `GET /` | Panel con los dos bots: posiciones, señales, cierres, eventos y link del executor. |
| `GET /api/status` | Estado en JSON. `?engine=ratio|ratio_tp|ratio_rev|close|live` manda el detalle (señales, cierres, MFE/MAE) solo de ese bot. |
| `GET/POST /api/executor` | Ver o cambiar el link del Executor (común). |
| `GET/POST /api/config` | Ver o cambiar el % de la señal y del TP de un bot (`engine`). |
| `POST /api/close/<trade_id>` | Cierre manual de una posición (`/api/close/<SÍMBOLO>?engine=live` cierra todas las del par en ese bot). |
| `GET /api/trades?engine=` | Historial de cierres de un bot, o de los dos. |
| `GET /api/trades.csv?engine=` | Historial con MFE/MAE en CSV. |
| `POST /api/block` | Bloquear o permitir LONG o SHORT en un bot. |
| `GET/POST /api/ratio` | Ver o cambiar los bots de ratio: vigilancia y rango (comunes), `tp_pct`, `sl_pct`, `ratio_exit`; con `"engine": "ratio_rev"`, la salida y la venganza de ese bot. |
| `GET/POST /api/funding` | Bot de funding: `min_pct`, `notional`, `open_before_s`, `close_after_s`, `scan_before_s`; estado de la última consulta. |
| `GET/POST /api/global` | Modo invertido, objetivo en USD, fee y demora mínima `min_hold_s` (comunes). |
| `GET/POST /api/indicators` | TP por RSI + VWAP: `{"engine": "ratio", "enabled": true}` por bot; `rsi_period`, `rsi_level`, `vwap_k`, `use_rsi`, `use_vwap` comunes. |
| `POST /api/realized/reset` | Poner a cero el PnL realizado de un bot (`{"engine": "ratio"}`); el historial se conserva. |
| `POST /api/pause` | Pausar o reanudar un bot. |
| `POST /api/close-all` | Cerrar todas las posiciones (de un bot con `engine`). |
| `POST /api/session/reset` | Poner a cero el contador del objetivo. |
| `GET /health` | Chequeo ligero con el tráfico de red. |
| `GET /api/recovery` | Diagnóstico de la persistencia. |

## Ejecutar local

```bash
pip install -r requirements.txt
python app.py          # http://localhost:8000
python -m pytest tests
```

## Deploy en Render

`render.yaml` define el servicio y las variables. La estrategia, los bots, la API y el panel están en `app.py` (las reglas puras tienen pruebas en `tests/test_strategy.py`).
