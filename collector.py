import asyncio
import json
import os
import time
import aiohttp
from aiohttp import web
import websockets

# Configuración de Firebase
FIREBASE_URL = os.getenv(
    "FIREBASE_URL",
    "https://firebaseio.com",
).rstrip("/")
FIREBASE_SECRET = os.getenv(
    "FIREBASE_SECRET",
    "KXrrn8EoLXb4sjVQeA8LpIQ0M9vkjcsz0FtB4BhA",
)

SYMBOL = "btcusdt"
BINANCE_WS = f"wss://https://binance.com{SYMBOL}@forceOrder"
RETENTION_SECONDS = 26 * 3600  # Conserva 26 horas para tener 24h completas

# Acumulador en memoria: { minuto_ts: { "96500": {"L": 1200.5, "S": 0.0} } }
buffer = {}
dirty_minutes = set()

stats = {
    "status": "INICIANDO",
    "ws_connected": False,
    "total_captured": 0,
    "last_liq_time": "Ninguna aún",
    "last_liq_detail": "-",
    "started_at": time.strftime("%Y-%m-%d %H:%M:%S UTC", time.gmtime()),
}


def get_minute_ts(ts_sec: float) -> str:
    return str(int(ts_sec // 60) * 60)


async def binance_listener():
    while True:
        try:
            async with websockets.connect(BINANCE_WS, ping_interval=20, ping_timeout=20) as ws:
                stats["ws_connected"] = True
                stats["status"] = "ACTIVO - ESCUCHANDO BINANCE"
                print("[WS] Conectado a Binance Futures forceOrder")

                async for raw_msg in ws:
                    msg = json.loads(raw_msg)
                    data = msg.get("data", msg)
                    order = data.get("o", {})

                    if order.get("s") != "BTCUSDT":
                        continue
                    if order.get("z") != "FILLED":
                        continue

                    ap = float(order.get("ap", 0))
                    p = float(order.get("p", 0))
                    price = ap if ap > 0 else p
                    qty = float(order.get("q", 0))
                    usd = round(price * qty, 2)

                    if usd <= 0:
                        continue

                    # SELL en orden forzada = Long liquidado (L)
                    # BUY en orden forzada = Short liquidado (S)
                    side_key = "L" if order.get("S") == "SELL" else "S"
                    price_level = str(int(round(price)))

                    event_sec = float(order.get("T", time.time() * 1000)) / 1000.0
                    min_key = get_minute_ts(event_sec)

                    if min_key not in buffer:
                        buffer[min_key] = {}
                    if price_level not in buffer[min_key]:
                        buffer[min_key][price_level] = {"L": 0.0, "S": 0.0}

                    buffer[min_key][price_level][side_key] = round(
                        buffer[min_key][price_level][side_key] + usd, 2
                    )
                    dirty_minutes.add(min_key)

                    stats["total_captured"] += 1
                    stats["last_liq_time"] = time.strftime("%Y-%m-%d %H:%M:%S UTC", time.gmtime())
                    tipo = "LONG" if side_key == "L" else "SHORT"
                    stats["last_liq_detail"] = f"{tipo} ${usd:,.2f} @ ${price:,.1f}"

        except Exception as e:
            stats["ws_connected"] = False
            stats["status"] = f"RECONECTANDO ({e})"
            print(f"[WS] Error: {e}. Reintentando en 2s...")
            await asyncio.sleep(2)


async def firebase_flusher(session: aiohttp.ClientSession):
    while True:
        await asyncio.sleep(3)
        if not dirty_minutes:
            continue

        to_send = list(dirty_minutes)
        dirty_minutes.clear()
        current_min = get_minute_ts(time.time())

        for min_key in to_send:
            payload = buffer.get(min_key)
            if not payload:
                continue

            url = f"{FIREBASE_URL}/liq_1m/{min_key}.json?auth={FIREBASE_SECRET}"
            try:
                # PUT reemplaza el minuto completo con la suma acumulada en RAM
                async with session.put(url, json=payload, timeout=10) as resp:
                    if resp.status == 200:
                        # Si el minuto ya cerró (no es el actual), lo sacamos de RAM
                        if min_key != current_min:
                            buffer.pop(min_key, None)
                    else:
                        dirty_minutes.add(min_key)
                        print(f"[FIREBASE] Error HTTP {resp.status} al subir minuto {min_key}")
            except Exception as e:
                dirty_minutes.add(min_key)
                print(f"[FIREBASE] Fallo de red: {e}")


async def cleanup_old_data(session: aiohttp.ClientSession):
    while True:
        await asyncio.sleep(1800)  # Cada 30 minutos
        cutoff = int(time.time()) - RETENTION_SECONDS
        url_keys = f"{FIREBASE_URL}/liq_1m.json?shallow=true&auth={FIREBASE_SECRET}"

        try:
            async with session.get(url_keys, timeout=15) as resp:
                if resp.status != 200:
                    continue
                keys_data = await resp.json()
                if not isinstance(keys_data, dict):
                    continue

                deleted = 0
                for k in keys_data.keys():
                    if k.isdigit() and int(k) < cutoff:
                        del_url = f"{FIREBASE_URL}/liq_1m/{k}.json?auth={FIREBASE_SECRET}"
                        async with session.delete(del_url, timeout=10):
                            deleted += 1
                if deleted > 0:
                    print(f"[CLEANUP] Eliminados {deleted} minutos antiguos (>26h)")
        except Exception as e:
            print(f"[CLEANUP] Error limpiando historial: {e}")


async def handle_health(request):
    return web.json_response({
        "service": "BTCUSDT Liquidation Collector",
        "minutes_in_ram": len(buffer),
        **stats
    })


async def main():
    port = int(os.getenv("PORT", 10000))
    app = web.Application()
    app.router.add_get("/", handle_health)
    app.router.add_get("/health", handle_health)

    runner = web.AppRunner(app)
    await runner.setup()
    site = web.TCPSite(runner, "0.0.0.0", port)
    await site.start()
    print(f"[WEB] Servidor activo en puerto {port}")

    async with aiohttp.ClientSession() as session:
        await asyncio.gather(
            binance_listener(),
            firebase_flusher(session),
            cleanup_old_data(session),
        )


if __name__ == "__main__":
    asyncio.run(main())
