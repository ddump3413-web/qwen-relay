# === Relay cell: stable phone link via Render (paste as a new cell AFTER server READY) ===
# 1) Set RELAY_URL to your Render app, RELAY_TOKEN to the Render env value.
# 2) LLAMA_API_KEY: paste the key printed by Cell 1/6 this session.
import subprocess, sys
subprocess.run([sys.executable, "-m", "pip", "install", "-q", "websockets", "httpx"], check=True)

import os
os.environ["RELAY_URL"] = "wss://qwen-relay.onrender.com/agent"   # <-- your Render URL
os.environ["RELAY_TOKEN"] = "PASTE_RELAY_TOKEN_HERE"              # <-- from Render env
os.environ["LLAMA_API_KEY"] = "PASTE_LLAMA_API_KEY_HERE"          # <-- from Cell 1/6
os.environ["LLAMA_BASE"] = "http://127.0.0.1:8090"

import asyncio
import base64
import json
import os

import httpx
import websockets

RELAY_URL = os.environ.get("RELAY_URL", "wss://qwen-relay.onrender.com/agent")
RELAY_TOKEN = os.environ.get("RELAY_TOKEN", "")
LLAMA_API_KEY = os.environ.get("LLAMA_API_KEY", "")
LLAMA_BASE = os.environ.get("LLAMA_BASE", "http://127.0.0.1:8090").rstrip("/")

DROP_HEADERS = {"host", "content-length", "connection", "authorization"}


async def handle(ws, msg, tasks):
    rid = msg["id"]
    headers = {k: v for k, v in (msg.get("headers") or {}).items()
               if k.lower() not in DROP_HEADERS}
    if LLAMA_API_KEY:
        headers["Authorization"] = f"Bearer {LLAMA_API_KEY}"
    body = base64.b64decode(msg.get("body_b64") or "")
    try:
        async with httpx.AsyncClient(timeout=httpx.Timeout(7200.0, connect=10.0), trust_env=False) as client:
            async with client.stream(msg.get("method", "POST"),
                                     LLAMA_BASE + msg["path"],
                                     headers=headers, content=body) as resp:
                await ws.send(json.dumps({
                    "id": rid, "type": "head", "status": resp.status_code,
                    "headers": dict(resp.headers),
                }))
                async for chunk in resp.aiter_bytes():
                    if chunk:
                        await ws.send(json.dumps({
                            "id": rid, "type": "chunk",
                            "data_b64": base64.b64encode(chunk).decode(),
                        }))
        await ws.send(json.dumps({"id": rid, "type": "end"}))
    except asyncio.CancelledError:
        raise
    except Exception as e:  # noqa: BLE001 - report to relay, keep agent alive
        try:
            await ws.send(json.dumps({"id": rid, "type": "error", "message": str(e)}))
        except Exception:
            pass
    finally:
        tasks.pop(rid, None)


async def run_once():
    url = f"{RELAY_URL}?token={RELAY_TOKEN}"
    async with websockets.connect(url, max_size=8 * 1024 * 1024,
                                  ping_interval=20, ping_timeout=20) as ws:
        print("relay agent connected:", RELAY_URL, flush=True)
        tasks = {}
        async for raw in ws:
            try:
                msg = json.loads(raw)
            except ValueError:
                continue
            if msg.get("type") == "abort":
                t = tasks.pop(msg.get("id"), None)
                if t:
                    t.cancel()
                continue
            if "id" in msg and "path" in msg:
                tasks[msg["id"]] = asyncio.create_task(handle(ws, msg, tasks))


async def main():
    if not RELAY_TOKEN:
        raise SystemExit("RELAY_TOKEN not set")
    delay = 2
    while True:
        try:
            await run_once()
            delay = 2
        except Exception as e:  # noqa: BLE001 - reconnect forever
            print(f"relay agent disconnected ({e}); retry in {delay}s", flush=True)
        await asyncio.sleep(delay)
        delay = min(delay * 2, 30)



import threading
def _relay_thread():
    asyncio.run(main())
_t = threading.Thread(target=_relay_thread, daemon=True)
_t.start()
print("relay agent starting in background — phone URL is your Render app URL (never changes)")
