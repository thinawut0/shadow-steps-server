#!/usr/bin/env python3
"""
Shadow Steps relay server — จับคู่ผู้เล่น 2 คนด้วยรหัสห้อง แล้วส่งต่อข้อความหากัน
ไม่เก็บข้อมูลเกม ไม่รู้กติกา (เกมคำนวณเองบนมือถือทั้งสองฝั่ง)

รัน:  pip install websockets   แล้ว   python3 relay_server.py [port]
ใช้ได้กับ Render / Fly.io / Railway / VPS (ถ้าอยู่หลัง HTTPS ให้ใช้ wss:// ในเกม)
"""
import asyncio, json, os, sys, time
import websockets

ROOMS = {}   # code -> [ws, ws]
MAX_MSG = 4096


async def handler(ws):
    room = None
    try:
        async for raw in ws:
            if len(raw) > MAX_MSG:
                continue
            try:
                d = json.loads(raw)
            except Exception:
                continue
            t = d.get("t")
            if t == "join" and room is None:
                code = str(d.get("room", ""))[:8].upper()
                if not code:
                    await ws.send(json.dumps({"t": "error", "why": "bad_room"}))
                    continue
                peers = ROOMS.setdefault(code, [])
                peers[:] = [p for p in peers if p.state.name == "OPEN"]
                if len(peers) >= 2:
                    await ws.send(json.dumps({"t": "error", "why": "full"}))
                    continue
                role = len(peers)
                peers.append(ws)
                room = code
                await ws.send(json.dumps({"t": "hello", "role": role, "n": len(peers)}))
                if len(peers) == 2:
                    for p in peers:
                        await p.send(json.dumps({"t": "ready"}))
            elif t == "ping":
                continue
            elif room is not None:
                for p in ROOMS.get(room, []):
                    if p is not ws:
                        try:
                            await p.send(raw)
                        except Exception:
                            pass
    except websockets.ConnectionClosed:
        pass
    finally:
        if room is not None:
            peers = ROOMS.get(room, [])
            if ws in peers:
                peers.remove(ws)
            for p in peers:
                try:
                    await p.send(json.dumps({"t": "left"}))
                except Exception:
                    pass
            if not peers:
                ROOMS.pop(room, None)


async def main():
    port = int(sys.argv[1]) if len(sys.argv) > 1 else int(os.environ.get("PORT", "8765"))
    async with websockets.serve(handler, "0.0.0.0", port, ping_interval=20, ping_timeout=30):
        print(f"relay server listening on :{port}", flush=True)
        await asyncio.Future()


if __name__ == "__main__":
    asyncio.run(main())
