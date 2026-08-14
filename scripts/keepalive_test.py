"""WS keepalive e2e: 验证服务端保活 ping 与连接稳定性。"""
import asyncio
import json
import os
import time

import aiohttp

BASE = os.environ.get("NECORE_BASE", "http://127.0.0.1:3000/necore")
ADMIN_PASSWORD = os.environ.get("NECORE_ADMIN_PASSWORD", "")


async def main():
    assert ADMIN_PASSWORD, "请设置 NECORE_ADMIN_PASSWORD（后端启动日志中的初始管理员密码）"
    async with aiohttp.ClientSession() as session:
        # 1. 登录
        async with session.post(f"{BASE}/auth/login", json={"username": "admin", "password": ADMIN_PASSWORD}) as r:
            body = await r.json()
            assert r.status == 200, body
            token = body["token"]

        # 2. 创建 bot token（唯一名称，避免重复运行冲突）
        import uuid

        bot_name = f"keepalive-{uuid.uuid4().hex[:8]}"
        async with session.post(f"{BASE}/bots/token", json={"name": bot_name}, headers={"Authorization": f"Bearer {token}"}) as r:
            body = await r.json()
            assert r.status == 201, body
            plain = body["plain_token"]
            print(f"[setup] bot token created: {plain[:12]}...")

        # 3. 连接 WS（模拟插件行为：30s 心跳）
        url = f"ws://127.0.0.1:3000/necore/bots/ws/updates/{bot_name}"
        headers = {"Authorization": f"Bearer {plain}"}
        pings = []
        start = time.monotonic()
        async with session.ws_connect(url, headers=headers, heartbeat=20, autoping=True, timeout=15) as ws:
            print("[ws] connected at t=0s")
            heartbeat_task = asyncio.create_task(heartbeat_loop(ws))
            try:
                while True:
                    elapsed = time.monotonic() - start
                    if elapsed > 70:
                        break
                    try:
                        msg = await asyncio.wait_for(ws.receive(), timeout=25)
                    except asyncio.TimeoutError:
                        print(f"[ws] no data for 25s at t={elapsed:.0f}s (unexpected)")
                        return False
                    if msg.type == aiohttp.WSMsgType.TEXT:
                        payload = json.loads(msg.data)
                        if payload.get("event") == "ping":
                            pings.append(elapsed)
                            print(f"[ws] server ping at t={elapsed:.0f}s")
                    elif msg.type in (aiohttp.WSMsgType.CLOSED, aiohttp.WSMsgType.CLOSE, aiohttp.WSMsgType.ERROR):
                        print(f"[ws] CONNECTION CLOSED at t={elapsed:.0f}s, type={msg.type}")
                        return False
            finally:
                heartbeat_task.cancel()

        print(f"[ws] connection alive after 70s; received {len(pings)} server pings: {[f'{p:.0f}s' for p in pings]}")
        return len(pings) >= 2


async def heartbeat_loop(ws):
    """模拟插件心跳：每 30s 发送一次。"""
    try:
        while True:
            await asyncio.sleep(30)
            await ws.send_json({"type": "heartbeat", "identifier": "keepalive-test", "time": int(time.time())})
            print("[hb] client heartbeat sent")
    except asyncio.CancelledError:
        pass


if __name__ == "__main__":
    ok = asyncio.run(main())
    print("KEEPALIVE_TEST:", "PASS" if ok else "FAIL")
