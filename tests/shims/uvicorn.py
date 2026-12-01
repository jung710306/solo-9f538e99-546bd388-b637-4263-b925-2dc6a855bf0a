"""最小 uvicorn 垫片：单事件循环 + 真实 HTTP 线程服务器。

控制器在唯一的 asyncio 循环里跑引擎；HTTP 请求由线程服务器接收后，
通过 run_coroutine_threadsafe 投递回该循环，保证所有状态访问同循环。
离线测试用，不随镜像发布。
"""
from __future__ import annotations

import asyncio
import json
import threading
from contextlib import asynccontextmanager
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import fastapi as _fastapi  # 垫片版


class _Handler(BaseHTTPRequestHandler):
    def log_message(self, fmt, *args):  # 安静点
        pass

    def _dispatch(self):
        length = int(self.headers.get("Content-Length", "0") or 0)
        body = self.rfile.read(length) if length else b""
        app: _fastapi.FastAPI = self.server.app
        loop: asyncio.AbstractEventLoop = self.server.loop
        future = asyncio.run_coroutine_threadsafe(
            app.handle(self.command, self.path, dict(self.headers), body), loop
        )
        try:
            status, payload = future.result(timeout=30)
        except Exception as exc:  # noqa: BLE001
            status, payload = 500, {"detail": repr(exc)}
        if isinstance(payload, _fastapi.Response):
            data = payload.body
            self.send_response(payload.status_code)
            self.send_header("Content-Type", payload.media_type)
        else:
            data = _fastapi.FastAPI.dumps(payload)
            self.send_response(status)
            self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    do_GET = _dispatch
    do_POST = _dispatch


def run(app, host: str, port: int, log_level: str = "info"):
    loop = asyncio.new_event_loop()
    asyncio.set_event_loop(loop)
    ready = threading.Event()

    async def _main():
        if app.lifespan_cm is not None:
            cm = app.lifespan_cm(app)
            await cm.__aenter__()
            self_exit = cm
        else:
            self_exit = None
        ready.set()
        try:
            # 常驻直到服务器关停
            while not server_holder["stop"]:
                await asyncio.sleep(0.2)
        finally:
            if self_exit is not None:
                await self_exit.__aexit__(None, None, None)

    server_holder = {"stop": False}
    try:
        httpd = ThreadingHTTPServer((host, port), _Handler)
    except OSError as exc:
        ready.set()
        raise
    httpd.app = app
    httpd.loop = loop

    t = threading.Thread(target=loop.run_until_complete, args=(_main(),), daemon=True)
    t.start()
    if not ready.wait(timeout=10):
        raise RuntimeError("app startup timeout")
    try:
        httpd.serve_forever(poll_interval=0.2)
    except KeyboardInterrupt:
        pass
    finally:
        server_holder["stop"] = True
        httpd.shutdown()
        httpd.server_close()
        t.join(timeout=5)
