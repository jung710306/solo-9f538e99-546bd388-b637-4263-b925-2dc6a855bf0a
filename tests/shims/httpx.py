"""最小 httpx 垫片：AsyncClient/HTTPError，基于 urllib 的真实 HTTP 调用。

控制器与样例进程都通过它访问真实 HTTP 端口；离线测试用，不随镜像发布。
"""
from __future__ import annotations

import json as _json
import urllib.error
import urllib.request


class HTTPError(Exception):
    pass


class _Response:
    def __init__(self, status_code: int, content: bytes):
        self.status_code = status_code
        self.content = content

    def json(self):
        return _json.loads(self.content.decode("utf-8"))

    def raise_for_status(self):
        if self.status_code >= 400:
            raise HTTPError(f"HTTP {self.status_code}")


class AsyncClient:
    def __init__(self, timeout: float = 5.0):
        self.timeout = timeout

    async def get(self, url: str) -> _Response:
        return self._request("GET", url, None)

    async def post(self, url: str, json=None) -> _Response:
        data = _json.dumps(json, ensure_ascii=False).encode("utf-8") if json is not None else None
        return self._request("POST", url, data)

    def _request(self, method: str, url: str, data: bytes | None) -> _Response:
        req = urllib.request.Request(url, data=data, method=method)
        if data is not None:
            req.add_header("Content-Type", "application/json")
        try:
            with urllib.request.urlopen(req, timeout=self.timeout) as resp:
                return _Response(resp.status, resp.read())
        except urllib.error.HTTPError as exc:
            return _Response(exc.code, exc.read())
        except (urllib.error.URLError, TimeoutError, OSError) as exc:
            raise HTTPError(repr(exc)) from exc

    async def aclose(self) -> None:
        return None

    async def __aenter__(self):
        return self

    async def __aexit__(self, exc_type, exc, tb):
        await self.aclose()
        return False
