"""最小 FastAPI 垫片：路由 + JSON 请求体校验 + 真实 HTTP 服务（经 uvicorn 垫片）。

只实现本演练用到的装饰器/异常/ lifespan 语义；离线测试用，不随镜像发布。
"""
from __future__ import annotations

import asyncio
import inspect
import json
import typing
import urllib.parse
from http import HTTPStatus

try:  # 兼容作为顶层模块（PYTHONPATH 指向 shims/）与包成员两种导入方式
    from .pydantic import BaseModel
except ImportError:  # pragma: no cover
    from pydantic import BaseModel


class HTTPException(Exception):
    def __init__(self, status_code: int, detail: str):
        self.status_code = status_code
        self.detail = detail
        super().__init__(f"{status_code}: {detail}")


class Response:
    """样例进程 healthz 用的自定义状态码响应（垫片：由 uvicorn 垫片识别）。"""

    def __init__(self, content="", status_code=200, media_type="text/plain; charset=utf-8"):
        self.body = content.encode("utf-8") if isinstance(content, str) else content
        self.status_code = status_code
        self.media_type = media_type


class _Route:
    def __init__(self, method, path, handler):
        self.method = method
        # /groups/{name} -> 正则片段与参数名
        self.raw = path
        self.handler = handler
        self.params: list[str] = []
        pattern = ""
        for part in path.split("/")[1:]:   # 跳过根路径 split 出的首空段
            if part.startswith("{") and part.endswith("}"):
                p = part[1:-1]
                self.params.append(p)
                pattern += "/([^/]+)"
            else:
                pattern += "/" + part
        self.pattern = pattern or "/"

    def match(self, method, path):
        if method != self.method:
            return None
        import re
        m = re.fullmatch(self.pattern, path)
        if not m:
            return None
        return dict(zip(self.params, m.groups()))


class FastAPI:
    def __init__(self, title="", version="", description="", lifespan=None):
        self.title = title
        self.version = version
        self.description = description
        self.lifespan_cm = lifespan
        self.routes: list[_Route] = []
        # 真实 FastAPI 默认提供 Swagger UI；垫片给一个等价的可访问页面
        self.add_route("GET", "/docs", self._docs)
        self.add_route("GET", "/openapi.json", self._openapi)

    def _docs(self):
        return Response(
            f"<html><head><title>{self.title}</title></head><body>"
            f"<h1>{self.title} v{self.version}</h1><pre>{self.description}</pre>"
            f"<p>Swagger UI（垫片占位，生产环境为真实 /docs）</p></body></html>",
            status_code=200, media_type="text/html; charset=utf-8",
        )

    def _openapi(self):
        return {"title": self.title, "version": self.version,
                "paths": {r.raw: [r.method] for r in self.routes}}

    def add_route(self, method, path, handler):
        self.routes.append(_Route(method, path, handler))

    def get(self, path):
        def deco(fn):
            self.add_route("GET", path, fn)
            return fn
        return deco

    def post(self, path):
        def deco(fn):
            self.add_route("POST", path, fn)
            return fn
        return deco

    async def handle(self, method, path, headers, body: bytes):
        parsed = urllib.parse.urlsplit(path)
        for route in self.routes:
            kwargs = route.match(method, parsed.path)
            if kwargs is None:
                continue
            sig = inspect.signature(route.handler)
            # 解析字符串注解（from __future__ import annotations 下注解都是 str）
            try:
                hints = typing.get_type_hints(route.handler)
            except Exception:
                hints = {}
            # 请求体参数：类型为 BaseModel 子类
            if body:
                try:
                    payload = json.loads(body.decode("utf-8"))
                except json.JSONDecodeError:
                    payload = None
                for pname, p in sig.parameters.items():
                    ann = hints.get(pname, p.annotation)
                    if isinstance(ann, type) and issubclass(ann, BaseModel) and payload is not None:
                        kwargs[pname] = ann(**payload)
            try:
                result = route.handler(**kwargs)
                if inspect.iscoroutine(result):
                    result = await result
            except HTTPException as exc:
                return exc.status_code, {"detail": exc.detail}
            if isinstance(result, Response):
                return result.status_code, result
            return 200, self._jsonable(result)
        return 404, {"detail": f"no route for {method} {parsed.path}"}

    @staticmethod
    def _jsonable(obj):
        if hasattr(obj, "dict"):
            return obj.dict()
        if isinstance(obj, dict):
            return {k: FastAPI._jsonable(v) for k, v in obj.items()}
        if isinstance(obj, (list, tuple)):
            return [FastAPI._jsonable(v) for v in obj]
        return obj

    @staticmethod
    def dumps(payload) -> bytes:
        return json.dumps(payload, ensure_ascii=False, default=str).encode("utf-8")
