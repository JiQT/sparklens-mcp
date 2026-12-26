"""Local browser interface, with same-origin mutations and no credential storage."""

import logging
import os
from contextlib import asynccontextmanager
from pathlib import Path

import uvicorn
from fastapi import FastAPI, HTTPException
from fastapi import Request as WebRequest
from fastapi.responses import FileResponse, JSONResponse
from fastapi.staticfiles import StaticFiles
from mcp import Client
from starlette.middleware.trustedhost import TrustedHostMiddleware

from .agent import Request, applications, investigate
from .models import PROVIDERS, configured

STATIC = Path(__file__).parent / "static"
app = FastAPI(title="SparkLens", docs_url=None, redoc_url=None, openapi_url=None)
app.add_middleware(
    TrustedHostMiddleware, allowed_hosts=["localhost", "127.0.0.1", "testserver"]
)
app.mount("/static", StaticFiles(directory=STATIC), name="static")


@asynccontextmanager
async def session():
    from spark_history_mcp.core.app import mcp

    async with Client(mcp, mode="legacy", cache=None) as client:
        yield client


@app.middleware("http")
async def local_only(request: WebRequest, call_next):
    origin = request.headers.get("origin")
    if request.method == "POST" and (
        origin != str(request.base_url).rstrip("/")
        or request.headers.get("x-sparklens") != "1"
    ):
        return JSONResponse({"detail": "请从本地页面发起调查"}, status_code=403)
    response = await call_next(request)
    response.headers["Content-Security-Policy"] = (
        "default-src 'self'; style-src 'self' 'unsafe-inline'; frame-ancestors 'none'; object-src 'none'; base-uri 'none'"
    )
    response.headers["Cache-Control"] = "no-store"
    return response


@app.get("/")
async def home():
    return FileResponse(STATIC / "index.html")


@app.get("/api/apps")
async def catalog():
    try:
        async with session() as c:
            rows = await applications(c)
            count = len((await c.list_tools()).tools)
        return dict(
            apps=rows, tools=count, providers={p: configured(p) for p in PROVIDERS}
        )
    except Exception as exc:
        raise HTTPException(
            503, "无法读取 Spark History Server，请检查 18080 端口及服务状态。"
        ) from exc


@app.post("/api/investigate")
async def run(req: Request):
    if req.provider != "offline" and not configured(req.provider):
        raise HTTPException(400, "当前服务未配置该模型密钥")
    try:
        async with session() as client:
            return await investigate(client, req)
    except Exception as exc:
        raise HTTPException(
            502, "调查未完成，请确认应用及 Stage 已完成且日志可读，或缩小调查范围。"
        ) from exc


def main():
    os.environ["LANGCHAIN_TRACING_V2"] = "false"
    os.environ["LANGSMITH_TRACING"] = "false"
    os.environ.setdefault("AWS_EC2_METADATA_DISABLED", "true")
    os.environ.setdefault("SHS_SERVERS__LOCAL__URL", "http://localhost:18080")
    os.environ.setdefault("SHS_MCP__TRANSPORT", "stdio")
    logging.getLogger("httpx").setLevel(logging.WARNING)
    uvicorn.run(app, host="127.0.0.1", port=18765, proxy_headers=False)


if __name__ == "__main__":
    main()
