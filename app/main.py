"""FastAPI 入口：版本上传 / 换版 / 传输状态查询，并在同一进程内启动 TFTP 服务。

启动（容器内）：
    uvicorn app.main:app --host 0.0.0.0 --port 8000

本地非 root 调试（TFTP 用高端口）：
    DATA_DIR=./data TFTP_PORT=16969 python -m uvicorn app.main:app --port 8000
"""

from __future__ import annotations

import logging
from contextlib import asynccontextmanager
from typing import Any

from fastapi import FastAPI, File, Form, HTTPException, Request, UploadFile

from . import __version__
from .config import Settings
from .registry import TransferRegistry
from .storage import (
    InvalidVersionId,
    UploadTooLarge,
    VersionConflict,
    VersionStore,
)
from .tftp import TftpServer

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s [%(name)s] %(message)s",
)
log = logging.getLogger("boot-service")

TRUTHY = {"1", "true", "yes", "on", "y", "新"}


def _is_truthy(value: str | bool | None) -> bool:
    if isinstance(value, bool):
        return value
    return (value or "").strip().lower() in TRUTHY


def create_app(settings: Settings | None = None) -> FastAPI:
    settings = settings or Settings.from_env()

    @asynccontextmanager
    async def lifespan(app: FastAPI):
        store = VersionStore(settings.data_dir, max_file_size=settings.max_file_size)
        registry = TransferRegistry()
        tftp_server = TftpServer(settings, store, registry)
        await tftp_server.start()
        app.state.store = store
        app.state.registry = registry
        app.state.tftp = tftp_server
        log.info(
            "服务就绪：HTTP %s:%d，数据卷 %s，当前激活版本 %s",
            settings.http_host, settings.http_port, settings.data_dir,
            store.active_id or "<none>",
        )
        try:
            yield
        finally:
            await tftp_server.stop()

    app = FastAPI(
        title="TFTP 裸机引导版本服务",
        version=__version__,
        description=(
            "FastAPI 管理引导文件版本（上传/换版/传输状态），"
            "同进程以 UDP 实现 TFTP octet 读服务。"
        ),
        lifespan=lifespan,
    )
    app.state.settings = settings

    # ----------------------------------------------------------------- health
    @app.get("/healthz", tags=["system"])
    async def healthz(request: Request) -> dict[str, Any]:
        store: VersionStore = request.app.state.store
        return {
            "status": "ok",
            "version": __version__,
            "active_version_id": store.active_id,
            "max_file_size_bytes": settings.max_file_size,
            "tftp": {"host": settings.tftp_host, "port": settings.tftp_port},
            "http": {"host": settings.http_host, "port": settings.http_port},
        }

    @app.get("/", tags=["system"])
    async def index() -> dict[str, Any]:
        return {
            "service": "tftp-boot-version-server",
            "docs": "/docs",
            "endpoints": [
                "POST /api/versions (multipart 上传新版)",
                "GET  /api/versions (版本列表)",
                "POST /api/versions/{version_id}/activate (换版)",
                "GET  /api/active (当前选中版本)",
                "GET  /api/transfers (传输列表/状态)",
                "GET  /api/transfers/{transfer_id} (单笔详情)",
                "UDP  <tftp_port>  TFTP octet RRQ",
            ],
        }

    # --------------------------------------------------------------- versions
    @app.get("/api/versions", tags=["versions"])
    async def list_versions(request: Request) -> dict[str, Any]:
        store: VersionStore = request.app.state.store
        active_id = store.active_id
        return {
            "active_version_id": active_id,
            "versions": [
                {**info.to_dict(), "active": info.id == active_id}
                for info in store.list_versions()
            ],
        }

    @app.post("/api/versions", tags=["versions"], status_code=201)
    async def upload_version(
        request: Request,
        file: UploadFile = File(..., description="引导文件；必须严格小于 16 MiB"),
        version_id: str | None = Form(None, description="自定义版本 ID；缺省自动生成"),
        tftp_name: str | None = Form(None, description="TFTP RRQ 匹配的逻辑文件名；默认取上传文件名"),
        note: str = Form(""),
        activate: str = Form("false", description="上传后是否立即换版（true/false）"),
    ) -> dict[str, Any]:
        store: VersionStore = request.app.state.store
        try:
            info = store.save_upload(
                filename=file.filename or "boot.bin",
                src=file.file,
                version_id=version_id,
                tftp_name=tftp_name,
                note=note,
            )
        except UploadTooLarge as exc:
            log.info("上传被拒（超过 16 MiB）：%s", exc)
            raise HTTPException(status_code=413, detail=str(exc)) from exc
        except VersionConflict as exc:
            raise HTTPException(status_code=409, detail=str(exc)) from exc
        except InvalidVersionId as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc

        became_active = False
        if _is_truthy(activate):
            store.set_active(info.id)
            became_active = True
        log.info(
            "新版本已上传：id=%s name=%s size=%d activate=%s",
            info.id, info.tftp_name, info.size, became_active,
        )
        return {
            "version": info.to_dict(),
            "active_version_id": store.active_id,
            "activated": became_active or store.active_id == info.id,
        }

    @app.post("/api/versions/{version_id}/activate", tags=["versions"])
    async def activate_version(version_id: str, request: Request) -> dict[str, Any]:
        store: VersionStore = request.app.state.store
        try:
            info = store.set_active(version_id)
        except KeyError as exc:
            raise HTTPException(status_code=404, detail=f"版本 {version_id} 不存在") from exc
        log.info("换版：active -> %s（tftp_name=%s）", info.id, info.tftp_name)
        return {"active": info.to_dict()}

    @app.get("/api/active", tags=["versions"])
    async def get_active(request: Request) -> dict[str, Any]:
        store: VersionStore = request.app.state.store
        active = store.active_version
        return {"active": active.to_dict() if active else None}

    # ------------------------------------------------------------- transfers
    @app.get("/api/transfers", tags=["transfers"])
    async def list_transfers(
        request: Request, status: str | None = None
    ) -> dict[str, Any]:
        registry: TransferRegistry = request.app.state.registry
        if status is not None and status not in {"in_progress", "completed", "failed"}:
            raise HTTPException(
                status_code=400,
                detail="status 只能是 in_progress / completed / failed",
            )
        items = registry.snapshots(status=status)
        counts = {"in_progress": 0, "completed": 0, "failed": 0}
        for item in registry.snapshots():
            counts[item["status"]] = counts.get(item["status"], 0) + 1
        return {"counts": counts, "transfers": items}

    @app.get("/api/transfers/{transfer_id}", tags=["transfers"])
    async def get_transfer(transfer_id: str, request: Request) -> dict[str, Any]:
        registry: TransferRegistry = request.app.state.registry
        session = registry.get(transfer_id)
        if session is None:
            raise HTTPException(status_code=404, detail=f"传输记录 {transfer_id} 不存在")
        return session.snapshot()

    return app


# 供 `uvicorn app.main:app` 使用的默认应用（配置来自环境变量）。
app = create_app()
