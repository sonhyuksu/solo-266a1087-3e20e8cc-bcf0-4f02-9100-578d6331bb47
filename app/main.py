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
from .config import TFTP_HEADER_BYTES, Settings, validate_payload_limit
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


# 载荷上限（含 4 字节 TFTP 头）在 JSON/表单/查询串里可能使用的字段名。
PAYLOAD_LIMIT_KEYS = (
    "payload_limit_bytes",
    "payload_limit",
    "max_udp_payload",
    "udp_payload_limit",
    "max_udp_payload_bytes",
    "max_payload_bytes",
    "max_payload",
    "datagram_limit",
    "limit",
    "value",
)
# 兼容“按数据块字节数设置”的调用方：block_size 取值域 512~1468，换算成
# 含头的 UDP 载荷上限需 +4。
BLOCK_SIZE_KEYS = ("block_size", "max_block_size", "blksize")


def _coerce_limit(value: Any) -> int:
    """把任意输入交给 config 的严格校验；失败抛 ValueError。"""
    return validate_payload_limit(value)


async def _extract_payload_limit(request: Request) -> int:
    """从 query / JSON / 表单中提取载荷上限。

    约定的规范字段是 ``payload_limit_bytes``（516~1472，含 4B TFTP 头）；
    同时兼容若干常见别名与 ``block_size``（纯数据块长，自动 +4）写法，
    方便 curl 示例与不同自动化调用方。
    """
    # 1) 查询串：?payload_limit=1400 或 ?limit=1400
    for key in PAYLOAD_LIMIT_KEYS:
        if key in request.query_params:
            return _coerce_limit(request.query_params[key])
    for key in BLOCK_SIZE_KEYS:
        if key in request.query_params:
            return _coerce_limit(int(request.query_params[key]) + TFTP_HEADER_BYTES)

    content_type = request.headers.get("content-type", "").lower()

    # 2) JSON body：{"payload_limit_bytes": 1400} / {"block_size": 1396} / 裸数字
    if "application/json" in content_type:
        try:
            body = await request.json()
        except Exception as exc:  # noqa: BLE001
            raise ValueError(f"请求体不是合法 JSON：{exc}") from exc
        if isinstance(body, dict):
            for key in PAYLOAD_LIMIT_KEYS:
                if key in body and body[key] is not None:
                    return _coerce_limit(body[key])
            for key in BLOCK_SIZE_KEYS:
                if key in body and body[key] is not None:
                    return _coerce_limit(body[key] + TFTP_HEADER_BYTES)
            raise ValueError(
                "JSON 中缺少载荷上限字段；请提供 payload_limit_bytes（516~1472，含 4 字节 TFTP 头）"
            )
        return _coerce_limit(body)

    # 3) 表单（application/x-www-form-urlencoded 或 multipart）
    if "form" in content_type or "x-www-form-urlencoded" in content_type:
        form = await request.form()
        for key in PAYLOAD_LIMIT_KEYS:
            if key in form and form[key] != "":
                return _coerce_limit(form[key])
        for key in BLOCK_SIZE_KEYS:
            if key in form and form[key] != "":
                return _coerce_limit(int(str(form[key])) + TFTP_HEADER_BYTES)
        raise ValueError("表单中缺少 payload_limit_bytes 字段（516~1472，含 4 字节 TFTP 头）")

    # 4) 无 Content-Type 时尝试把原始体当纯数字
    raw = (await request.body()).decode("utf-8", errors="replace").strip()
    if raw:
        return _coerce_limit(raw)
    raise ValueError(
        "缺少载荷上限：请用 PUT /api/tftp/payload-limit 并提交 "
        '{"payload_limit_bytes": 1400}（取值 516~1472，含 4 字节 TFTP 头）'
    )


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
        tftp_server: TftpServer = request.app.state.tftp
        policy = tftp_server.payload_policy
        return {
            "status": "ok",
            "version": __version__,
            "active_version_id": store.active_id,
            "max_file_size_bytes": settings.max_file_size,
            "tftp": {
                "host": settings.tftp_host,
                "port": settings.tftp_port,
                "payload_limit_bytes": policy.limit,
                "tftp_header_bytes": TFTP_HEADER_BYTES,
                "max_block_size": policy.max_block_size,
            },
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
                "GET  /api/tftp/config (TFTP 运行参数与载荷上限)",
                "GET  /api/tftp/payload-limit (查询 DATA UDP 载荷上限 516~1472，含 4B 头)",
                "PUT  /api/tftp/payload-limit (设置载荷上限；POST 同路径别名；仅影响新传输)",
                "GET  /api/transfers (传输列表/状态，含实际 block_size 与 acknowledged_bytes)",
                "GET  /api/transfers/{transfer_id} (单笔详情)",
                "UDP  <tftp_port>  TFTP octet RRQ（支持 RFC2348 blksize/OACK 协商）",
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

    # ----------------------------------------------------------- tftp tuning
    def _tftp_runtime_config(request: Request) -> dict[str, Any]:
        return {
            "host": settings.tftp_host,
            "port": settings.tftp_port,
            "timeout_seconds": settings.tftp_timeout,
            "max_retries": settings.tftp_max_retries,
        }

    @app.get("/api/tftp/config", tags=["tftp"])
    async def get_tftp_config(request: Request) -> dict[str, Any]:
        """TFTP 运行参数与当前 DATA 载荷上限（含派生的最大块长）。"""
        tftp_server: TftpServer = request.app.state.tftp
        return {
            "runtime": _tftp_runtime_config(request),
            "payload": tftp_server.payload_policy.snapshot(),
        }

    @app.get("/api/tftp/settings", tags=["tftp"])
    async def get_tftp_settings(request: Request) -> dict[str, Any]:
        """`/api/tftp/config` 的兼容别名。"""
        return await get_tftp_config(request)

    @app.get("/api/tftp/payload-limit", tags=["tftp"])
    async def get_payload_limit(request: Request) -> dict[str, Any]:
        """查询当前 DATA 的 UDP 载荷上限（含 4 字节 TFTP 头，516~1472）。"""
        tftp_server: TftpServer = request.app.state.tftp
        return tftp_server.payload_policy.snapshot()

    async def set_payload_limit(request: Request) -> dict[str, Any]:
        """设置 DATA 的 UDP 载荷上限。

        规范入参：JSON ``{"payload_limit_bytes": 1400}``，取值 516~1472
        （含 4 字节 TFTP 头；对应数据块 512~1468）。也接受 query/form 与
        常见别名，详见 ``_extract_payload_limit``。

        语义：只更新当前策略并影响**之后新到的 RRQ**；已在途传输（含
        OACK 等待与超时重发）继续使用建连时协商并冻结的块长。
        """
        tftp_server: TftpServer = request.app.state.tftp
        try:
            value = await _extract_payload_limit(request)
            snapshot = tftp_server.payload_policy.set_limit(value)
        except ValueError as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc
        log.info(
            "TFTP DATA 载荷上限已调整：payload_limit_bytes=%d（含 %d 字节头，最大块 %d）"
            "；仅影响新传输，在途传输块长不变",
            snapshot["payload_limit_bytes"],
            snapshot["tftp_header_bytes"],
            snapshot["max_block_size"],
        )
        return {"ok": True, "applied": True, "config": snapshot}

    # PUT 为规范方法；POST 同名路径便于 curl/表单/脚本直接调用。
    app.add_api_route(
        "/api/tftp/payload-limit", set_payload_limit, methods=["PUT"], tags=["tftp"]
    )
    app.add_api_route(
        "/api/tftp/payload-limit", set_payload_limit, methods=["POST"], tags=["tftp"]
    )

    async def set_tftp_settings(request: Request) -> dict[str, Any]:
        """`PUT /api/tftp/settings`：与 payload-limit 同一设置（兼容入口）。"""
        return await set_payload_limit(request)

    app.add_api_route("/api/tftp/settings", set_tftp_settings, methods=["PUT"], tags=["tftp"])
    app.add_api_route("/api/tftp/settings", set_tftp_settings, methods=["POST"], tags=["tftp"])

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
