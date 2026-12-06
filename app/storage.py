"""版本文件存储。

本地卷目录布局（DATA_DIR，容器中通常挂载为 /data 的命名卷）::

    <DATA_DIR>/
      active.json                 # 当前选中版本指针 {"version_id": ...}
      versions/
        <version_id>/
          meta.json               # 版本元数据
          file                    # 实际上传的引导文件（TFTP 读取它）

关键语义：
- 上传与“选中（激活）”是两个动作；旧版本目录永不删除，
  从而保证换版前已建立的 TFTP 传输仍能钉住在旧版本文件上。
- 上传时流式计数并计算 SHA-256，文件大小达到 16 MiB 即拒绝
  （需求要求“小于 16 MiB”，所以恰好 16 MiB 也拒绝）。
"""

from __future__ import annotations

import hashlib
import json
import os
import re
import shutil
import uuid
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import BinaryIO

VERSION_ID_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$")


class StorageError(Exception):
    """存储层基础异常。"""


class UploadTooLarge(StorageError):
    def __init__(self, size: int, limit: int):
        self.size = size
        self.limit = limit
        super().__init__(
            f"文件大小 {size} 字节达到/超过上限 {limit} 字节（必须严格小于 16 MiB = {limit} 字节）"
        )


class VersionConflict(StorageError):
    pass


class InvalidVersionId(StorageError):
    pass


def utc_now_iso() -> str:
    return datetime.now(timezone.utc).astimezone().isoformat(timespec="seconds")


def safe_name(name: str, default: str = "boot.bin") -> str:
    """把客户端提供的文件名收敛为纯文件名，去掉路径与控制字符。"""
    if not name:
        return default
    # 同时兼容 '/' 与 '\\' 分隔符。
    cleaned = name.replace("\\", "/").split("/")[-1].strip()
    cleaned = "".join(ch for ch in cleaned if ord(ch) >= 32 and ch != "\x7f")
    cleaned = cleaned.lstrip(".") or default
    if len(cleaned) > 255:
        stem, dot, suffix = cleaned.rpartition(".")
        cleaned = (stem[: 240] + dot + suffix[:10]) if dot else cleaned[:255]
    return cleaned


def new_version_id() -> str:
    return "v-" + datetime.now().strftime("%Y%m%d%H%M%S") + "-" + uuid.uuid4().hex[:6]


@dataclass
class VersionInfo:
    id: str
    filename: str          # 上传时的原始文件名（已收敛为 basename）
    tftp_name: str         # TFTP RRQ 中匹配的逻辑文件名
    size: int
    sha256: str
    created_at: str
    path: str = field(compare=False)
    note: str = ""

    def to_dict(self) -> dict:
        return {
            "id": self.id,
            "filename": self.filename,
            "tftp_name": self.tftp_name,
            "size": self.size,
            "sha256": self.sha256,
            "created_at": self.created_at,
            "note": self.note,
        }


class VersionStore:
    def __init__(self, data_dir: str | os.PathLike[str], max_file_size: int):
        self.data_dir = Path(data_dir)
        self.max_file_size = max_file_size
        self.versions_dir = self.data_dir / "versions"
        self.active_pointer = self.data_dir / "active.json"
        self.versions_dir.mkdir(parents=True, exist_ok=True)
        self._versions: dict[str, VersionInfo] = {}
        self._active_id: str | None = None
        self._load()

    # ------------------------------------------------------------------ load
    def _load(self) -> None:
        for meta_path in sorted(self.versions_dir.glob("*/meta.json")):
            try:
                meta = json.loads(meta_path.read_text(encoding="utf-8"))
            except (json.JSONDecodeError, OSError):
                continue
            vid = meta.get("id")
            if not vid or not (meta_path.parent / "file").exists():
                continue
            self._versions[vid] = VersionInfo(
                id=vid,
                filename=meta.get("filename", vid),
                tftp_name=meta.get("tftp_name", meta.get("filename", vid)),
                size=int(meta.get("size", 0)),
                sha256=meta.get("sha256", ""),
                created_at=meta.get("created_at", ""),
                note=meta.get("note", ""),
                path=str(meta_path.parent / "file"),
            )
        try:
            pointer = json.loads(self.active_pointer.read_text(encoding="utf-8"))
            active_id = pointer.get("version_id")
            if active_id in self._versions:
                self._active_id = active_id
        except (FileNotFoundError, json.JSONDecodeError, OSError):
            self._active_id = None

    # ----------------------------------------------------------------- query
    def list_versions(self) -> list[VersionInfo]:
        return sorted(self._versions.values(), key=lambda v: v.created_at)

    def get(self, version_id: str) -> VersionInfo | None:
        return self._versions.get(version_id)

    @property
    def active_id(self) -> str | None:
        return self._active_id

    @property
    def active_version(self) -> VersionInfo | None:
        if self._active_id is None:
            return None
        return self._versions.get(self._active_id)

    def set_active(self, version_id: str) -> VersionInfo:
        info = self._versions.get(version_id)
        if info is None:
            raise KeyError(version_id)
        self._active_id = version_id
        payload = {"version_id": version_id, "updated_at": utc_now_iso()}
        tmp = self.active_pointer.with_name("active.json.tmp")
        tmp.write_text(json.dumps(payload, ensure_ascii=False, indent=2), encoding="utf-8")
        os.replace(tmp, self.active_pointer)
        return info

    # --------------------------------------------------------------- upload
    def save_upload(
        self,
        filename: str,
        src: BinaryIO,
        *,
        version_id: str | None = None,
        tftp_name: str | None = None,
        note: str = "",
    ) -> VersionInfo:
        vid = (version_id or new_version_id()).strip()
        if not VERSION_ID_RE.match(vid):
            raise InvalidVersionId(
                f"version_id 非法：{vid!r}；只允许字母数字及 . _ -，且以字母数字开头，长度 <=64"
            )
        if vid in self._versions:
            raise VersionConflict(f"版本 {vid} 已存在，请换一个 version_id")

        orig_name = safe_name(filename)
        logical_name = safe_name(tftp_name or orig_name, default=orig_name)
        vdir = self.versions_dir / vid
        vdir.mkdir(parents=True, exist_ok=False)
        tmp_file = vdir / "file.uploading"
        final_file = vdir / "file"

        digest = hashlib.sha256()
        total = 0
        try:
            with open(tmp_file, "wb") as out:
                while True:
                    chunk = src.read(64 * 1024)
                    if not chunk:
                        break
                    total += len(chunk)
                    # 严格小于 16 MiB：累计达到上限即拒绝（恰好 16 MiB 也不行）。
                    if total >= self.max_file_size:
                        raise UploadTooLarge(total, self.max_file_size)
                    digest.update(chunk)
                    out.write(chunk)
                    # 中断/异常时也要保证落盘数据与计数一致。
                out.flush()
                os.fsync(out.fileno())
            os.replace(tmp_file, final_file)
        except BaseException:
            # 清理半成品目录，避免留下不可用版本。
            shutil.rmtree(vdir, ignore_errors=True)
            raise

        info = VersionInfo(
            id=vid,
            filename=orig_name,
            tftp_name=logical_name,
            size=total,
            sha256=digest.hexdigest(),
            created_at=utc_now_iso(),
            note=(note or "")[:500],
            path=str(final_file),
        )
        meta_path = vdir / "meta.json"
        meta_tmp = vdir / "meta.json.tmp"
        meta_tmp.write_text(
            json.dumps(info.to_dict(), ensure_ascii=False, indent=2), encoding="utf-8"
        )
        os.replace(meta_tmp, meta_path)
        self._versions[vid] = info
        return info
