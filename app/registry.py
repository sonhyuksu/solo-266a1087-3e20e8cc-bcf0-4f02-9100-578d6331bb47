"""传输记录注册表：保存每笔 TFTP 传输的实时统计，供 FastAPI 查询。

所有 TransferSession 的状态变更都发生在 asyncio 事件循环线程内
（UDP 回调与驱动协程），FastAPI 的 async 路由也运行在同一循环，
因此这里不需要额外加锁。
"""

from __future__ import annotations

from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from .tftp import TransferSession


class TransferRegistry:
    def __init__(self) -> None:
        self._sessions: dict[str, "TransferSession"] = {}

    def add(self, session: "TransferSession") -> None:
        self._sessions[session.id] = session

    def get(self, transfer_id: str) -> "TransferSession | None":
        return self._sessions.get(transfer_id)

    def all(self) -> list["TransferSession"]:
        # 最新发起的排在前面。
        return sorted(self._sessions.values(), key=lambda s: s.started_ts, reverse=True)

    def snapshots(self, status: str | None = None) -> list[dict]:
        result = []
        for session in self.all():
            if status and session.status != status:
                continue
            result.append(session.snapshot())
        return result
