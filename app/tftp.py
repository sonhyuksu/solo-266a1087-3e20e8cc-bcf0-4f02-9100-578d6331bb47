"""TFTP octet 读服务（RFC 1350 子集，固定 512 字节块）。

设计要点（与需求逐条对应）：

1. 单个 UDP 套接字监听 TFTP 端口，RRQ 与后续 DATA/ACK 都走该套接字，
   按客户端地址 (ip, port) 区分传输。这样 Docker Compose 只需发布
   69/udp 一个端口，不会因每传输临时端口而在 NAT 后失效。
2. 收到 RRQ 时快照当前“选中版本”（VersionInfo + 文件路径），
   写入本次 TransferSession。之后即使管理接口切换了 active 版本，
   本传输的推进、超时重发都只读本快照对应的旧文件；新 RRQ 才取新版。
3. 严格停等：发出块 N 后只接受块 N 的 ACK 才推进；其他块号的 ACK
   （重复/迟到/乱序）一律不推进。
4. 超时重发“当前块”的同一报文（当前块负载缓存在会话内，不重复读文件）；
   重发次数达到 TFTP_MAX_RETRIES 仍无对应 ACK，则该笔记为 failed。
   会话之间完全独立，一笔失败不影响其他终端。
5. 文件大小恰为 512 整数倍时，最后一个数据块是满块；收到它的 ACK 后
   还必须发送一个 0 字节的空尾块（块号 N+1），并等待其 ACK，
   收到后才把传输记为 completed。非整数倍时，最后一个短块（<512）
   的 ACK 即代表完成。
6. 每笔暴露 acknowledged_bytes（已确认覆盖字节）、retransmissions
   （重发次数）、bytes_read_from_file（服务实际从文件 read 出的字节）。
"""

from __future__ import annotations

import asyncio
import logging
import struct
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from .config import BLOCK_SIZE, Settings
from .registry import TransferRegistry
from .storage import VersionInfo

log = logging.getLogger("tftp")

OP_RRQ = 1
OP_DATA = 3
OP_ACK = 4
OP_ERROR = 5

# TFTP ERROR 码
ERR_FILE_NOT_FOUND = 1
ERR_ACCESS_VIOLATION = 2
ERR_ILLEGAL_OPERATION = 4
ERR_UNKNOWN_TID = 5

STATUS_IN_PROGRESS = "in_progress"
STATUS_COMPLETED = "completed"
STATUS_FAILED = "failed"

# 会话状态机阶段
PHASE_MORE = "more"                      # 刚发出满块，后面还有数据
PHASE_SHORT_FINAL = "short_final"        # 刚发出短块（<512），其 ACK 后完成
PHASE_EMPTY_TAIL_PENDING = "empty_tail_pending"  # 最后满块已发，等其 ACK 后发空尾块
PHASE_EMPTY_TAIL_WAIT = "empty_tail_wait"        # 空尾块已发，等其 ACK 后完成


def _iso(ts: float | None) -> str | None:
    if ts is None:
        return None
    return datetime.fromtimestamp(ts, tz=timezone.utc).astimezone().isoformat(timespec="milliseconds")


def build_rrq_reply_error(code: int, message: str) -> bytes:
    return struct.pack("!HH", OP_ERROR, code) + message.encode("utf-8", errors="replace") + b"\x00"


def parse_rrq(data: bytes) -> tuple[str, str, list[tuple[str, str]]] | None:
    """解析 RRQ：opcode(2) + filename\\0 + mode\\0 + [opt\\0 val\\0 ...]。"""
    if len(data) < 4:
        return None
    opcode = struct.unpack("!H", data[:2])[0]
    if opcode != OP_RRQ:
        return None
    parts = data[2:].split(b"\x00")
    # 标准 RRQ 至少有 filename、mode 两个字段，且报文以 NUL 结尾。
    if len(parts) < 3 or parts[0] == b"":
        return None
    try:
        filename = parts[0].decode("utf-8")
        mode = parts[1].decode("ascii").lower()
    except UnicodeDecodeError:
        filename = parts[0].decode("utf-8", errors="replace")
        mode = parts[1].decode("ascii", errors="replace").lower()
    options: list[tuple[str, str]] = []
    # 末尾通常有一个空串（结尾 NUL 切分所致）；选项成对出现。
    tail = parts[2:]
    if tail and tail[-1] == b"":
        tail = tail[:-1]
    for i in range(0, len(tail) - 1, 2):
        try:
            key = tail[i].decode("ascii", errors="replace")
            val = tail[i + 1].decode("ascii", errors="replace")
            options.append((key.lower(), val))
        except Exception:  # 畸形选项不影响主流程
            continue
    return filename, mode, options


class TransferSession:
    """单笔 TFTP 传输的全部状态与驱动协程。"""

    def __init__(
        self,
        *,
        transfer_id: str,
        client_addr: tuple[str, int],
        requested_name: str,
        version: VersionInfo,
        settings: Settings,
        server: "TftpServer",
    ) -> None:
        self.id = transfer_id
        self.client_addr = client_addr
        self.requested_name = requested_name
        # 关键：钉住本次传输选中的版本快照（换版不影响本会话）。
        self.version: VersionInfo = version
        self.settings = settings
        self.server = server

        self.status: str = STATUS_IN_PROGRESS
        self.error: str | None = None

        self.block_size = BLOCK_SIZE
        self.file_size = version.size

        # 当前已发出、正在等待 ACK 的块号。
        self.awaited_block = 0
        # 已被本会话接受（推进）的最高 ACK 块号。
        self.acked_block = 0
        # 已确认覆盖的文件字节数。
        self.acknowledged_bytes = 0
        # 服务通过 file.read() 实际读出的字节数（重发使用缓存报文，不重复读文件）。
        self.bytes_read_from_file = 0
        # 超时触发的重发次数。
        self.retransmissions = 0
        # 实际发出的 DATA 报文总数（含首次与重发）。
        self.data_packets_sent = 0
        self.last_retransmit_at: float | None = None

        self.started_ts = time.time()
        self.updated_ts = self.started_ts
        self.finished_ts: float | None = None

        self._phase = PHASE_MORE
        self._current_packet: bytes | None = None
        self._ack_queue: asyncio.Queue[int] = asyncio.Queue()
        self._file = None
        self._task: asyncio.Task[None] | None = None

    # ------------------------------------------------------------- lifecycle
    def start(self) -> None:
        self._task = asyncio.create_task(self._run())

    def cancel(self) -> None:
        if self._task is not None and not self._task.done():
            self._task.cancel()

    def _fail(self, reason: str) -> None:
        if self.status != STATUS_IN_PROGRESS:
            return
        self.status = STATUS_FAILED
        self.error = reason
        self.finished_ts = time.time()
        self.updated_ts = self.finished_ts
        log.warning("传输 %s（%s -> %s）失败：%s", self.id, self.client_addr, self.version.id, reason)

    def _complete(self) -> None:
        if self.status != STATUS_IN_PROGRESS:
            return
        self.status = STATUS_COMPLETED
        self.finished_ts = time.time()
        self.updated_ts = self.finished_ts
        log.info(
            "传输 %s 完成：version=%s bytes=%d acked=%d retrans=%d read=%d",
            self.id, self.version.id, self.file_size,
            self.acknowledged_bytes, self.retransmissions, self.bytes_read_from_file,
        )

    # -------------------------------------------------------------- packets
    def handle_datagram(self, data: bytes, addr: tuple[str, int]) -> None:
        """由共享 UDP 协议回调调用（事件循环线程）。"""
        if addr != self.client_addr:
            # 同一套接字上来自其他地址的包不应路由到本会话。
            log.debug("传输 %s 收到非客户端地址 %s 的包，忽略", self.id, addr)
            return
        if len(data) < 2:
            return
        opcode = struct.unpack("!H", data[:2])[0]
        self.updated_ts = time.time()

        if opcode == OP_ACK:
            if len(data) < 4:
                return
            block = struct.unpack("!H", data[2:4])[0]
            if self.status != STATUS_IN_PROGRESS:
                return
            # 只有“本次传输所等块”的 ACK 才入队推进；
            # 重复/迟到/越序 ACK 在此直接忽略。
            if block == self.awaited_block and self.awaited_block != 0:
                self._ack_queue.put_nowait(block)
            else:
                log.info(
                    "传输 %s 忽略块 %d 的 ACK（当前等待 %d，状态 %s）",
                    self.id, block, self.awaited_block, self.status,
                )
            return

        if opcode == OP_ERROR:
            code = struct.unpack("!H", data[2:4])[0] if len(data) >= 4 else 0
            message = data[4:].split(b"\x00", 1)[0].decode("utf-8", errors="replace")
            self._fail(f"客户端发来 TFTP ERROR：code={code} message={message or '（无描述）'}")
            # 驱动协程正阻塞在等 ACK，取消它以释放文件句柄。
            self.cancel()
            return

        # 客户端不应发来 DATA/RRQ；忽略。
        log.debug("传输 %s 忽略意外 opcode=%d", self.id, opcode)

    def _send_data(self, block: int, payload: bytes) -> None:
        packet = struct.pack("!HH", OP_DATA, block) + payload
        self._current_packet = packet
        self.awaited_block = block
        self.data_packets_sent += 1
        self.server.send_to(packet, self.client_addr)

    def _retransmit_current(self) -> None:
        if self._current_packet is None:
            return
        self.data_packets_sent += 1
        self.retransmissions += 1
        self.last_retransmit_at = time.time()
        self.updated_ts = self.last_retransmit_at
        self.server.send_to(self._current_packet, self.client_addr)
        log.info(
            "传输 %s 超时，重发块 %d（第 %d 次重发）",
            self.id, self.awaited_block, self.retransmissions,
        )

    def _read_chunk(self) -> bytes:
        assert self._file is not None
        chunk = self._file.read(BLOCK_SIZE)
        self.bytes_read_from_file += len(chunk)
        return chunk

    def _classify_sent_chunk(self, chunk: bytes) -> None:
        """根据刚读出并发出的块内容决定等待 ACK 后的阶段。"""
        if len(chunk) < BLOCK_SIZE:
            # 短块（含 0 字节文件的唯一空块）：其 ACK 后传输结束。
            self._phase = PHASE_SHORT_FINAL
        elif self.bytes_read_from_file >= self.file_size:
            # 刚发出的是满块且文件已读到末尾 => 文件大小恰为 512 整数倍，
            # 还需要在该块 ACK 后补发一个空尾块。
            self._phase = PHASE_EMPTY_TAIL_PENDING
        else:
            self._phase = PHASE_MORE

    async def _wait_expected_ack(self, expected_block: int) -> int | None:
        """等待期望块的 ACK；超时返回 None；丢弃队列里的陈旧 ACK。"""
        while True:
            try:
                block = await asyncio.wait_for(
                    self._ack_queue.get(), timeout=self.settings.tftp_timeout
                )
            except asyncio.TimeoutError:
                return None
            if block == expected_block:
                return block
            # 队列中可能残留上一块的重复 ACK（在推进前已入队），丢弃后继续等。
            log.debug("传输 %s 丢弃陈旧 ACK 块 %d（期望 %d）", self.id, block, expected_block)

    # --------------------------------------------------------------- driver
    async def _run(self) -> None:
        try:
            # 钉住的版本文件在整个传输期间保持打开；换版不影响此句柄。
            self._file = open(self.version.path, "rb")  # noqa: SIM115（生命周期随会话）
            first = self._read_chunk()
            self._send_data(1, first)
            self._classify_sent_chunk(first)

            while self.status == STATUS_IN_PROGRESS:
                ack_block = await self._wait_expected_ack(self.awaited_block)

                if ack_block is None:
                    # 超时：重试用尽则失败，否则重发当前块并继续等同一个 ACK。
                    if self.retransmissions >= self.settings.tftp_max_retries:
                        self._fail(
                            f"等待块 {self.awaited_block} 的 ACK 超时，"
                            f"已重发 {self.retransmissions} 次（上限 "
                            f"{self.settings.tftp_max_retries}）仍无确认"
                        )
                        return
                    self._retransmit_current()
                    continue

                # 收到本次所等块的确认 —— 唯一的推进条件。
                self.acked_block = ack_block
                # 已确认字节按块覆盖计算；空尾块的 ACK 不会增加字节数，
                # 但 min(ack*512, size) 在整数倍场景下恰为文件总大小。
                self.acknowledged_bytes = min(ack_block * BLOCK_SIZE, self.file_size)
                self.updated_ts = time.time()

                if self._phase == PHASE_SHORT_FINAL:
                    self._complete()
                    return

                if self._phase == PHASE_EMPTY_TAIL_PENDING:
                    # 最后一个满块已确认：发送 0 字节空尾块（块号 +1），
                    # 并且必须等它的 ACK 才能完成。
                    empty_block = ack_block + 1
                    self._send_data(empty_block, b"")
                    self._phase = PHASE_EMPTY_TAIL_WAIT
                    continue

                if self._phase == PHASE_EMPTY_TAIL_WAIT:
                    self._complete()
                    return

                # PHASE_MORE：读下一块并发送。
                chunk = self._read_chunk()
                next_block = ack_block + 1
                self._send_data(next_block, chunk)
                self._classify_sent_chunk(chunk)
        except asyncio.CancelledError:
            log.info("传输 %s 被取消（%s）", self.id, self.status)
            raise
        except Exception as exc:  # 任何意外都记为该笔失败，不影响服务与其他终端
            log.exception("传输 %s 驱动异常", self.id)
            self._fail(f"服务端传输异常：{type(exc).__name__}: {exc}")
        finally:
            if self._file is not None:
                try:
                    self._file.close()
                except OSError:
                    pass

    # -------------------------------------------------------------- snapshot
    def snapshot(self) -> dict[str, Any]:
        return {
            "id": self.id,
            "status": self.status,
            "client": {"ip": self.client_addr[0], "port": self.client_addr[1]},
            "tftp_listen_port": self.settings.tftp_port,
            "requested_filename": self.requested_name,
            "version_id": self.version.id,
            "version_filename": self.version.filename,
            "tftp_name": self.version.tftp_name,
            "file_size": self.file_size,
            "block_size": self.block_size,
            "awaited_block": self.awaited_block,
            "acked_block": self.acked_block,
            "acknowledged_bytes": self.acknowledged_bytes,
            "bytes_read_from_file": self.bytes_read_from_file,
            "retransmissions": self.retransmissions,
            "data_packets_sent": self.data_packets_sent,
            "last_retransmit_at": _iso(self.last_retransmit_at),
            "started_at": _iso(self.started_ts),
            "updated_at": _iso(self.updated_ts),
            "finished_at": _iso(self.finished_ts),
            "error": self.error,
        }


class TftpProtocol(asyncio.DatagramProtocol):
    """共享 UDP 套接字的协议回调，全部委托给 TftpServer。"""

    def __init__(self, server: "TftpServer") -> None:
        self.server = server

    def datagram_received(self, data: bytes, addr: tuple[str, int]) -> None:
        self.server.on_datagram(data, addr)

    def error_received(self, exc: BaseException) -> None:
        # 常见于对端已关闭端口后的 ICMP 端口不可达；记录即可，不影响服务。
        log.debug("TFTP 套接字收到异步错误：%r", exc)

    def connection_lost(self, exc: BaseException | None) -> None:
        log.info("TFTP 监听套接字关闭：%r", exc)


class TftpServer:
    """TFTP 监听服务：一个 UDP 套接字 + 按客户端地址路由会话。"""

    def __init__(self, settings: Settings, store: VersionStore, registry: TransferRegistry) -> None:
        self.settings = settings
        self.store = store
        self.registry = registry
        self._transport: asyncio.DatagramTransport | None = None
        self._sessions_by_addr: dict[tuple[str, int], TransferSession] = {}

    async def start(self) -> None:
        loop = asyncio.get_running_loop()
        self._transport, _protocol = await loop.create_datagram_endpoint(
            lambda: TftpProtocol(self),
            local_addr=(self.settings.tftp_host, self.settings.tftp_port),
        )
        log.info(
            "TFTP octet 服务已启动：UDP %s:%d（块长 %d，ACK 超时 %.2fs，最大重发 %d）",
            self.settings.tftp_host,
            self.settings.tftp_port,
            BLOCK_SIZE,
            self.settings.tftp_timeout,
            self.settings.tftp_max_retries,
        )

    async def stop(self) -> None:
        for session in self.registry.all():
            session.cancel()
        if self._transport is not None:
            self._transport.close()
            self._transport = None
        log.info("TFTP 服务已停止")

    def send_to(self, packet: bytes, addr: tuple[str, int]) -> None:
        if self._transport is not None:
            self._transport.sendto(packet, addr)

    def send_tftp_error(self, addr: tuple[str, int], code: int, message: str) -> None:
        self.send_to(build_rrq_reply_error(code, message), addr)

    # ------------------------------------------------------------- dispatch
    def on_datagram(self, data: bytes, addr: tuple[str, int]) -> None:
        if len(data) < 2:
            return
        opcode = struct.unpack("!H", data[:2])[0]

        if opcode == OP_RRQ:
            self._handle_rrq(data, addr)
            return

        session = self._sessions_by_addr.get(addr)
        if session is None:
            # 没有对应传输的 ACK/ERROR：按 RFC 回 Unknown TID。
            if opcode in (OP_ACK, OP_ERROR):
                log.info("来自 %s 的 opcode=%d 无对应传输，回 ERROR unknown TID", addr, opcode)
                self.send_tftp_error(addr, ERR_UNKNOWN_TID, "unknown transfer ID")
            return
        session.handle_datagram(data, addr)

    @staticmethod
    def _name_matches(requested: str, version: VersionInfo) -> bool:
        requested_base = requested.replace("\\", "/").split("/")[-1].strip()
        candidates = {version.tftp_name, version.filename, Path(version.filename).name}
        return requested in candidates or requested_base in candidates

    def _handle_rrq(self, data: bytes, addr: tuple[str, int]) -> None:
        parsed = parse_rrq(data)
        if parsed is None:
            self.send_tftp_error(addr, ERR_ILLEGAL_OPERATION, "malformed RRQ")
            log.warning("来自 %s 的畸形 RRQ", addr)
            return
        filename, mode, options = parsed
        if options:
            log.debug("RRQ 选项（本服务固定 512 块长，忽略选项）：%s", options)

        if mode != "octet":
            self.send_tftp_error(
                addr, ERR_ILLEGAL_OPERATION,
                f"only octet mode is supported, requested mode={mode!r}",
            )
            log.warning("RRQ %r 模式=%r 不支持，来自 %s", filename, mode, addr)
            return

        # 换版点：只在 RRQ 到达的这一刻解析 active 版本并快照进会话。
        version = self.store.active_version
        if version is None:
            self.send_tftp_error(
                addr, ERR_FILE_NOT_FOUND,
                "no active boot version: upload a version via FastAPI and activate it first",
            )
            log.warning("RRQ %r 来自 %s 被拒：尚无已激活版本", filename, addr)
            return

        if not self._name_matches(filename, version):
            self.send_tftp_error(
                addr, ERR_FILE_NOT_FOUND,
                f"file {filename!r} not found; active version {version.id} "
                f"serves tftp_name={version.tftp_name!r}",
            )
            log.warning(
                "RRQ 文件名不匹配：requested=%r active=%s tftp_name=%r（来自 %s）",
                filename, version.id, version.tftp_name, addr,
            )
            return

        # 同一客户端地址若仍有在途会话（罕见，例如复用源端口），先终结旧会话。
        previous = self._sessions_by_addr.get(addr)
        if previous is not None and previous.status == STATUS_IN_PROGRESS:
            previous._fail("同一客户端地址发起了新的 RRQ，旧传输被取代")
            previous.cancel()

        transfer_id = "tf-" + uuid.uuid4().hex[:12]
        session = TransferSession(
            transfer_id=transfer_id,
            client_addr=addr,
            requested_name=filename,
            version=version,
            settings=self.settings,
            server=self,
        )
        self._sessions_by_addr[addr] = session
        self.registry.add(session)
        session.start()
        log.info(
            "新传输 %s：%s 请求 %r -> 钉住版本 %s（%s, %d 字节），客户端 %s",
            transfer_id, addr, filename, version.id, version.tftp_name, version.size, addr,
        )
