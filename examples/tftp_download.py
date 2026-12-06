#!/usr/bin/env python3
"""本地 TFTP(octet) 下载示例 —— 仅使用 Python 标准库。

普通下载：
    python3 examples/tftp_download.py --host 127.0.0.1 --port 69 \\
        --name boot.bin --out /tmp/boot.bin

故障注入（模拟第 1 块与最后一块的首个 ACK 丢失，观察服务端超时重发）：
    python3 examples/tftp_download.py --name boot.bin --drop-blocks 1,6 --linger 2

也可作为模块被测试脚本导入：
    from tftp_download import TftpClient
    data = TftpClient(host="127.0.0.1", port=6969,
                      ack_filter=lambda block, attempt, dup: block == 1 and attempt == 1
                      ).download("boot.bin")

兼容 RFC 1350 的行为：
- RRQ 使用 octet；固定按 512 字节块接收；
- 只对“下一个期望块”推进，重复 DATA 会重发对应 ACK；
- 收到长度 < 512 的块（含 512 整数倍文件末尾的 0 字节空块）即下载完成；
- ACK 发往 DATA 的来源地址（服务端单套接字时即服务器端口）。
"""

from __future__ import annotations

import argparse
import socket
import struct
import sys
import time
from pathlib import Path
from typing import Callable

OP_RRQ = 1
OP_DATA = 3
OP_ACK = 4
OP_ERROR = 5
BLOCK_SIZE = 512

# ack_filter(block, attempt, duplicate) -> bool：返回 True 表示丢弃本次 ACK。
AckFilter = Callable[[int, int, bool], bool]
BlockCallback = Callable[[int, bytes, bool], None]


class TftpError(RuntimeError):
    pass


def build_rrq(name: str, mode: str = "octet") -> bytes:
    return (
        struct.pack("!H", OP_RRQ)
        + name.encode("utf-8")
        + b"\x00"
        + mode.encode("ascii")
        + b"\x00"
    )


def build_ack(block: int) -> bytes:
    return struct.pack("!HH", OP_ACK, block)


class TftpClient:
    """带可选丢 ACK 注入与块回调的 TFTP 接收端。"""

    def __init__(
        self,
        host: str = "127.0.0.1",
        port: int = 69,
        *,
        socket_timeout: float = 0.5,
        deadline: float = 30.0,
        linger: float = 0.0,
        ack_filter: AckFilter | None = None,
        on_block: BlockCallback | None = None,
    ) -> None:
        self.host = host
        self.port = port
        self.socket_timeout = socket_timeout
        self.deadline = deadline
        # linger>0 时，收到终止块后继续停留若干秒应答重传的终止块，
        # 便于“丢最终 ACK -> 服务端重发 -> 补 ACK -> 完成”的确定性验证。
        self.linger = linger
        self.ack_filter = ack_filter
        self.on_block = on_block

        self.local_port: int | None = None
        self.received: bytes = b""
        # (block, payload_len, is_duplicate)
        self.received_blocks: list[tuple[int, int, bool]] = []

    def download(self, name: str, out_path: str | Path | None = None) -> bytes:
        sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        sock.settimeout(self.socket_timeout)
        try:
            sock.sendto(build_rrq(name), (self.host, self.port))
            self.local_port = sock.getsockname()[1]

            buffer = bytearray()
            next_block = 1
            ack_attempts: dict[int, int] = {}
            terminator_block: int | None = None
            deadline_at = time.monotonic() + self.deadline
            last_packet_at = time.monotonic()

            while time.monotonic() < deadline_at:
                try:
                    packet, src_addr = sock.recvfrom(4096)
                except socket.timeout:
                    if terminator_block is not None:
                        if self.linger <= 0 or time.monotonic() - last_packet_at >= self.linger:
                            break
                    continue
                except OSError as exc:  # pragma: no cover - 环境异常
                    raise TftpError(f"UDP 接收失败：{exc}") from exc

                if len(packet) < 2:
                    continue
                opcode = struct.unpack("!H", packet[:2])[0]
                if opcode == OP_ERROR:
                    code = struct.unpack("!H", packet[2:4])[0] if len(packet) >= 4 else 0
                    message = packet[4:].split(b"\x00", 1)[0].decode("utf-8", "replace")
                    raise TftpError(f"TFTP 服务器返回 ERROR code={code}：{message}")
                if opcode != OP_DATA or len(packet) < 4:
                    continue

                block = struct.unpack("!H", packet[2:4])[0]
                payload = packet[4:]
                last_packet_at = time.monotonic()

                is_duplicate = block < next_block
                if block == next_block:
                    buffer.extend(payload)
                    self.received_blocks.append((block, len(payload), False))
                    next_block += 1
                elif block < next_block:
                    # 服务端超时重发的旧块：记录并重新 ACK（停等重传的标准应对）。
                    self.received_blocks.append((block, len(payload), True))
                else:
                    # 停等协议下不应出现越序块；忽略并继续等待。
                    continue

                attempt = ack_attempts.get(block, 0) + 1
                ack_attempts[block] = attempt
                drop = bool(self.ack_filter(block, attempt, is_duplicate)) if self.ack_filter else False

                if self.on_block is not None:
                    self.on_block(block, payload, is_duplicate)

                if not drop:
                    # ACK 发往 DATA 的来源地址（共享套接字场景即服务器端口）。
                    sock.sendto(build_ack(block), src_addr)

                if not is_duplicate and len(payload) < BLOCK_SIZE:
                    # 短块（或整数倍文件末尾的 0 字节空块）是终止块。
                    terminator_block = block
                    if self.linger <= 0:
                        break

            if terminator_block is None:
                raise TimeoutError(f"TFTP 下载 {name!r} 在 {self.deadline:.0f}s 内未完成")

            self.received = bytes(buffer)
            if out_path is not None:
                Path(out_path).write_bytes(self.received)
            return self.received
        finally:
            sock.close()


def _parse_drop_blocks(text: str | None) -> set[int]:
    if not text:
        return set()
    result: set[int] = set()
    for part in text.split(","):
        part = part.strip()
        if part:
            result.add(int(part))
    return result


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="纯标准库 TFTP octet 下载客户端（含丢 ACK 注入）")
    parser.add_argument("--host", default="127.0.0.1", help="TFTP 服务器地址（默认 127.0.0.1）")
    parser.add_argument("--port", type=int, default=69, help="TFTP UDP 端口（默认 69）")
    parser.add_argument("--name", required=True, help="RRQ 请求的文件名，需与当前激活版本 tftp_name 一致")
    parser.add_argument("--out", help="保存路径；缺省打印字节数并校验长度")
    parser.add_argument("--timeout", type=float, default=0.5, help="客户端接收超时（秒，默认 0.5）")
    parser.add_argument("--deadline", type=float, default=30.0, help="整体截止时间（秒）")
    parser.add_argument("--linger", type=float, default=0.0,
                        help="收到终止块后继续应答重传的停留秒数（丢包测试建议 1~2）")
    parser.add_argument("--drop-blocks", default="",
                        help="逗号分隔的块号；这些块的首个 ACK 被丢弃一次（模拟丢确认）")
    args = parser.parse_args(argv)

    drop_blocks = _parse_drop_blocks(args.drop_blocks)
    filter_fn: AckFilter | None = None
    if drop_blocks:
        def filter_fn(block: int, attempt: int, duplicate: bool) -> bool:
            return block in drop_blocks and attempt == 1
        print(f"[inject] 将丢弃块 {sorted(drop_blocks)} 的首个 ACK", file=sys.stderr)

    client = TftpClient(
        host=args.host, port=args.port,
        socket_timeout=args.timeout, deadline=args.deadline, linger=args.linger,
        ack_filter=filter_fn,
    )
    data = client.download(args.name, args.out)
    print(f"下载完成：{args.name} -> {args.out or '<memory>'}，共 {len(data)} 字节，"
          f"收到 DATA 块记录 {len(client.received_blocks)} 条")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
