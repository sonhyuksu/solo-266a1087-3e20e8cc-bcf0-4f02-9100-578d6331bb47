"""运行配置：全部可通过环境变量覆盖，便于 Docker Compose 与本地验证。"""

from __future__ import annotations

import os
from dataclasses import dataclass
from typing import Any

# 需求硬约束：单个上传文件必须严格小于 16 MiB（16 * 1024 * 1024 字节）。
MAX_FILE_SIZE = 16 * 1024 * 1024

# TFTP 默认数据块长（RFC 1350）。未带 blksize 选项（旧客户端）时始终按 512 发 DATA。
BLOCK_SIZE = 512

# TFTP DATA 报文头固定 4 字节：opcode(2) + block number(2)。
TFTP_HEADER_BYTES = 4

# 运维可通过 API 设置的“DATA 的 UDP 载荷上限”取值域，单位是整条 UDP 载荷
# （即 TFTP DATA 报文：4 字节 TFTP 头 + 数据块），因此：
#   下限 516 = 4 + 512（RFC 1350 默认块，保证协商块不会小于传统 512）；
#   上限 1472 = 1500 以太网 MTU - 20 IPv4 头 - 8 UDP 头（不分片的最大 UDP 载荷）。
PAYLOAD_LIMIT_MIN = BLOCK_SIZE + TFTP_HEADER_BYTES   # 516
PAYLOAD_LIMIT_MAX = 1472
# 出厂默认：按标准以太网不分片上限放行；客户端 blksize 最多协商到 1468 字节数据块。
DEFAULT_PAYLOAD_LIMIT = PAYLOAD_LIMIT_MAX

# RFC 2348 规定 blksize 合法区间为 8..65464（ASCII 十进制）。
BLKSIZE_OPTION_MIN = 8
BLKSIZE_OPTION_MAX = 65464


def _env_int(name: str, default: int) -> int:
    try:
        return int(os.environ.get(name, str(default)))
    except (TypeError, ValueError):
        return default


def _env_float(name: str, default: float) -> float:
    try:
        return float(os.environ.get(name, str(default)))
    except (TypeError, ValueError):
        return default


def validate_payload_limit(value: Any) -> int:
    """把 API/环境变量给出的上限收敛为 [516, 1472] 内的整数（含 4 字节 TFTP 头）。

    非法（非整数、布尔、越界）一律抛 ValueError，由路由转成 400。
    """
    if isinstance(value, bool):
        raise ValueError("载荷上限必须是整数，不能是布尔值")
    if isinstance(value, str):
        text = value.strip()
        if not text or not _is_decimal_int(text):
            raise ValueError(f"载荷上限必须是整数字节数，收到 {value!r}")
        number = int(text)
    elif isinstance(value, int):
        number = value
    elif isinstance(value, float):
        if not value.is_integer():
            raise ValueError(f"载荷上限必须是整数字节数，收到 {value!r}")
        number = int(value)
    else:
        raise ValueError(f"载荷上限必须是整数字节数，收到 {type(value).__name__}")

    if not (PAYLOAD_LIMIT_MIN <= number <= PAYLOAD_LIMIT_MAX):
        raise ValueError(
            f"DATA 的 UDP 载荷上限必须在 {PAYLOAD_LIMIT_MIN}~{PAYLOAD_LIMIT_MAX} 字节之间"
            f"（含 {TFTP_HEADER_BYTES} 字节 TFTP 头，即可协商数据块 "
            f"{PAYLOAD_LIMIT_MIN - TFTP_HEADER_BYTES}~"
            f"{PAYLOAD_LIMIT_MAX - TFTP_HEADER_BYTES} 字节），收到 {number}"
        )
    return number


def _is_decimal_int(text: str) -> bool:
    """严格十进制整数（允许前导正负号中的 +，不接受小数/指数/空白外的杂字符）。"""
    if not text:
        return False
    body = text[1:] if text[0] in "+-" else text
    return bool(body) and body.isdigit()


@dataclass(frozen=True)
class Settings:
    data_dir: str = "/data"
    http_host: str = "0.0.0.0"
    http_port: int = 8000
    tftp_host: str = "0.0.0.0"
    tftp_port: int = 69
    # 等待当前块 ACK 的超时时间（秒）；超时即重发当前块/OACK。
    tftp_timeout: float = 1.0
    # 最多重发次数（不含首次发送）；用尽仍无 ACK 则该笔传输记为 failed。
    tftp_max_retries: int = 5
    max_file_size: int = MAX_FILE_SIZE
    # DATA UDP 载荷上限初值（含 4 字节 TFTP 头，516~1472）；运行期可经 API 调整。
    tftp_payload_limit: int = DEFAULT_PAYLOAD_LIMIT

    @classmethod
    def from_env(cls) -> "Settings":
        return cls(
            data_dir=os.environ.get("DATA_DIR", "/data"),
            http_host=os.environ.get("HTTP_HOST", "0.0.0.0"),
            http_port=_env_int("HTTP_PORT", 8000),
            tftp_host=os.environ.get("TFTP_HOST", "0.0.0.0"),
            tftp_port=_env_int("TFTP_PORT", 69),
            tftp_timeout=_env_float("TFTP_TIMEOUT", 1.0),
            tftp_max_retries=_env_int("TFTP_MAX_RETRIES", 5),
            max_file_size=_env_int("MAX_FILE_SIZE", MAX_FILE_SIZE),
            # 环境变量给错值时直接让进程启动失败（配置错误应显式暴露），
            # 而不是静默改用默认值，避免运维误以为隧道上限已生效。
            tftp_payload_limit=validate_payload_limit(
                os.environ.get("TFTP_UDP_PAYLOAD_LIMIT", str(DEFAULT_PAYLOAD_LIMIT))
            ),
        )


class PayloadLimitPolicy:
    """运行期可变的 DATA UDP 载荷上限策略。

    语义边界（需求硬约束）：
    - 上限单位是“含 4 字节 TFTP 头的整条 DATA 报文/UDP 载荷”，取值 516~1472；
    - 一次 RRQ 协商出的块长在会话创建时快照进 TransferSession，
      之后调上限只影响**新 RRQ** 的协商，在途传输（含 OACK 等待与重发）
      继续使用原协商结果；
    - 所有访问都在同一 asyncio 事件循环线程（HTTP 路由与 UDP 回调/驱动），
      无需加锁。
    """

    def __init__(self, limit: int = DEFAULT_PAYLOAD_LIMIT) -> None:
        self.limit = validate_payload_limit(limit)

    @property
    def header_bytes(self) -> int:
        return TFTP_HEADER_BYTES

    @property
    def max_block_size(self) -> int:
        """本上限允许的最大 DATA 数据块字节数（去掉 4 字节 TFTP 头）。"""
        return self.limit - TFTP_HEADER_BYTES

    def set_limit(self, value: Any) -> dict[str, Any]:
        self.limit = validate_payload_limit(value)
        return self.snapshot()

    def snapshot(self) -> dict[str, Any]:
        return {
            # 当前 DATA 的 UDP 载荷上限（含 4 字节 TFTP 头）。
            "payload_limit_bytes": self.limit,
            "tftp_header_bytes": TFTP_HEADER_BYTES,
            # 该上限下服务端愿意协商的最大数据块长 = limit - 4。
            "max_block_size": self.max_block_size,
            # 未协商（无合法 blksize）的旧客户端固定使用 512。
            "default_block_size": BLOCK_SIZE,
            "min_payload_limit_bytes": PAYLOAD_LIMIT_MIN,
            "max_payload_limit_bytes": PAYLOAD_LIMIT_MAX,
            "min_negotiable_block_size": BLOCK_SIZE,
            "max_negotiable_block_size": PAYLOAD_LIMIT_MAX - TFTP_HEADER_BYTES,
            "note": (
                "payload_limit_bytes 含 4 字节 TFTP 头；协商块长=min(客户端 blksize, "
                "payload_limit_bytes-4)；调整只影响新传输，在途传输沿用建连时的块长。"
            ),
        }
