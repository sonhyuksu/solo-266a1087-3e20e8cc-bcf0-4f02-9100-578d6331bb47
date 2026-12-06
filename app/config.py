"""运行配置：全部可通过环境变量覆盖，便于 Docker Compose 与本地验证。"""

from __future__ import annotations

import os
from dataclasses import dataclass

# 需求硬约束：单个上传文件必须严格小于 16 MiB（16 * 1024 * 1024 字节）。
MAX_FILE_SIZE = 16 * 1024 * 1024

# TFTP 固定 512 字节数据块（RFC 1350 默认块长）。
BLOCK_SIZE = 512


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


@dataclass(frozen=True)
class Settings:
    data_dir: str = "/data"
    http_host: str = "0.0.0.0"
    http_port: int = 8000
    tftp_host: str = "0.0.0.0"
    tftp_port: int = 69
    # 等待当前块 ACK 的超时时间（秒）；超时即重发当前块。
    tftp_timeout: float = 1.0
    # 最多重发次数（不含首次发送）；用尽仍无 ACK 则该笔传输记为 failed。
    tftp_max_retries: int = 5
    max_file_size: int = MAX_FILE_SIZE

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
        )
