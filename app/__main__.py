"""本地直接启动入口：python -m app

容器内仍使用 Dockerfile 的 CMD（uvicorn app.main:app --port 8000）。
本地非 root 调试 TFTP 时可把 TFTP_PORT 设为高端口，例如：

    DATA_DIR=./data TFTP_PORT=16969 HTTP_PORT=18000 python3 -m app
"""

from __future__ import annotations

import uvicorn

from .config import Settings


def main() -> None:
    settings = Settings.from_env()
    uvicorn.run(
        "app.main:app",
        host=settings.http_host,
        port=settings.http_port,
        log_level="info",
    )


if __name__ == "__main__":
    main()
