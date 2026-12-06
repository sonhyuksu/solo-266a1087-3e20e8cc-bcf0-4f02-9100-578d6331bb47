"""TFTP 引导版本服务。

- FastAPI 负责新版上传、版本切换与传输状态查询；
- app.tftp 用单个 UDP 套接字实现 TFTP octet 读服务（停等 + 超时重传）。
"""

__version__ = "1.0.0"
