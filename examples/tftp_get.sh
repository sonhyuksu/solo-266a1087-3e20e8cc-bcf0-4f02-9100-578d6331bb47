#!/usr/bin/env bash
# 使用系统 TFTP 客户端从本地 TFTP 服务下载引导文件的示例。
#
# 前置：docker compose up -d --build 已启动，且 69/udp 已发布到宿主机。
# 若在本机直接运行服务且 TFTP_PORT=16969，请用 TFTP_PORT=16969 覆盖。
#
# 三种后端按可用性自动选择：tftp-hpa/BSD tftp（交互式命令管道）、
# BusyBox tftp（-g -r -l，端口为位置参数）、仓库自带纯标准库客户端。
set -euo pipefail

HOST="${TFTP_HOST:-127.0.0.1}"
PORT="${TFTP_PORT:-69}"
NAME="${TFTP_NAME:-boot.bin}"
OUT="${OUT:-/tmp/boot.bin}"
TIMEOUT_SEC="${TFTP_CLIENT_TIMEOUT:-30}"

echo "==> 通过 TFTP(octet) 从 ${HOST}:${PORT} 下载 ${NAME} -> ${OUT}"

if command -v tftp >/dev/null 2>&1; then
  # tftp-hpa / 经典 BSD tftp：host port 作为位置参数，命令经 stdin 给出。
  # 注意 tftp-hpa 的 -c 选项必须位于命令行末尾，因此这里统一用管道交互方式。
  printf 'mode octet\nget %s %s\nquit\n' "${NAME}" "${OUT}" \
    | timeout "${TIMEOUT_SEC}" tftp "${HOST}" "${PORT}"
elif command -v busybox >/dev/null 2>&1; then
  # BusyBox tftp 用法：tftp [OPTIONS] HOST [PORT]；-p 是“上传”，不是端口。
  timeout "${TIMEOUT_SEC}" busybox tftp -g -r "${NAME}" -l "${OUT}" "${HOST}" "${PORT}"
else
  echo "未找到系统 tftp/busybox，改用仓库自带的纯标准库客户端：" >&2
  SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
  python3 "${SCRIPT_DIR}/tftp_download.py" --host "${HOST}" --port "${PORT}" \
    --name "${NAME}" --out "${OUT}"
fi

ls -l "${OUT}"
echo "下载完成：${OUT}"
