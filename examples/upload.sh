#!/usr/bin/env bash
# 上传新版本并（可选）换版的 curl 示例。
#
# 用法：
#   ./examples/upload.sh <本地引导文件> [version_id] [tftp_name] [activate]
#
# 示例：
#   ./examples/upload.sh /tmp/boot.bin v-20261206-01 boot.bin true
#
# 环境变量：
#   BASE_URL  FastAPI 地址，默认 http://127.0.0.1:8000
#
# 说明：
# - 文件必须严格小于 16 MiB（16777216 字节），否则服务端返回 413。
# - tftp_name 是 TFTP RRQ 使用的逻辑文件名；同一引导程序换版时建议保持
#   同一个名字（如 boot.bin），仅 version_id 变化。
# - activate=true 表示上传成功后立即切换选中版本；也可以上传后单独调用
#   POST /api/versions/<version_id>/activate 换版。
set -euo pipefail

BASE_URL="${BASE_URL:-http://127.0.0.1:8000}"
FILE="${1:?用法: $0 <file> [version_id] [tftp_name] [activate]}"
VID="${2:-v-$(date +%Y%m%d%H%M%S)-$$}"
NAME="${3:-boot.bin}"
ACTIVATE="${4:-true}"

if [[ ! -f "$FILE" ]]; then
  echo "错误：文件不存在：$FILE" >&2
  exit 1
fi

SIZE=$(stat -c '%s' "$FILE")
LIMIT=$((16 * 1024 * 1024))
echo "==> 上传 $FILE（${SIZE} 字节，上限 ${LIMIT} 字节，必须严格小于）"
if (( SIZE >= LIMIT )); then
  echo "错误：文件大小 $SIZE >= 16 MiB ($LIMIT)，服务端将拒绝。" >&2
  exit 2
fi

echo "==> POST ${BASE_URL}/api/versions  version_id=${VID} tftp_name=${NAME} activate=${ACTIVATE}"
curl -sS --fail-with-body -X POST "${BASE_URL}/api/versions" \
  -F "file=@${FILE};type=application/octet-stream" \
  -F "version_id=${VID}" \
  -F "tftp_name=${NAME}" \
  -F "note=upload.sh example" \
  -F "activate=${ACTIVATE}" \
  | python3 -m json.tool

echo
echo "==> 当前选中版本 GET ${BASE_URL}/api/active"
curl -sS "${BASE_URL}/api/active" | python3 -m json.tool

echo
echo "==> 传输状态列表 GET ${BASE_URL}/api/transfers"
curl -sS "${BASE_URL}/api/transfers" | python3 -m json.tool
