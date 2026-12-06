#!/usr/bin/env bash
# TFTP DATA UDP 载荷上限 API 示例（装机走隧道时控制 TFTP 发包大小）。
#
# 上限单位是“整条 DATA 的 UDP 载荷”，含 4 字节 TFTP 头（opcode 2 + 块号 2），
# 合法取值 516~1472：
#   516  -> 数据块 512（RFC 1350 默认，旧客户端行为）
#   1400 -> 数据块最多 1396（适合常见隧道/PPPoE 等偏小 MTU）
#   1472 -> 数据块最多 1468（标准 1500 MTU 不分片上限）
#
# 用法：
#   ./examples/payload_limit.sh              # 查询当前配置
#   ./examples/payload_limit.sh 1400          # 设置上限为 1400 字节（PUT）
#   BASE_URL=http://10.0.0.1:8000 ./examples/payload_limit.sh 1380
#
# 也可以用兼容的块长口径（自动 +4 换算成含头上限）：
#   curl -sS -X PUT "$BASE_URL/api/tftp/payload-limit" \
#     -H 'Content-Type: application/json' -d '{"block_size": 1396}'
#
# 语义：设置后只影响“之后新发起的 RRQ”的 blksize 协商；已经在传输中的
# 会话（含等待 ACK0 的 OACK 重传）继续使用建连时的块长，可在
# GET /api/transfers/<id> 的 block_size / payload_limit_bytes 核对。
set -euo pipefail

BASE_URL="${BASE_URL:-http://127.0.0.1:8000}"
LIMIT="${1:-}"

echo "==> GET ${BASE_URL}/api/tftp/payload-limit"
curl -sS "${BASE_URL}/api/tftp/payload-limit" | python3 -m json.tool

if [[ -z "${LIMIT}" ]]; then
  cat <<'EOF'

未传入新值，仅查询当前配置。设置示例：
  ./examples/payload_limit.sh 1400
或直接 curl：
  curl -sS -X PUT http://127.0.0.1:8000/api/tftp/payload-limit \
    -H 'Content-Type: application/json' -d '{"payload_limit_bytes": 1400}' | jq
EOF
  exit 0
fi

if ! [[ "${LIMIT}" =~ ^-?[0-9]+$ ]]; then
  echo "错误：上限必须是整数字节数，收到 ${LIMIT!r}" >&2
  exit 2
fi

echo
echo "==> PUT ${BASE_URL}/api/tftp/payload-limit  payload_limit_bytes=${LIMIT}"
curl -sS --fail-with-body -X PUT "${BASE_URL}/api/tftp/payload-limit" \
  -H 'Content-Type: application/json' \
  -d "{\"payload_limit_bytes\": ${LIMIT}}" \
  | python3 -m json.tool

echo
echo "==> 再次 GET 确认"
curl -sS "${BASE_URL}/api/tftp/payload-limit" | python3 -m json.tool

cat <<EOF

下一步：用带 blksize 的客户端发起新传输即可看到 >512 的块（本上限下
最大数据块为 $((LIMIT - 4)) 字节），例如：
  python3 examples/tftp_download.py --host 127.0.0.1 --port 69 \\
      --name boot.bin --blksize $((LIMIT - 4)) --out /tmp/boot.out
若客户端请求的 blksize 更大，服务端会按 min(请求, $((LIMIT - 4))) 截断协商。
EOF
