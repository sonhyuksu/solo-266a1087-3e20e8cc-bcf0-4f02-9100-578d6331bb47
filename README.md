# TFTP 裸机引导版本服务（FastAPI + UDP TFTP + Docker Compose）

装机时裸机通过 TFTP（`octet`）拉取引导文件。本服务在**同一个进程**内提供：

- **FastAPI（TCP 8000）**：新版上传、版本列表/换版、每笔传输状态查询、OpenAPI 文档（`/docs`）；
- **TFTP 服务（UDP 69）**：RFC 1350 `octet` 读请求，严格停等 + 超时重传 + 重试耗尽失败；
  并支持 RFC 2347/2348 `blksize` 协商（OACK/ACK0 握手、大于 512 的块）；
- **DATA 包大小可管**：`PUT /api/tftp/payload-limit` 热设置 DATA 的 UDP 载荷上限
  （**516～1472 字节，含 4 字节 TFTP 头**，对应数据块 512～1468），专为隧道/小 MTU
  装机网络控制发包大小；调整只影响新传输，在途传输沿用建连时的协商块长；
- **本地卷持久化**：所有版本文件与“当前选中版本”指针存放在 Docker 命名卷 `/data`；
- **换版钉扎**：RRQ 到达瞬间快照当前版本；在途传输及其重发始终使用旧版，换版后的新 RRQ 才走新版；
- **整块收尾**：文件大小恰为块长整数倍时，补发 0 字节空尾块并等待其 ACK，确认后才记完成
  （512 默认块与协商后的任意块长均如此）。

---

## 1. 需求对照

| 需求 | 实现位置 | 说明 |
| --- | --- | --- |
| FastAPI 提供新版上传 | `app/main.py` `POST /api/versions` | multipart 流式落盘，SHA-256，返回版本元数据；可选 `activate=true` 上传即换版 |
| API 设置 DATA 的 UDP 载荷上限（516～1472，含 4B TFTP 头） | `app/main.py` `/api/tftp/payload-limit`、`app/config.py` `PayloadLimitPolicy` | `GET` 查询；`PUT`/`POST` 设置，越界/非整数/布尔返回 400；兼容 `payload_limit_bytes`/`max_udp_payload`/`limit`/`block_size`(自动+4) 等字段与 query/form；初值取环境变量 `TFTP_UDP_PAYLOAD_LIMIT`（默认 1472） |
| blksize 协商：不超客户端请求、不超载荷上限、两边允许时 >512 | `app/tftp.py` `extract_blksize`/`negotiate_block_size`/`TransferSession` | octet RRQ 带合法 blksize（RFC 2348：8..65464）且 ≥512 时，`B=min(客户端请求, 上限-4)`，回 `OACK blksize=B`；无 blksize/非法 blksize 的旧请求按 512 直送 DATA |
| OACK 后必须收到 ACK0 才发 DATA；等 ACK0 期间同一 RRQ 算原传输 | `tftp.py` `_run_oack_handshake` + `PHASE_OACK_WAIT` | OACK 缓存重发同一份报文、块长冻结；超时按同一 `TFTP_MAX_RETRIES` 预算重发 OACK；用尽记 `failed`（`oack_*` 计数可查）；D 组中继实测丢 OACK/丢 ACK0/全丢 |
| 调上限只影响新传输 | `PayloadLimitPolicy` 运行期可变 + 会话快照 | RRQ 协商时把 `limit` 与 `block_size` 冻结进会话（`payload_limit_bytes`/`block_size`）；在途（含 OACK 等待与重发）不变；F 组传输途中改 1472→516 实测 |
| 传输查询显示实际块长与已确认字节数 | `TransferSession.snapshot()` | `block_size`（实际协商块长）、`requested_block_size`、`payload_limit_bytes`、`oack_options`、`acknowledged_bytes` 等；在途也可查（G 组 ACK1 后实测 1468/1468） |
| 传输状态查询 | `GET /api/transfers`、`GET /api/transfers/{id}` | 每笔含实际块长、已确认字节、重发次数、服务读文件字节等（见 §5） |
| 文件存本地卷 | `app/storage.py` + `docker-compose.yml` | 命名卷 `tftp-boot-data` → `/data`；布局 `versions/<id>/{meta.json,file}` + `active.json` |
| UDP 接受 TFTP octet 读请求 | `app/tftp.py` `TftpServer` | 单 UDP 套接字，按客户端地址 demux；解析 RRQ 与 blksize 选项并协商（旧客户端无选项仍固定 512） |
| 单个文件小于 16 MiB | `app/config.py`、`storage.py` | 硬上限 `16*1024*1024`，累计 `>=` 上限即拒绝（**恰好 16 MiB 也返回 413**），实测 16 MiB−1 可上传 |
| 换版后新下载走新版、在途/重发用旧版 | `tftp.py` `_handle_rrq` / `TransferSession` | RRQ 时把 `VersionInfo`（含文件路径）快照进会话；会话全程持有该文件句柄，与 active 指针脱钩 |
| 只等本次所等块的 ACK 才推进 | `tftp.py` 驱动状态机 | ACK 块号必须等于 `awaited_block`；重复/迟到/越序 ACK 不推进；队列残留陈旧 ACK 二次校验丢弃 |
| 超时重发、重试用尽无确认记失败 | `tftp.py` | `TFTP_TIMEOUT` 超时重发当前块/OACK 的缓存报文；重发数达到 `TFTP_MAX_RETRIES` 仍无 ACK → `failed` 并记录原因（DATA 与 OACK 各自计数） |
| 其他终端照常下载 | 会话按客户端地址独立 | 每笔独立协程/队列/统计；一笔失败只关闭自己的文件句柄，不影响监听套接字与其他会话（已并发实测） |
| 块长整数倍时空尾块也要等确认 | `tftp.py` `PHASE_EMPTY_TAIL_*` | 最后满块 ACK 后发块号 N+1 的 0 字节 DATA，等其 ACK 才 `completed`；512B/2048B（默认块）与 4096B@1024、20000B@1396/1468（协商块）均实测 |
| 可查已确认字节/重发次数/读出字节 | 快照字段 | `block_size`、`acknowledged_bytes`、`retransmissions`、`oack_retransmissions`、`bytes_read_from_file` |
| Docker Compose 启动 | `Dockerfile`、`docker-compose.yml` | 一条 `docker compose up -d --build` 启动 HTTP+TFTP；含 `TFTP_UDP_PAYLOAD_LIMIT` 环境项 |
| 附上传请求与本地 TFTP 下载/调上限示例 | `examples/`、本文 §3–5 | `examples/upload.sh`、`examples/payload_limit.sh`（载荷上限 API）、`examples/tftp_download.py`（零依赖、`--blksize` 协商、可丢 ACK 注入）、`examples/tftp_get.sh` |
| 交付前实测核对 | `tests/verify.py`、`tests/verify_blocksize.py` | 基线 59 项 + 新特性 94 项端到端断言全部通过；另用真实 tftp-hpa / BusyBox 客户端、UDP 中继丢包、传输中调上限实测 |

## 2. 目录结构

```
/workspace
├── app/
│   ├── __init__.py
│   ├── __main__.py          # python -m app 本地启动入口
│   ├── config.py            # 环境变量配置、16MiB 限制、载荷上限域与 PayloadLimitPolicy
│   ├── storage.py           # 版本存储、16MiB 边界、active 指针、元数据
│   ├── registry.py          # 传输记录注册表
│   ├── tftp.py              # TFTP UDP 服务：blksize/OACK 协商 + 停等状态机（核心）
│   └── main.py              # FastAPI 路由（含 /api/tftp/payload-limit）+ lifespan
├── examples/
│   ├── upload.sh            # curl 上传/换版/查询示例
│   ├── payload_limit.sh     # 载荷上限 API 可运行示例（GET / PUT 516~1472）
│   ├── tftp_download.py     # 纯标准库 TFTP 客户端（--blksize/OACK、--drop-blocks）
│   └── tftp_get.sh          # 系统 tftp / busybox / 自带客户端 自动选择
├── tests/
│   ├── verify.py            # 基线端到端核对脚本（59 项断言）
│   └── verify_blocksize.py  # 块长/载荷上限/OACK 丢失/传输中调上限核对（94 项断言）
├── Dockerfile
├── docker-compose.yml
├── requirements.txt         # fastapi / uvicorn[standard] / python-multipart
├── .dockerignore
└── README.md
```

## 3. Docker Compose 启动

```bash
# 在仓库根目录
docker compose up -d --build

# 看日志（可看到 TFTP 监听、每笔 RRQ/重发/完成）
docker compose logs -f tftp-boot-server

# 健康检查
curl -s http://127.0.0.1:8000/healthz | jq
```

发布端口：`8000/tcp`（API）与 `69/udp`（TFTP）。数据保存在命名卷 `tftp-boot-data`；
如需直接用宿主机目录，把 `docker-compose.yml` 中的 `tftp-data:/data` 改为 `./data:/data`。

Compose 通过 `TFTP_UDP_PAYLOAD_LIMIT`（默认 `1472`）设置载荷上限初值；容器启动后
仍可用 API 热调整（见 §4.3），无需重启。隧道/小 MTU 场景可把该环境变量改成
`1400`（对应最大数据块 `1396`）或 `1200`（块 `1196`）。

停止并清理数据卷：`docker compose down -v`（普通 `down` 保留卷）。

> 说明：TFTP 采用**单 UDP 套接字**（始终监听/应答 69），按客户端地址区分传输，
> 因此 Compose 只需发布 `69/udp`，不会出现“每传输临时端口在 Docker NAT 后不可达”的问题；
> 已用真实 tftp-hpa、BusyBox 客户端验证与标准客户端互通（含 BusyBox `-b` 协商与上限截断）。

## 4. 上传与换版示例

### 4.1 上传请求（curl）

```bash
# 造一个引导文件（示例用 2500 字节，非 512 整数倍）
head -c 2500 /dev/urandom > /tmp/boot-v1.bin

curl -sS -X POST http://127.0.0.1:8000/api/versions \
  -F "file=@/tmp/boot-v1.bin;type=application/octet-stream" \
  -F "version_id=boot-v1" \
  -F "tftp_name=boot.bin" \
  -F "note=first boot image" \
  -F "activate=true" | jq
```

表单字段：

| 字段 | 必填 | 说明 |
| --- | --- | --- |
| `file` | 是 | 引导文件；**必须严格小于 16 MiB（16777216 字节）**，否则 `413` |
| `version_id` | 否 | 版本 ID（`[A-Za-z0-9][A-Za-z0-9._-]{0,63}`）；重复返回 `409`；缺省自动生成 `v<时间戳>-<随机>` |
| `tftp_name` | 否 | TFTP RRQ 匹配的逻辑文件名；默认取上传文件名的 basename。同一引导程序换版建议固定为 `boot.bin` |
| `note` | 否 | 备注（≤500 字符） |
| `activate` | 否 | `true` 时上传成功即切换选中版本；默认 `false` |

也可以直接用示例脚本（内部就是上面的请求 + active/transfers 查询）：

```bash
./examples/upload.sh /tmp/boot-v1.bin boot-v1 boot.bin true
# 可用 BASE_URL=http://其他地址:8000 覆盖
```

### 4.2 换版

```bash
# 上传新版（不自动激活）
head -c 2048 /dev/urandom > /tmp/boot-v2.bin   # 恰好 4 个 512 块，用于验证空尾块
curl -sS -X POST http://127.0.0.1:8000/api/versions \
  -F "file=@/tmp/boot-v2.bin" -F "version_id=boot-v2" \
  -F "tftp_name=boot.bin"

# 切换选中版本 —— 此后新 RRQ 走 boot-v2；在途传输仍钉住 boot-v1
curl -sS -X POST http://127.0.0.1:8000/api/versions/boot-v2/activate | jq

curl -s http://127.0.0.1:8000/api/active | jq
curl -s http://127.0.0.1:8000/api/versions | jq
```

### 4.3 设置 DATA 的 UDP 载荷上限（隧道控包）

上限口径是**整条 TFTP DATA 的 UDP 载荷**，包含 4 字节 TFTP 头（opcode 2 + 块号 2），
合法取值 **516～1472**；服务端据此得到最大数据块 `上限 - 4`（512～1468）。

```bash
# 查询当前配置（返回上限、4B 头、派生最大块长与取值域）
curl -s http://127.0.0.1:8000/api/tftp/payload-limit | jq

# 设置为 1400（常见隧道/偏小 MTU；最大数据块 1396）
curl -sS -X PUT http://127.0.0.1:8000/api/tftp/payload-limit \
  -H 'Content-Type: application/json' \
  -d '{"payload_limit_bytes": 1400}' | jq

# 等价写法：POST 别名 / 表单 / query / 其他字段名 / 按纯块长设置（自动 +4）
curl -sS -X POST http://127.0.0.1:8000/api/tftp/payload-limit \
  -H 'Content-Type: application/json' -d '{"max_udp_payload": 1400}' | jq
curl -sS -X PUT 'http://127.0.0.1:8000/api/tftp/payload-limit?limit=1380' | jq
curl -sS -X PUT http://127.0.0.1:8000/api/tftp/payload-limit \
  -H 'Content-Type: application/json' -d '{"block_size": 1396}' | jq

# 越界/非法 -> 400（515、1473、非整数、布尔均拒绝）
curl -s -o /dev/null -w '%{http_code}\n' -X PUT http://127.0.0.1:8000/api/tftp/payload-limit \
  -H 'Content-Type: application/json' -d '{"payload_limit_bytes": 1473}'   # 400
```

也可以直接跑可运行示例脚本（无额外依赖，内部就是 GET/PUT + 后续下载提示）：

```bash
./examples/payload_limit.sh            # 只查询
BASE_URL=http://127.0.0.1:8000 ./examples/payload_limit.sh 1400
```

协商与生效语义（与 `tests/verify_blocksize.py` 一一对应）：

1. octet RRQ 带**合法 `blksize` 且请求 ≥512** 时，协商块长
   `B = min(客户端 blksize, payload_limit_bytes - 4)`：既不超过客户端请求，
   也保证每个 DATA 报文 ≤ 运维上限；客户端要 >512 且上限允许 >512 时 `B > 512`。
2. 服务端先回 `OACK blksize=<B>`，**收到客户端 ACK 0 后才发 DATA 块 1**；
   等 ACK 0 期间超时只重发同一份 OACK，协商结果不变，重试用尽记 `failed`。
3. RRQ 不带 `blksize`（tftp-hpa 默认、BusyBox 不加 `-b`、各类旧客户端）或
   `blksize` 非法时，不协商、不发 OACK，DATA 一律按 **512** 字节块发送。
4. API 调整只改当前策略，**只影响之后的新 RRQ**；每笔传输在创建时把
   `block_size` 与 `payload_limit_bytes` 快照进记录，在途传输（含 OACK 重传、
   DATA 重传、空尾块）全程沿用。
5. 整块文件（大小恰为 `B` 的整数倍）仍发 0 字节空尾块并等其 ACK 才 `completed`。

## 5. 本地 TFTP 下载示例

### 5.1 推荐：仓库自带零依赖客户端（也用于故障注入）

```bash
python3 examples/tftp_download.py \
  --host 127.0.0.1 --port 69 \
  --name boot.bin --out /tmp/boot-v2.out

cmp /tmp/boot-v2.bin /tmp/boot-v2.out && echo "内容一致"
```

带 `blksize` 协商（RRQ 携带选项、自动处理 OACK 与 ACK0，终止判定以 OACK 回报块长为准）：

```bash
# 先把载荷上限放到 1472（默认即是），再请求 1428 -> 协商块长 1428
curl -sS -X PUT http://127.0.0.1:8000/api/tftp/payload-limit \
  -H 'Content-Type: application/json' -d '{"payload_limit_bytes": 1472}' >/dev/null

python3 examples/tftp_download.py --name boot.bin --blksize 1428 \
  --out /tmp/boot-blk.out
# 输出含“协商块长 1428（实际按 1428 收块）… OACK 1 次”
cmp /tmp/boot-v2.bin /tmp/boot-blk.out && echo "内容一致"

# 上限压到 1400 后，请求 1428 会被截断为 1396（=1400-4）
./examples/payload_limit.sh 1400
python3 examples/tftp_download.py --name boot.bin --blksize 1428 --out /tmp/boot-blk2.out
```

模拟“空尾块的首个 ACK 丢失”，观察服务端超时重发后完成：

```bash
# boot-v2 恰为 2048 字节 => 块 1..4 为满块，块 5 是 0 字节空尾块
python3 examples/tftp_download.py --name boot.bin \
  --out /tmp/boot-v2.out --drop-blocks 5 --linger 2

curl -s http://127.0.0.1:8000/api/transfers | jq '.transfers[0]'
```

输出中该笔记录关键统计应为：

```json
{
  "status": "completed",
  "version_id": "boot-v2",
  "file_size": 2048,
  "block_size": 512,
  "acked_block": 5,
  "acknowledged_bytes": 2048,
  "bytes_read_from_file": 2048,
  "retransmissions": 1,
  "data_packets_sent": 6
}
```

`--drop-blocks 1,6` 可同时注入多个块的首个 ACK 丢失；`--linger` 让客户端在收到终止块后
继续停留以应答重传，保证“丢最终 ACK → 重发 → 补 ACK → 完成”的确定性。

OACK 丢失 / ACK0 丢失的确定性注入由 `tests/verify_blocksize.py` 内置的 UDP 中继完成
（中继按方向丢弃指定 OACK/ACK0），运行见 §7；该脚本还覆盖“OACK 持续丢失→重试用尽
failed 且同一 RRQ 只有一笔记录”与“传输中调上限”。

### 5.2 系统 TFTP 客户端

```bash
# tftp-hpa / 经典 BSD tftp（交互式命令；默认 RRQ 不带 blksize，即旧客户端 512 路径）
printf 'mode octet\nget boot.bin /tmp/boot.out\nquit\n' | tftp 127.0.0.1 69

# BusyBox 默认同样不带 blksize；-b 发起真实 RFC2348 协商
busybox tftp -g -r boot.bin -l /tmp/boot.out 127.0.0.1 69
busybox tftp -g -r boot.bin -l /tmp/boot-b1024.out -b 1024 127.0.0.1 69

# 或自动选择三者（无系统 tftp 时回落到自带 Python 客户端）
TFTP_NAME=boot.bin OUT=/tmp/boot.out ./examples/tftp_get.sh
```

> 本机直跑服务且 TFTP 用高端口时：`TFTP_PORT=16969 ./examples/tftp_get.sh`，
> 或 `python3 examples/tftp_download.py --port 16969 ...`。
> 实测 tftp-hpa 5.2 默认 RRQ 不含 blksize（记录 `requested_block_size=null`、
> `block_size=512`）；BusyBox 1.35.0 `-b 1024` 与 `-b 1428`（上限 1400 时被
> 协商为 1396）均逐字节一致，OACK/ACK0 与空尾块流程正常。

### 5.3 传输状态字段

`GET /api/transfers`（可加 `?status=in_progress|completed|failed`）返回 `counts` 与
`transfers[]`；`GET /api/transfers/<id>` 返回单笔详情：

| 字段 | 含义 |
| --- | --- |
| `id` | 传输 ID（`tf-<12 hex>`）；OACK 等待期间到失败/完成始终是同一 ID |
| `status` | `in_progress` / `completed` / `failed` |
| `phase` | 状态机阶段：`oack_wait` / `more` / `short_final` / `empty_tail_pending` / `empty_tail_wait` |
| `client.ip` / `client.port` | TFTP 客户端地址（按此 demux；经中继时是中继端口） |
| `requested_filename` | RRQ 请求的文件名 |
| `version_id` / `version_filename` / `tftp_name` | **本笔钉住的版本快照**（换版不变） |
| `file_size` | 文件字节数 |
| `block_size` | **本笔实际使用的块长**：旧客户端/非法选项=512；协商后=`min(请求 blksize, 上限-4)`，且建连后冻结 |
| `requested_block_size` | 客户端 RRQ 请求的 blksize（未协商为 `null`） |
| `payload_limit_bytes` | 建连时 API 载荷上限快照（含 4B 头）；传输中调上限不改本笔 |
| `oack_options` / `negotiated` | 实际回给客户端的 OACK 选项（如 `{"blksize":"1024"}`）/是否走握手 |
| `awaited_block` | 当前已发出、正在等待 ACK 的块号；OACK 等 ACK0 期间为 `0` |
| `acked_block` | 已被接受并推进的最高 ACK 块号（ACK0 握手时为 0） |
| `acknowledged_bytes` | 已收到对应 ACK 所覆盖的字节数（按 `min(acked_block*block_size, file_size)` 计；空尾块 ACK 不增字节） |
| `bytes_read_from_file` | 服务经 `file.read(block_size)` 实际读出的字节累计；重发复用已缓存的当前块/OACK 报文，**不重复读文件** |
| `retransmissions` / `data_packets_sent` | DATA 块超时重发次数（不含首次）/ DATA 报文总数（首次+重发） |
| `oack_retransmissions` / `oack_packets_sent` | OACK 等 ACK0 超时重发次数 / OACK 报文总数（首次+重发） |
| `last_retransmit_at` / `started_at` / `updated_at` / `finished_at` | 时间戳（本地时区 ISO） |
| `error` | 失败原因（OACK/ACK0 或 DATA 的 ACK 超时重试耗尽 / 客户端 ERROR / 服务异常） |

## 6. 配置项（环境变量）

| 变量 | 默认 | 说明 |
| --- | --- | --- |
| `DATA_DIR` | `/data` | 本地卷根目录（版本与 active 指针） |
| `HTTP_HOST` | `0.0.0.0` | FastAPI 绑定地址 |
| `HTTP_PORT` | `8000` | FastAPI 端口（容器 CMD 固定 8000，Compose 映射 8000） |
| `TFTP_HOST` | `0.0.0.0` | TFTP UDP 绑定地址 |
| `TFTP_PORT` | `69` | TFTP UDP 端口 |
| `TFTP_TIMEOUT` | `1.0` | 等待当前块/OACK 的 ACK 超时秒数；超时即重发 |
| `TFTP_MAX_RETRIES` | `5` | 最大重发次数（不含首次）；DATA 与 OACK 各自按此预算；用尽仍无 ACK → failed |
| `TFTP_UDP_PAYLOAD_LIMIT` | `1472` | DATA 的 UDP 载荷上限初值（**含 4B TFTP 头**，合法 516~1472）；运行期可用 API 热改，热改只影响新传输 |
| `MAX_FILE_SIZE` | `16777216` | 上传字节上限，代码按“严格小于”判断 |

## 7. 本地（无 Docker）运行与核对

```bash
python3 -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt

# 终端 A：启动服务（TFTP 用 16969 避免非 root 绑定 69）
DATA_DIR=./data TFTP_PORT=16969 HTTP_PORT=18000 python3 -m app

# 终端 B：跑端到端核对（脚本会自启两个隔离服务、自动选空闲端口与临时目录）
python3 tests/verify.py            # 基线：59 项
python3 tests/verify_blocksize.py  # 新特性：94 项（载荷上限 API/blksize/OACK 丢失/传输中调上限）
```

在容器内也可直接跑同一套核对：

```bash
docker compose exec tftp-boot-server python tests/verify.py
docker compose exec tftp-boot-server python tests/verify_blocksize.py
```

`tests/verify.py` 覆盖：上传/列表/激活/409/404、16 MiB 边界（413 与 16 MiB−1 201）、
换版在途钉扎 + 并发终端、丢 ACK 精确重发计数、2048B/512B/0B 的空尾块收尾、
重试耗尽失败与失败隔离、查询接口一致性、卷持久化重启恢复，共 **59 项断言**。

`tests/verify_blocksize.py` 覆盖（共 **94 项断言**，连续两次运行均全绿）：

- API：默认 1472/最大块 1468；PUT 516、1472 边界；515/1473/0/超大/非整数/布尔 → 400；
  POST 别名、`max_udp_payload`/`limit` query/`block_size` 换算等兼容入口；`/config`、`/settings`、`/healthz`；
- 协商矩阵：`1428@1472→1428`、`2000@1472→1468`（截断）、`2000@1200→1196`、
  `512@1200→512`（仍 OACK）、`1428@516→512`（下限）；逐块校验载荷长度与报文不超上限、内容一致；
- 整块收尾：4096=4×1024 → 4 满块 + 块5 空尾等 ACK；原始 socket 证明 RRQ 后第一包是 OACK、
  ACK0 后才是 DATA 块1；
- OACK 丢失：UDP 中继丢首个 OACK → 服务端 1 次 OACK 重发（共 2 个 OACK）后成功；
  丢首个 ACK0 → 同样靠 OACK 重发恢复；OACK 全丢（retries=4）→ OACK 发 5 次后 failed、
  `data_packets_sent=0`、`awaited_block=0`，且同一中继端口只有同一笔记录；
- 非法 `blksize=abc` → 无 OACK、首包即 512 DATA、内容完整；
- 在途进度：B=1468 时 ACK 块1 后查询 `acked_block=1/acknowledged_bytes=1468`；
- 传输中调上限：B=1468 的在途传输在块1 ACK 前把上限 1472→516，记录块长/上限快照不变、
  完成内容正确；随后新传输协商到 512；调回 1472 后新传输恢复 1468。

## 8. 实测结果（本交付环境）

环境：Linux 容器（无 Docker 引擎、非 root），Python 3.11.2；依赖按 `requirements.txt`
安装到隔离目录后以 `PYTHONPATH` 运行（与镜像内 `pip install -r requirements.txt` 等价）。

- **`python3 tests/verify.py`：59/59 通过，退出码 0**（改动后回归，原有行为无变化）。
  关键确定性计数（沿用基线）：换版途中 C1 丢块 1、6 两个 ACK → `retransmissions=2`、
  `data_packets_sent=8`、`acknowledged_bytes=bytes_read_from_file=3000`；C2 → 1 次重发、
  7 个 DATA；2048B 空尾块丢失 → 重发 1 次空块、6 个 DATA、`acked_block=5`；512B/0B 边界；
  严格服务重试耗尽 failed 且另一终端成功；16 MiB 边界 413/201；重启持久化。
- **`python3 tests/verify_blocksize.py`：94/94 通过，退出码 0；连续再跑一次仍 94/94**。关键实测计数：
  - 协商矩阵五种组合的 OACK 值、记录 `block_size`/`requested_block_size`/
    `payload_limit_bytes`、客户端最大载荷与“报文 ≤ 上限”全部断言通过；
  - 4096B@1024：`acked_block=5`、`acknowledged_bytes=4096`、`data_packets_sent=5`
    （4 满 + 1 空尾），客户端确收 `(block=5,len=0)`；原始探针确认首包 OACK、ACK0 后才 DATA；
  - 中继丢首个 OACK：中继 `oack_dropped=1`，服务端 `oack_packets_sent=2`、
    `oack_retransmissions=1`、`block_size=1024` 完成 4096B；丢首个 ACK0 同样恢复
    （客户端收到 2 次 OACK）；OACK 全丢（`max_retries=4`、超时 0.35s）：
    约 1.75s 后 `failed`，OACK 共 5 次（首+4 重发）、`data_packets_sent=0`、
    `awaited_block=0`，该中继端口下传输记录恰有 1 笔；
  - 传输中调上限（B 服务超时 2s 卡点）：B=1468 在途记录在 PUT 516 后详情仍为
    `block_size=1468/payload_limit_bytes=1472`，放行后 200000B 完整完成、
    `acknowledged_bytes=200000`；其后新 RRQ（请求 1428）协商为 512、上限快照 516；
    调回 1472 后新传输恢复 1468。
- **以 Dockerfile 同款命令 `uvicorn app.main:app --host 127.0.0.1 --port 18000`
  启动真实长进程（TFTP 16969、`TFTP_UDP_PAYLOAD_LIMIT=1472`）做的手工实测**：
  - `examples/payload_limit.sh` 无参 GET 与 `1400` PUT 全流程成功；越界 515/1473 实返 400；
  - **真实旧客户端 tftp-hpa 5.2**（Debian 12 官方包解包，仅用 libc）：默认交互式
    `mode octet/get boot.bin` 下载 3000B，`cmp` 一致；记录 `requested_block_size=null`、
    `oack_options={}`、`block_size=512`、`acked_block=6`；`examples/tftp_get.sh` 经 PATH
    自动选中该二进制同样成功；
  - **真实 BusyBox 1.35.0**（Debian 12 官方包解包）：默认 `tftp -g -r boot.bin …`
    3000B 一致（512 路径）；`-b 1024` 下载 4096B 一致，记录 OACK `blksize=1024`、
    `acked_block=5`（含空尾 ACK）、5 个 DATA、0 重发；上限设 1400 后 `-b 1428` 下载
    20000B 一致，服务端协商截断为 **1396**（`acked_block=15`）；
  - 仓库自带 `examples/tftp_download.py --blksize 1428`（上限 1400）实跑输出
    “协商块长 1396… OACK 1 次”，产物 `cmp` 一致；
  - 对该长进程复现“传输中调上限”（`/tmp/live_midchange.py`）：B=1468 在途时
    PUT 516，在途记录不变并完整完成 20000B（0 重发），随后新传输协商 512，输出
    `LIVE_MIDCHANGE_OK`；
  - 对该长进程经 UDP 中继注入首个 OACK 丢失（`/tmp/live_oack_loss.py`）：
    服务端 1.0s 超时重发同一 OACK（日志“第 1 次 OACK 重发，块长仍为 1024”），
    随后收到 ACK0 并完成 20000B，记录 `oack_packets_sent=2/oack_retransmissions=1`，
    输出 `LIVE_OACK_LOSS_OK`；服务日志全程无 Traceback/异常。
- **Compose/镜像静态核对**：`docker-compose.yml` 通过 YAML 解析，端口
  `8000:8000/tcp`、`69:69/udp`、`TFTP_UDP_PAYLOAD_LIMIT=1472`、命名卷与 healthcheck
  结构正确；全部 Python 文件 `py_compile` 通过，三个 shell 示例 `bash -n` 通过。

## 9. 已实现 / 已验证 / 未完成

**已实现（本次改动）**

- 载荷上限 API：`GET /api/tftp/payload-limit`、`PUT/POST /api/tftp/payload-limit`、
  `GET /api/tftp/config`、`GET/PUT/POST /api/tftp/settings`；严格 516～1472（含 4B 头）
  校验与 400；多字段名/query/form/`block_size` 换算兼容；`/healthz` 与 `/` 索引同步回报。
- `PayloadLimitPolicy` 运行期可变策略 + `TFTP_UDP_PAYLOAD_LIMIT` 环境初值（非法启动即报错）。
- TFTP blksize 协商（RFC 2347/2348）：合法值判定、`min(请求, 上限-4)` 交集、OACK 构造、
  ACK0 握手状态机、OACK 缓存重传与独立重试/计数、会话级块长与上限快照、
  协商块长下的停等/短块/空尾块/字节统计全链路泛化。
- 示例与文档：`examples/payload_limit.sh`、`tftp_download.py --blksize`/OACK 支持、
  `tests/verify_blocksize.py`（94 项）、README 全面更新、Compose 环境项与版本号 1.1.0。
- 原有能力全部保留并回归通过：上传/换版/钉扎、512 默认路径、DATA 丢包重传、
  重试耗尽失败与隔离、16 MiB 边界、持久化、空尾块语义。

**已验证（在本交付沙箱内实际执行）**

- 两套核对脚本合计 **153 项断言全绿**（59 基线 + 94 新特性；新套件连跑两次稳定）。
- 真实 tftp-hpa 5.2 与 BusyBox 1.35.0 客户端（Debian 官方包解包）实测旧客户端 512 路径、
  BusyBox `-b 1024` 协商与 `-b 1428` 被上限截断到 1396，内容均逐字节一致。
- 真实 `uvicorn app.main:app` 长进程上实跑 API 示例、Python `--blksize` 客户端、
  传输中调上限驱动、OACK 丢失中继驱动，均有 OK 输出与服务端日志/记录佐证。

**未完成 / 环境限制（需在有 Docker 的环境做最后一步）**

- 本沙箱**没有 Docker 引擎**（无 `docker` CLI / daemon / `/var/run/docker.sock`，
  且当前为非 root 的容器内环境），因此未能在此实际执行 `docker compose up --build`、
  镜像构建与容器内两套 `tests/verify*.py`。已用与 Dockerfile 相同的
  `uvicorn app.main:app` 命令、相同依赖版本、相同 Compose 环境变量（高端口规避非 root
  绑定 69）完成等价运行验证；Compose 文件通过 YAML/结构校验。请在交付环境执行：
  `docker compose up -d --build`，然后
  `docker compose exec tftp-boot-server python tests/verify.py` 与
  `docker compose exec tftp-boot-server python tests/verify_blocksize.py` 复核，
  并用 `./examples/payload_limit.sh 1400` 做一次真机/隧道联调。
- 载荷上限当前保存在进程内存（API 热改；重启回到 `TFTP_UDP_PAYLOAD_LIMIT`/默认 1472），
  未做持久化；如需重启保留运维调整，可把策略写入 `/data` 下的 JSON。
- 传输记录仍仅保存在进程内存（重启清空历史列表）；版本文件与 active 指针持久化于卷。
- 协商仅实现 `blksize`（未实现 `tsize`/`timeout` 等其他 RFC 2347 选项；未知选项忽略，
  不影响 blksize 协商）；TFTP 仅 octet。
- 未加鉴权、TLS、多 worker/水平扩展；当前为单进程单事件循环。生产部署请置于可信装机网络
  或反向代理/防火墙之后；隧道场景请按实际路径 MTU 把上限设为 `MTU-28`（如 1500→1472、
  PPPoE 1492→1464、常见隧道 1400/1380 等），并在客户端请求相应或更大的 blksize。
- 未提供版本删除/GC 接口（刻意保留旧版本以支撑在途钉扎与回溯；卷容量需自行规划）。
