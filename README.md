# TFTP 裸机引导版本服务（FastAPI + UDP TFTP + Docker Compose）

装机时裸机通过 TFTP（`octet`）拉取引导文件。本服务在**同一个进程**内提供：

- **FastAPI（TCP 8000）**：新版上传、版本列表/换版、每笔传输状态查询、OpenAPI 文档（`/docs`）；
- **TFTP 服务（UDP 69）**：RFC 1350 `octet` 读请求，固定 512 字节块，严格停等 + 超时重传 + 重试耗尽失败；
- **本地卷持久化**：所有版本文件与“当前选中版本”指针存放在 Docker 命名卷 `/data`；
- **换版钉扎**：RRQ 到达瞬间快照当前版本；在途传输及其重发始终使用旧版，换版后的新 RRQ 才走新版；
- **整块收尾**：文件大小恰为 512 整数倍时，补发 0 字节空尾块并等待其 ACK，确认后才记完成。

---

## 1. 需求对照

| 需求 | 实现位置 | 说明 |
| --- | --- | --- |
| FastAPI 提供新版上传 | `app/main.py` `POST /api/versions` | multipart 流式落盘，SHA-256，返回版本元数据；可选 `activate=true` 上传即换版 |
| 传输状态查询 | `GET /api/transfers`、`GET /api/transfers/{id}` | 每笔含已确认字节、重发次数、服务读文件字节等（见 §5） |
| 文件存本地卷 | `app/storage.py` + `docker-compose.yml` | 命名卷 `tftp-boot-data` → `/data`；布局 `versions/<id>/{meta.json,file}` + `active.json` |
| UDP 接受 TFTP octet 读请求 | `app/tftp.py` `TftpServer` | 单 UDP 套接字，按客户端地址 demux；解析 RRQ（忽略选项，固定 512） |
| 单个文件小于 16 MiB | `app/config.py`、`storage.py` | 硬上限 `16*1024*1024`，累计 `>=` 上限即拒绝（**恰好 16 MiB 也返回 413**），实测 16 MiB−1 可上传 |
| 换版后新下载走新版、在途/重发用旧版 | `tftp.py` `_handle_rrq` / `TransferSession` | RRQ 时把 `VersionInfo`（含文件路径）快照进会话；会话全程持有该文件句柄，与 active 指针脱钩 |
| 只等本次所等块的 ACK 才推进 | `tftp.py` 驱动状态机 | ACK 块号必须等于 `awaited_block`；重复/迟到/越序 ACK 不推进；队列残留陈旧 ACK 二次校验丢弃 |
| 超时重发、重试用尽无确认记失败 | `tftp.py` | `TFTP_TIMEOUT` 超时重发当前块缓存报文；重发数达到 `TFTP_MAX_RETRIES` 仍无 ACK → `failed` 并记录原因 |
| 其他终端照常下载 | 会话按客户端地址独立 | 每笔独立协程/队列/统计；一笔失败只关闭自己的文件句柄，不影响监听套接字与其他会话（已并发实测） |
| 512 整数倍时空尾块也要等确认 | `tftp.py` `PHASE_EMPTY_TAIL_*` | 最后满块 ACK 后发块号 N+1 的 0 字节 DATA，等其 ACK 才 `completed`；2048B/512B 均实测 |
| 可查已确认字节/重发次数/读出字节 | 快照字段 | `acknowledged_bytes`、`retransmissions`、`bytes_read_from_file` |
| Docker Compose 启动 | `Dockerfile`、`docker-compose.yml` | 一条 `docker compose up -d --build` 启动 HTTP+TFTP |
| 附上传请求与本地 TFTP 下载示例 | `examples/`、本文 §3–4 | `examples/upload.sh`、`examples/tftp_download.py`（零依赖、可丢 ACK 注入）、`examples/tftp_get.sh` |
| 交付前实测核对 | `tests/verify.py` | 59 项端到端断言全部通过；另用真实 tftp-hpa / BusyBox 客户端实测兼容 |

## 2. 目录结构

```
/workspace
├── app/
│   ├── __init__.py
│   ├── __main__.py          # python -m app 本地启动入口
│   ├── config.py            # 环境变量配置与 16MiB/512 常量
│   ├── storage.py           # 版本存储、16MiB 边界、active 指针、元数据
│   ├── registry.py          # 传输记录注册表
│   ├── tftp.py              # TFTP UDP 服务与会话停等状态机（核心）
│   └── main.py              # FastAPI 路由 + lifespan 启停 TFTP
├── examples/
│   ├── upload.sh            # curl 上传/换版/查询示例
│   ├── tftp_download.py     # 纯标准库 TFTP 客户端（含 --drop-blocks 丢包注入）
│   └── tftp_get.sh          # 系统 tftp / busybox / 自带客户端 自动选择
├── tests/
│   └── verify.py            # 自启双服务的端到端核对脚本（59 项断言）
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

停止并清理数据卷：`docker compose down -v`（普通 `down` 保留卷）。

> 说明：TFTP 采用**单 UDP 套接字**（始终监听/应答 69），按客户端地址区分传输，
> 因此 Compose 只需发布 `69/udp`，不会出现“每传输临时端口在 Docker NAT 后不可达”的问题；
> 已用真实 tftp-hpa、BusyBox 客户端验证与标准客户端互通。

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

## 5. 本地 TFTP 下载示例

### 5.1 推荐：仓库自带零依赖客户端（也用于故障注入）

```bash
python3 examples/tftp_download.py \
  --host 127.0.0.1 --port 69 \
  --name boot.bin --out /tmp/boot-v2.out

cmp /tmp/boot-v2.bin /tmp/boot-v2.out && echo "内容一致"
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
  "acked_block": 5,
  "acknowledged_bytes": 2048,
  "bytes_read_from_file": 2048,
  "retransmissions": 1,
  "data_packets_sent": 6
}
```

`--drop-blocks 1,6` 可同时注入多个块的首个 ACK 丢失；`--linger` 让客户端在收到终止块后
继续停留以应答重传，保证“丢最终 ACK → 重发 → 补 ACK → 完成”的确定性。

### 5.2 系统 TFTP 客户端

```bash
# tftp-hpa / 经典 BSD tftp（交互式命令）
printf 'mode octet\nget boot.bin /tmp/boot.out\nquit\n' | tftp 127.0.0.1 69

# 或 BusyBox
busybox tftp -g -r boot.bin -l /tmp/boot.out 127.0.0.1 69

# 或自动选择三者（无系统 tftp 时回落到自带 Python 客户端）
TFTP_NAME=boot.bin OUT=/tmp/boot.out ./examples/tftp_get.sh
```

> 本机直跑服务且 TFTP 用高端口时：`TFTP_PORT=16969 ./examples/tftp_get.sh`，
> 或 `python3 examples/tftp_download.py --port 16969 ...`。

### 5.3 传输状态字段

`GET /api/transfers`（可加 `?status=in_progress|completed|failed`）返回 `counts` 与
`transfers[]`；`GET /api/transfers/<id>` 返回单笔详情：

| 字段 | 含义 |
| --- | --- |
| `id` | 传输 ID（`tf-<12 hex>`） |
| `status` | `in_progress` / `completed` / `failed` |
| `client.ip` / `client.port` | TFTP 客户端地址（按此 demux） |
| `requested_filename` | RRQ 请求的文件名 |
| `version_id` / `version_filename` / `tftp_name` | **本笔钉住的版本快照**（换版不变） |
| `file_size` / `block_size` | 文件字节数 / 512 |
| `awaited_block` | 当前已发出、正在等待 ACK 的块号 |
| `acked_block` | 已被接受并推进的块号 |
| `acknowledged_bytes` | 已收到对应 ACK 所覆盖的字节数（按 `min(acked_block*512, file_size)` 计；空尾块 ACK 不增字节） |
| `bytes_read_from_file` | 服务经 `file.read(512)` 实际读出的字节累计；重发复用已缓存的当前块报文，**不重复读文件** |
| `retransmissions` | 超时导致的重发次数（不含首次发送） |
| `data_packets_sent` | DATA 报文发送总数（首次 + 重发） |
| `last_retransmit_at` / `started_at` / `updated_at` / `finished_at` | 时间戳（本地时区 ISO） |
| `error` | 失败原因（超时重试耗尽 / 客户端 ERROR / 服务异常） |

## 6. 配置项（环境变量）

| 变量 | 默认 | 说明 |
| --- | --- | --- |
| `DATA_DIR` | `/data` | 本地卷根目录（版本与 active 指针） |
| `HTTP_HOST` | `0.0.0.0` | FastAPI 绑定地址 |
| `HTTP_PORT` | `8000` | FastAPI 端口（容器 CMD 固定 8000，Compose 映射 8000） |
| `TFTP_HOST` | `0.0.0.0` | TFTP UDP 绑定地址 |
| `TFTP_PORT` | `69` | TFTP UDP 端口 |
| `TFTP_TIMEOUT` | `1.0` | 等待当前块 ACK 的超时秒数；超时即重发 |
| `TFTP_MAX_RETRIES` | `5` | 最大重发次数（不含首次）；用尽仍无 ACK → failed |
| `MAX_FILE_SIZE` | `16777216` | 上传字节上限，代码按“严格小于”判断 |

## 7. 本地（无 Docker）运行与核对

```bash
python3 -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt

# 终端 A：启动服务（TFTP 用 16969 避免非 root 绑定 69）
DATA_DIR=./data TFTP_PORT=16969 HTTP_PORT=18000 python3 -m app

# 终端 B：跑端到端核对（脚本会自启两个隔离服务、自动选空闲端口与临时目录）
python3 tests/verify.py
```

在容器内也可直接跑同一套核对：

```bash
docker compose exec tftp-boot-server python tests/verify.py
```

`tests/verify.py` 覆盖：上传/列表/激活/409/404、16 MiB 边界（413 与 16 MiB−1 201）、
换版在途钉扎 + 并发终端、丢 ACK 精确重发计数、2048B/512B/0B 的空尾块收尾、
重试耗尽失败与失败隔离、查询接口一致性、卷持久化重启恢复，共 **59 项断言**。

## 8. 实测结果（本交付环境）

- **`python3 tests/verify.py`：59/59 通过，退出码 0**（Python 3.11.2，依赖即
  `requirements.txt` 中锁定并已安装的 fastapi 0.115.6 / uvicorn 0.34.0 /
  python-multipart 0.0.20）。关键实测计数（确定性，非模糊断言）：
  - 换版途中两笔并发下载均在换版前建立并钉住 `ver-old`：
    丢块 1、块 6 两个 ACK 的 C1 → `completed`，`retransmissions=2`、
    `data_packets_sent=8`（6 块 + 2 重发）、`acknowledged_bytes=bytes_read_from_file=3000`；
    丢块 3 ACK 的 C2 → `retransmissions=1`、`data_packets_sent=7`，内容均与旧版逐字节一致；
    换版后新 RRQ（C3）归属 `ver-new`，收到 2048B 新内容。
  - 2048B（4×512）丢空尾块（块 5）首个 ACK → 客户端收到 `(block=5,len=0)`，
    服务端重发 1 次空块后 `completed`，`acked_block=5`、`acknowledged_bytes=2048`、
    `retransmissions=1`、`data_packets_sent=6`；无丢包时 `retransmissions=0` 同样经空尾 ACK 完成。
  - 恰好 512B：块 1 满 + 块 2 空尾；丢块 2 ACK → 重发 1 次、3 个 DATA、`acked_block=2`、已确认 512。
  - 0 字节文件：唯一空 DATA 块 1 等 ACK 后完成，统计全 0。
  - 严格配置（`TFTP_MAX_RETRIES=1`、超时 0.25s）下从不回 ACK 的传输在约 0.75s 后记为
    `failed`（`retransmissions=1`，原因含 ACK 超时/重试耗尽）；同一服务上另一终端随后正常下载成功。
  - 上传恰好 `16777216` 字节 → `413` 且半成品目录清理；`16777215` 字节 → `201`。
  - 重启进程后版本文件/元数据与 `active.json` 指针恢复，TFTP 下载正常。
- **示例脚本实跑**：以与 Dockerfile 相同的 `uvicorn app.main:app` 命令启动真实进程，
  `examples/upload.sh` 完成 2500B 上传+激活+查询；`tftp_download.py` 与 `tftp_get.sh`
  回落路径下载内容 `cmp` 一致；`--drop-blocks 5 --linger 2` 故障注入记录与上述一致。
- **真实第三方客户端互通**（从 Debian 12 官方包解包运行，未改动服务）：
  - `tftp-hpa 5.2+20150808-1.4`：交互式 `mode octet` + `get` 下载 3000B 与 2048B 均逐字节一致，
    2048B 笔 `acked_block=5`（空尾 ACK 被标准客户端正常确认）；
  - `BusyBox 1.35.0` 的 `tftp -g -r ... -l ... HOST PORT`：3000B 与 2048B 均一致完成。

## 9. 已实现 / 已验证 / 未完成

**已实现**

- FastAPI 全套接口：上传（流式、SHA-256、严格 <16 MiB、ID 校验/冲突）、版本列表、
  激活换版、active 查询、传输列表/详情（含状态过滤、404/400/409/413 处理）、`/healthz`、`/docs`。
- 原生 asyncio UDP TFTP 服务：RRQ 解析、octet 校验、文件名匹配、单套接字按地址会话、
  停等状态机、超时重发、重试耗尽失败、客户端 ERROR 处理、套接字异步错误容错、优雅关停。
- 版本钉扎与空尾块语义、完整统计口径、本地卷持久化与重启加载。
- Dockerfile + docker-compose.yml（命名卷、端口、环境变量、healthcheck；容器内以 root 运行以便绑定 UDP 69）。
- 三个示例脚本 + 本 README + 59 项端到端核对脚本。

**已验证（在本交付沙箱内实际执行）**

- `tests/verify.py` 全绿（59 项），覆盖需求点名的“换版时丢确认”与“整块大小文件收尾”，
  并包含失败隔离、并发、16 MiB 边界、持久化重启、0 字节边界。
- 用真实 uvicorn 进程跑通随仓库示例脚本；用真实 tftp-hpa 与 BusyBox 客户端验证协议互通。
- `docker-compose.yml` 通过 YAML 解析与结构校验；依赖版本在本机 Python 3.11 上实际安装并运行成功。

**未完成 / 环境限制（需在有 Docker 的环境做最后一步）**

- 本沙箱**没有 Docker 引擎**（无 `docker` CLI / daemon / `/var/run/docker.sock`，也无 root 安装权限），
  因此未能在此实际执行 `docker compose up --build` 与镜像内 `tests/verify.py`。
  Dockerfile 采用标准 `python:3.11-slim-bookworm` + 已验证可安装的锁定依赖，风险很低；
  请在交付环境执行 `docker compose up -d --build`，然后
  `docker compose exec tftp-boot-server python tests/verify.py` 复核。
- 传输记录仅保存在进程内存（重启清空历史列表）；版本文件与 active 指针持久化于卷。
  如需要长期审计，可后续加 JSONL/SQLite 持久化。
- TFTP 仅实现 RFC 1350 octet + 固定 512 块；不协商 RFC 2347 `blksize/tsize` 选项
  （选项被解析但忽略，客户端按默认 512 工作；已用主流客户端验证）。
- 未加鉴权、TLS、多 worker/水平扩展；当前为单进程单事件循环（TFTP 与 API 同循环，
  单文件读最多 512B/次，16 MiB 上传为分块流式）。生产部署请置于可信装机网络或反向代理/防火墙之后。
- 未提供版本删除/GC 接口（刻意保留旧版本以支撑在途钉扎与回溯；卷容量需自行规划）。
