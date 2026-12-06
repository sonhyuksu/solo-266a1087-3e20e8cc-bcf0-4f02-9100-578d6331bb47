#!/usr/bin/env python3
"""新特性端到端核对：DATA UDP 载荷上限 API + blksize/OACK 协商。

覆盖任务点名的全部新行为：
  A. API 边界：GET 默认值；PUT 516/1472 成功；515/1473/非整数/布尔 400；
     POST 别名与多种字段名；GET /api/tftp/config、/api/tftp/settings；healthz；
  B. 协商矩阵（octet + 合法 blksize 且 >=512）：
       min(客户端请求, 上限-4)；两边都允许时块长 >512；上限截断；
       上限=516 时即使客户端要 1428 也回到 512；blksize=512 仍走 OACK；
  C. 整块文件按协商块长收尾：4096=4*1024 -> 4 个满块 + 块5 空尾，等 ACK；
     且 RRQ 后服务端第一包必须是 OACK，收到 ACK0 后才发 DATA 块1；
  D. OACK 丢失（UDP 中继丢首个 OACK）-> 服务端超时重发同一份 OACK、
     沿用原协商块长 -> 客户端成功；另测首个 ACK0 被丢 -> 同样靠 OACK 重发恢复；
     OACK 持续丢失 -> 重试用尽 failed，同一 relay 端口只有同一笔传输记录，
     且从未发出 DATA（data_packets_sent=0、awaited_block=0）；
  E. 非法 blksize（abc）-> 不协商、无 OACK，直接按 512 发 DATA；
  F. 传输中调上限：在一笔 B=1468 的传输卡在块2 ACK 前时把上限改成 516，
     在途记录 block_size/payload_limit_bytes 不变、完成内容正确；
     调上限后的新 RRQ 按新上限协商到 512；再调回 1472 新传输又回到 1468；
  G. 协商块长下的在途进度查询：ACK 块1 后记录 acked_block=1、
     acknowledged_bytes=1468、block_size=1468。

运行：
    PYTHONPATH=/tmp/pylibs python3 tests/verify_blocksize.py
退出码 0 表示全部核对通过。脚本自启两个隔离服务与临时数据目录。
"""

from __future__ import annotations

import json
import os
import socket
import struct
import sys
import tempfile
import threading
import time
import urllib.error
import urllib.request
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(ROOT / "examples"))
sys.path.insert(0, str(Path(__file__).resolve().parent))

from app.config import Settings  # noqa: E402
from app.main import create_app  # noqa: E402
from tftp_download import (  # noqa: E402
    OP_ACK,
    OP_OACK,
    TftpClient,
    build_ack,
    build_rrq,
    parse_oack,
)
from verify import (  # noqa: E402
    Report,
    UvicornThread,
    free_port,
    http_get,
    multipart_upload,
    pattern,
    wait_client_port,
)

LOG = lambda *a: print(*a, flush=True)  # noqa: E731


# --------------------------------------------------------------------- HTTP
def http_call(base: str, path: str, method: str = "GET", obj=None):
    data = None
    headers = {}
    if obj is not None:
        data = json.dumps(obj).encode("utf-8")
        headers["Content-Type"] = "application/json"
    req = urllib.request.Request(base + path, data=data, method=method, headers=headers)
    try:
        with urllib.request.urlopen(req, timeout=10) as resp:
            return resp.status, json.loads(resp.read().decode("utf-8"))
    except urllib.error.HTTPError as exc:
        try:
            body = json.loads(exc.read().decode("utf-8"))
        except Exception:  # noqa: BLE001
            body = {"raw": exc.read().decode("utf-8", "replace")}
        return exc.code, body


def set_limit(base: str, value, *, method: str = "PUT", key: str = "payload_limit_bytes"):
    return http_call(base, "/api/tftp/payload-limit", method=method, obj={key: value})


# -------------------------------------------------------------------- relay
class UdpRelay:
    """本机 UDP 中继：客户端 -> relay:port -> 服务端；双向原样转发。

    可注入：丢弃 server->client 的前 N 个 OACK（或全部 OACK）、
    丢弃 client->server 的前 N 个 ACK 块0。用于确定性复现 OACK/ACK0 丢失。
    """

    def __init__(self, server_port: int, *, drop_oack: int = 0,
                 drop_all_oack: bool = False, drop_ack0: int = 0,
                 name: str = "relay") -> None:
        self.sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        self.sock.bind(("127.0.0.1", 0))
        self.port = self.sock.getsockname()[1]
        self.server_addr = ("127.0.0.1", server_port)
        self.client_addr: tuple[str, int] | None = None
        self._drop_oack_left = drop_oack
        self._drop_all_oack = drop_all_oack
        self._drop_ack0_left = drop_ack0
        self.oack_dropped = 0
        self.oack_forwarded = 0
        self.ack0_dropped = 0
        self._stop = threading.Event()
        self._thread = threading.Thread(target=self._loop, name=name, daemon=True)

    def start(self) -> "UdpRelay":
        self._thread.start()
        return self

    def stop(self) -> None:
        self._stop.set()
        try:
            self.sock.close()
        except OSError:
            pass
        self._thread.join(timeout=5)

    def _loop(self) -> None:
        self.sock.settimeout(0.2)
        while not self._stop.is_set():
            try:
                pkt, addr = self.sock.recvfrom(65535)
            except socket.timeout:
                continue
            except OSError:
                return
            if addr == self.server_addr:
                # 服务端 -> 客户端
                if len(pkt) >= 2 and struct.unpack("!H", pkt[:2])[0] == OP_OACK:
                    if self._drop_all_oack or self._drop_oack_left > 0:
                        self.oack_dropped += 1
                        if not self._drop_all_oack:
                            self._drop_oack_left -= 1
                        continue
                    self.oack_forwarded += 1
                if self.client_addr is not None:
                    self.sock.sendto(pkt, self.client_addr)
            else:
                # 客户端 -> 服务端；第一个包（RRQ）学到客户端地址。
                if self.client_addr is None:
                    self.client_addr = addr
                if len(pkt) >= 4 and struct.unpack("!H", pkt[:2])[0] == OP_ACK:
                    block = struct.unpack("!H", pkt[2:4])[0]
                    if block == 0 and self._drop_ack0_left > 0:
                        self._drop_ack0_left -= 1
                        self.ack0_dropped += 1
                        continue
                self.sock.sendto(pkt, self.server_addr)


# ------------------------------------------------------------- raw helpers
def raw_full_download(tftp_port: int, rrq: bytes, *, deadline: float = 12.0):
    """用原始 socket 完成一次 TFTP 下载（能处理 OACK），返回 (data, info)。"""
    sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    sock.settimeout(0.5)
    sock.sendto(rrq, ("127.0.0.1", tftp_port))
    data = bytearray()
    next_block = 1
    eff_bs = 512
    first_packet_opcode = None
    first_data_opcode = None
    first_data_len = None
    oack_count = 0
    deadline_at = time.monotonic() + deadline
    try:
        while time.monotonic() < deadline_at:
            try:
                pkt, src = sock.recvfrom(65535)
            except socket.timeout:
                continue
            if len(pkt) < 2:
                continue
            op = struct.unpack("!H", pkt[:2])[0]
            if first_packet_opcode is None:
                first_packet_opcode = op
            if op == 5:
                raise AssertionError("收到 TFTP ERROR: " + pkt[4:].split(b"\x00", 1)[0].decode("replace"))
            if op == OP_OACK:
                oack_count += 1
                opts = parse_oack(pkt)
                eff_bs = int(opts.get("blksize", "512"))
                sock.sendto(build_ack(0), src)
                continue
            if op != 3 or len(pkt) < 4:
                continue
            block = struct.unpack("!H", pkt[2:4])[0]
            payload = pkt[4:]
            if first_data_opcode is None:
                first_data_opcode = op
                first_data_len = len(payload)
            if block == next_block:
                data.extend(payload)
                next_block += 1
                sock.sendto(build_ack(block), src)
                if len(payload) < eff_bs:
                    break
            elif block < next_block:
                sock.sendto(build_ack(block), src)
        else:
            raise TimeoutError("raw_full_download 超时")
    finally:
        sock.close()
    return bytes(data), {
        "first_packet_opcode": first_packet_opcode,
        "first_opcode": first_data_opcode,
        "first_data_len": first_data_len,
        "oack_count": oack_count,
        "negotiated_block": eff_bs,
        "blocks": next_block - 1,
    }


def run_client_thread(client: TftpClient, name: str) -> dict:
    box: dict = {"client": client}

    def target() -> None:
        try:
            box["data"] = client.download(name)
        except Exception as exc:  # noqa: BLE001
            box["error"] = repr(exc)

    thread = threading.Thread(target=target, name=f"blk-client-{name}", daemon=True)
    box["thread"] = thread
    thread.start()
    return box


def find_rec(base: str, client_port: int, *, expect_status: str | None = None,
             timeout: float = 15.0) -> dict:
    deadline = time.time() + timeout
    last = None
    while time.time() < deadline:
        _, data = http_get(base, "/api/transfers")
        for rec in data["transfers"]:
            if rec["client"]["port"] == client_port:
                if expect_status is None or rec["status"] == expect_status:
                    return rec
                last = rec
        time.sleep(0.1)
    raise AssertionError(f"找不到 port={client_port} status={expect_status} 的记录 last={last!r}")


def start_server(tmp_root: Path, tag: str, *, timeout: float, retries: int):
    http_port = free_port("tcp")
    tftp_port = free_port("udp")
    data_dir = tmp_root / f"data-{tag}"
    settings = Settings(
        data_dir=str(data_dir), http_host="127.0.0.1", http_port=http_port,
        tftp_host="127.0.0.1", tftp_port=tftp_port,
        tftp_timeout=timeout, tftp_max_retries=retries,
    )
    app = create_app(settings)
    server = UvicornThread(app, http_port).start()
    base = f"http://127.0.0.1:{http_port}"
    return server, base, tftp_port, data_dir


def main() -> int:
    report = Report()
    R = report.check
    tmp_root = Path(tempfile.mkdtemp(prefix="tftp-blk-verify-"))
    LOG(f"[setup] 临时数据目录：{tmp_root}")

    # A 服务：常规超时/重试，覆盖协商矩阵、收尾、OACK 丢失、非法选项。
    srvA, baseA, tftpA, _ = start_server(tmp_root, "A", timeout=0.35, retries=4)
    # B 服务：长超时，专用于“传输中调上限”的确定性卡点。
    srvB, baseB, tftpB, _ = start_server(tmp_root, "B", timeout=2.0, retries=10)

    MAT = pattern(71, 5000)       # 非整块，用于协商矩阵
    EXACT = pattern(83, 4096)     # 恰为 4*1024，用于协商块空尾
    PROG = pattern(13, 300_000)   # 大文件，用于在途进度查询
    MID = pattern(97, 200_000)    # 传输中调上限场景

    try:
        # =========================================================== A0 API
        LOG("\n[A0] 载荷上限 API：默认值 / 查询 / 边界校验")
        st, cfg = http_get(baseA, "/api/tftp/payload-limit")
        R(st == 200 and cfg["payload_limit_bytes"] == 1472
          and cfg["tftp_header_bytes"] == 4 and cfg["max_block_size"] == 1468
          and cfg["min_payload_limit_bytes"] == 516
          and cfg["max_payload_limit_bytes"] == 1472
          and cfg["default_block_size"] == 512,
          "GET /api/tftp/payload-limit 默认 1472（含头）-> 最大块 1468",
          json.dumps(cfg, ensure_ascii=False))

        st, cfg2 = http_get(baseA, "/api/tftp/config")
        R(st == 200 and cfg2["payload"]["payload_limit_bytes"] == 1472
          and cfg2["runtime"]["port"] == tftpA
          and cfg2["runtime"]["max_retries"] == 4,
          "GET /api/tftp/config 合并运行时参数与载荷策略")
        st, settings_alias = http_get(baseA, "/api/tftp/settings")
        R(st == 200 and settings_alias["payload"]["max_block_size"] == 1468,
          "GET /api/tftp/settings 别名可用")
        _, health = http_get(baseA, "/healthz")
        R(health["tftp"]["payload_limit_bytes"] == 1472
          and health["tftp"]["max_block_size"] == 1468,
          "/healthz 回报当前载荷上限与最大块长")

        st, body = set_limit(baseA, 516)
        R(st == 200 and body["applied"] is True and body["config"]["max_block_size"] == 512,
          "PUT 516（下限）成功 -> max_block=512", f"status={st} {body}")
        st, body = set_limit(baseA, 1472)
        R(st == 200 and body["config"]["payload_limit_bytes"] == 1472
          and body["config"]["max_block_size"] == 1468,
          "PUT 1472（上限）成功 -> max_block=1468")
        for bad in (515, 1473, 0, 100000):
            st, body = set_limit(baseA, bad)
            R(st == 400 and "516" in json.dumps(body, ensure_ascii=False),
              f"越界值 {bad} 被拒 400 且提示范围", f"status={st} body={body}")
        st, body = http_call(baseA, "/api/tftp/payload-limit", "PUT",
                             {"payload_limit_bytes": "abc"})
        R(st == 400, "非整数上限字符串被拒 400", f"status={st} body={body}")
        st, body = http_call(baseA, "/api/tftp/payload-limit", "PUT",
                             {"payload_limit_bytes": True})
        R(st == 400, "布尔值被拒 400", f"status={st} body={body}")
        st, body = set_limit(baseA, 1400, method="POST", key="max_udp_payload")
        R(st == 200 and body["config"]["payload_limit_bytes"] == 1400
          and body["config"]["max_block_size"] == 1396,
          "POST 别名 + max_udp_payload 字段名生效（1400 -> 块 1396）", f"status={st}")
        st, body = http_call(baseA, "/api/tftp/payload-limit?limit=1380", "PUT")
        # 注意：PUT 带 query 且无 body 时，解析器先取 query；上面 http_call obj=None
        # 不会发 body。
        R(st == 200 and body["config"]["payload_limit_bytes"] == 1380,
          "query 参数 ?limit=1380 也可设置", f"status={st} body={body}")
        st, body = http_call(baseA, "/api/tftp/payload-limit", "PUT", {"block_size": 1024})
        R(st == 200 and body["config"]["payload_limit_bytes"] == 1028
          and body["config"]["max_block_size"] == 1024,
          "兼容 block_size=1024（数据块口径）-> 含头上限 1028", f"status={st} body={body}")
        # 恢复到矩阵常用上限。
        set_limit(baseA, 1472)

        # ======================================================= A1 上传矩阵文件
        LOG("\n[A1] 上传协商矩阵文件 mat.bin(5000) 并激活")
        st, body = multipart_upload(baseA, filename="mat.bin", content=MAT, fields={
            "version_id": "ver-mat", "tftp_name": "mat.bin", "activate": "true",
            "note": "blocksize matrix",
        })
        R(st == 201 and body["version"]["size"] == 5000 and body["activated"] is True,
          "mat.bin 上传并激活", f"status={st} {body}")

        # ======================================================= B 协商矩阵
        LOG("\n[B] blksize 协商矩阵：交集规则 / >512 / 截断 / 下限")

        def negotiated_download(*, blksize, cap, label, expect_bs, expect_max_payload=None,
                                expect_acked_block=None, deadline=20.0):
            set_limit(baseA, cap)
            c = TftpClient(host="127.0.0.1", port=tftpA, deadline=deadline,
                           socket_timeout=0.5, blksize=blksize)
            data = c.download("mat.bin")
            rec = find_rec(baseA, c.local_port, expect_status="completed")
            max_len = max((n for _, n, dup in c.received_blocks if not dup), default=0)
            R(data == MAT, f"[{label}] 内容与 MAT 逐字节一致（{len(data)}B）",
              f"err len={len(data)}")
            R(c.oack_options == {"blksize": str(expect_bs)}
              and c.negotiated_block_size == expect_bs,
              f"[{label}] 客户端收到 OACK blksize={expect_bs}",
              f"oack={c.oack_options} neg={c.negotiated_block_size}")
            R(rec["block_size"] == expect_bs
              and rec["requested_block_size"] == blksize
              and rec["payload_limit_bytes"] == cap
              and rec["oack_options"] == {"blksize": str(expect_bs)}
              and rec["negotiated"] is True,
              f"[{label}] 传输记录实际块长={expect_bs}、请求={blksize}、上限快照={cap}",
              json.dumps({k: rec.get(k) for k in
                          ("block_size", "requested_block_size", "payload_limit_bytes",
                           "oack_options", "negotiated", "status")}, ensure_ascii=False))
            R(max_len == (expect_max_payload or expect_bs),
              f"[{label}] 客户端收到的最大 DATA 载荷={max_len}（期望 {expect_max_payload or expect_bs}）",
              f"blocks={c.received_blocks[:6]}")
            wire_max = max((n + 4 for _, n, _ in c.received_blocks), default=0)
            R(wire_max <= cap, f"[{label}] 最大 DATA 报文 {wire_max}B <= 载荷上限 {cap}",
              f"wire_max={wire_max}")
            R(rec["acknowledged_bytes"] == 5000 and rec["status"] == "completed",
              f"[{label}] completed 且 acknowledged_bytes=5000",
              f"acked={rec['acknowledged_bytes']} acked_block={rec['acked_block']}")
            if expect_acked_block is not None:
                R(rec["acked_block"] == expect_acked_block,
                  f"[{label}] 最终 ACK 块号={expect_acked_block}", f"acked_block={rec['acked_block']}")
            R(rec["retransmissions"] == 0 and rec["oack_retransmissions"] == 0
              and rec["oack_packets_sent"] == 1,
              f"[{label}] 无丢包：DATA/OACK 均 0 重发，OACK 仅发 1 次",
              json.dumps({k: rec[k] for k in
                          ("retransmissions", "oack_retransmissions", "oack_packets_sent")}))
            return c, rec

        # B1: 客户端要 1428，上限 1472（max data 1468）-> 双方都允许 -> 1428 (>512)
        negotiated_download(blksize=1428, cap=1472, label="B1 1428@1472",
                            expect_bs=1428, expect_max_payload=1428, expect_acked_block=4)
        # 5000 = 3*1428 + 716 -> 4 块，末块 716 短块

        # B2: 客户端要 2000，上限 1472 -> 截断到 1468
        negotiated_download(blksize=2000, cap=1472, label="B2 2000@1472 截断",
                            expect_bs=1468, expect_max_payload=1468, expect_acked_block=4)
        # 5000 = 3*1468 + 596 -> 4 块

        # B3: 上限压到 1200（max data 1196），客户端要 2000 -> 协商 1196
        negotiated_download(blksize=2000, cap=1200, label="B3 2000@1200 隧道上限",
                            expect_bs=1196, expect_max_payload=1196, expect_acked_block=5)
        # 5000 = 4*1196=4784 + 216 -> 5 块

        # B4: 客户端恰好要 512，上限 1200 -> 512（仍走 OACK 握手）
        negotiated_download(blksize=512, cap=1200, label="B4 512@1200",
                            expect_bs=512, expect_max_payload=512, expect_acked_block=10)
        # 5000 = 9*512 + 392 -> 10 块

        # B5: 上限下限 516（max data 512），客户端要 1428 -> 回到 512
        negotiated_download(blksize=1428, cap=516, label="B5 1428@516 下限",
                            expect_bs=512, expect_max_payload=512, expect_acked_block=10)

        # ======================================================= C 整块空尾
        LOG("\n[C] 4096=4*1024 整块文件：协商 1024 + 空尾块5 等 ACK；OACK 先行")
        st, body = multipart_upload(baseA, filename="exact.bin", content=EXACT, fields={
            "version_id": "ver-exact", "tftp_name": "exact.bin", "activate": "true",
        })
        R(st == 201, "exact.bin(4096) 上传并激活", f"status={st} body={body}")
        set_limit(baseA, 1472)

        cC = TftpClient(host="127.0.0.1", port=tftpA, deadline=20.0, blksize=1024)
        dataC = cC.download("exact.bin")
        pC = wait_client_port(cC)
        rC = find_rec(baseA, pC, expect_status="completed")
        R(dataC == EXACT and cC.negotiated_block_size == 1024,
          "C1 协商 1024 下载 4096B 内容一致", f"len={len(dataC)}")
        R(rC["block_size"] == 1024 and rC["acked_block"] == 5
          and rC["acknowledged_bytes"] == 4096 and rC["bytes_read_from_file"] == 4096,
          "C2 记录：块长1024、确认到块5（4满+1空尾）、已确认/已读=4096",
          json.dumps({k: rC[k] for k in ("block_size", "acked_block", "acknowledged_bytes",
                                         "bytes_read_from_file", "status")}, ensure_ascii=False))
        empty_tail = [b for b, n, dup in cC.received_blocks if b == 5 and n == 0 and not dup]
        R(bool(empty_tail), "C3 客户端收到块5 的 0 字节空尾 DATA（且其 ACK 后才完成）",
          f"blocks={cC.received_blocks}")
        R(rC["data_packets_sent"] == 5 and rC["retransmissions"] == 0,
          "C4 DATA 总数=5（4 满块 + 1 空尾），0 重发",
          f"packets={rC['data_packets_sent']}")

        # 原始 socket 顺序探针：RRQ(blksize=1024) 后第一包必须是 OACK；
        # 回 ACK0 后第二包必须是 DATA 块1（1024 载荷）。随后完整收尾。
        rrq_order = build_rrq("exact.bin", blksize=1024)
        dataO, infoO = raw_full_download(tftpA, rrq_order)
        R(infoO["oack_count"] == 1 and infoO["first_packet_opcode"] == OP_OACK,
          "C5 RRQ 带 blksize 后服务端第一包是 OACK（不是 DATA）",
          json.dumps(infoO, ensure_ascii=False))
        R(infoO["negotiated_block"] == 1024 and infoO["first_data_len"] == 1024
          and dataO == EXACT,
          "C6 ACK0 后才收到 DATA 块1（载荷 1024），全文一致",
          json.dumps(infoO, ensure_ascii=False))

        # ======================================================= D OACK 丢失
        LOG("\n[D] UDP 中继注入 OACK / ACK0 丢失")
        # D1：首个 OACK 在 server->client 方向被丢 -> 重发同一 OACK 后成功。
        rel1 = UdpRelay(tftpA, drop_oack=1, name="relay-oack-loss").start()
        try:
            cD1 = TftpClient(host="127.0.0.1", port=rel1.port, deadline=20.0,
                              socket_timeout=0.5, blksize=1024)
            boxD1 = run_client_thread(cD1, "exact.bin")
            boxD1["thread"].join(timeout=30)
            R(not boxD1["thread"].is_alive() and "error" not in boxD1
              and boxD1.get("data") == EXACT,
              "D1 首个 OACK 丢失后客户端仍下载成功（收到重发的 OACK）",
              f"error={boxD1.get('error')}")
            rD1 = find_rec(baseA, rel1.port, expect_status="completed")
            R(rel1.oack_dropped == 1 and rel1.oack_forwarded >= 1,
              "D2 中继确实丢弃 1 个 OACK 并转发了重发 OACK",
              f"dropped={rel1.oack_dropped} forwarded={rel1.oack_forwarded}")
            R(rD1["block_size"] == 1024 and rD1["oack_retransmissions"] == 1
              and rD1["oack_packets_sent"] == 2 and rD1["retransmissions"] == 0
              and rD1["acked_block"] == 5 and rD1["acknowledged_bytes"] == 4096,
              "D3 服务端 OACK 重发 1 次（共 2 个 OACK），协商块长仍 1024，最终完成",
              json.dumps({k: rD1[k] for k in ("block_size", "oack_retransmissions",
                                              "oack_packets_sent", "retransmissions",
                                              "acked_block", "acknowledged_bytes")},
                         ensure_ascii=False))
        finally:
            rel1.stop()

        # D2：首个 ACK0 在 client->server 方向被丢 -> 服务端超时重发 OACK，恢复。
        rel2 = UdpRelay(tftpA, drop_ack0=1, name="relay-ack0-loss").start()
        try:
            cD2 = TftpClient(host="127.0.0.1", port=rel2.port, deadline=20.0,
                              socket_timeout=0.5, blksize=1024)
            boxD2 = run_client_thread(cD2, "exact.bin")
            boxD2["thread"].join(timeout=30)
            R(not boxD2["thread"].is_alive() and "error" not in boxD2
              and boxD2.get("data") == EXACT,
              "D4 首个 ACK0 丢失后靠 OACK 重发恢复，下载成功",
              f"error={boxD2.get('error')}")
            rD2 = find_rec(baseA, rel2.port, expect_status="completed")
            R(rel2.ack0_dropped == 1 and len(cD2.oack_events) >= 2,
              "D5 中继丢弃 1 个 ACK0，客户端收到至少 2 次 OACK（含重发）",
              f"ack0_dropped={rel2.ack0_dropped} oack_events={len(cD2.oack_events)}")
            R(rD2["oack_retransmissions"] == 1 and rD2["block_size"] == 1024
              and rD2["status"] == "completed",
              "D6 服务端等 ACK0 超时重发 OACK 1 次，原协商结果不变并完成",
              json.dumps({k: rD2[k] for k in ("oack_retransmissions", "block_size", "status")},
                         ensure_ascii=False))
        finally:
            rel2.stop()

        # D3：OACK 持续全部丢失 -> 重试用尽 failed；同一 RRQ 始终是同一笔传输。
        rel3 = UdpRelay(tftpA, drop_all_oack=True, name="relay-oack-all-drop").start()
        try:
            cD3 = TftpClient(host="127.0.0.1", port=rel3.port, deadline=4.0,
                              socket_timeout=0.3, blksize=1024)
            boxD3 = run_client_thread(cD3, "exact.bin")
            rD3 = find_rec(baseA, rel3.port, timeout=12, expect_status="failed")
            R(rD3["status"] == "failed" and rD3["block_size"] == 1024
              and rD3["negotiated"] is True,
              "D7 OACK 全丢：该传输重试用尽记 failed，协商块长已冻结为 1024",
              json.dumps({k: rD3.get(k) for k in ("status", "block_size", "error")},
                         ensure_ascii=False))
            R(rD3["oack_retransmissions"] == 4 and rD3["oack_packets_sent"] == 5
              and rD3["data_packets_sent"] == 0 and rD3["awaited_block"] == 0,
              "D8 max_retries=4：OACK 共发 5 次（首+4 重发），从未进入 DATA（0 DATA，等块0）",
              json.dumps({k: rD3[k] for k in ("oack_retransmissions", "oack_packets_sent",
                                              "data_packets_sent", "awaited_block")},
                         ensure_ascii=False))
            R(bool(rD3["error"]) and ("ACK 0" in rD3["error"] or "OACK" in rD3["error"]),
              "D9 失败原因明确记录 OACK/ACK0 超时重试耗尽", f"error={rD3['error']}")
            _, all_recs = http_get(baseA, "/api/transfers")
            same_addr = [t for t in all_recs["transfers"] if t["client"]["port"] == rel3.port]
            R(len(same_addr) == 1 and same_addr[0]["id"] == rD3["id"],
              "D10 等待 ACK0 期间同一 RRQ 只对应同一笔传输记录（无新会话/无重复记录）",
              f"count={len(same_addr)} ids={[t['id'] for t in same_addr]}")
            boxD3["thread"].join(timeout=8)
        finally:
            rel3.stop()

        # ======================================================= E 非法 blksize
        LOG("\n[E] 非法 blksize=abc：忽略协商，无 OACK，直接 512 DATA")
        # 重新激活 mat.bin（前面 C/D 用的是 exact）。
        st, _ = http_call(baseA, "/api/versions/ver-mat/activate", "POST")
        R(st == 200, "切回 active=ver-mat", f"status={st}")
        bad_rrq = build_rrq("mat.bin") + b"blksize\x00abc\x00"
        dataE, infoE = raw_full_download(tftpA, bad_rrq)
        R(infoE["oack_count"] == 0 and infoE["first_opcode"] == 3
          and infoE["first_data_len"] == 512 and infoE["negotiated_block"] == 512,
          "E1 非法 blksize 不触发 OACK，首个报文是 512 字节 DATA 块1",
          json.dumps(infoE, ensure_ascii=False))
        R(dataE == MAT, "E2 非法 blksize 回落 512 后内容完整一致",
          f"len={len(dataE)} info={infoE}")

        # ======================================================= G 在途进度
        LOG("\n[G] 协商块长下的在途进度查询（ACK 块1 后）")
        st, body = multipart_upload(baseA, filename="prog.bin", content=PROG, fields={
            "version_id": "ver-prog", "tftp_name": "prog.bin", "activate": "true",
        })
        R(st == 201, "prog.bin(300000) 上传并激活", f"status={st}")
        set_limit(baseA, 1472)
        gate = threading.Event()
        block2_seen = threading.Event()

        def on_progress_block(block: int, payload: bytes, duplicate: bool) -> None:
            if block == 2 and not duplicate:
                block2_seen.set()
                gate.wait(timeout=20)

        cG = TftpClient(host="127.0.0.1", port=tftpA, deadline=30.0,
                         socket_timeout=0.5, blksize=1468, on_block=on_progress_block)
        boxG = run_client_thread(cG, "prog.bin")
        pG = wait_client_port(cG)
        R(block2_seen.wait(timeout=10), "G1 客户端收到协商块长 1468 的块2（已过块1 ACK）")
        recG = find_rec(baseA, pG, expect_status="in_progress", timeout=8)
        R(recG["block_size"] == 1468 and recG["acked_block"] == 1
          and recG["acknowledged_bytes"] == 1468 and recG["awaited_block"] == 2,
          "G2 在途查询：实际块长 1468、已确认块1=1468 字节、当前等块2",
          json.dumps({k: recG[k] for k in ("status", "phase", "block_size", "acked_block",
                                           "acknowledged_bytes", "awaited_block")},
                     ensure_ascii=False))
        gate.set()
        boxG["thread"].join(timeout=30)
        R(not boxG["thread"].is_alive() and "error" not in boxG and boxG.get("data") == PROG,
          "G3 放行后进度下载完整完成", f"error={boxG.get('error')}")
        rG = find_rec(baseA, pG, expect_status="completed")
        R(rG["block_size"] == 1468 and rG["acknowledged_bytes"] == 300000
          and rG["status"] == "completed",
          "G4 完成记录块长 1468、已确认 300000",
          json.dumps({k: rG[k] for k in ("block_size", "acknowledged_bytes", "status")},
                     ensure_ascii=False))

        # ======================================================= F 传输中调上限
        LOG("\n[F] 传输中调上限：只影响新传输，在途沿用原块长")
        st, body = multipart_upload(baseB, filename="mid.bin", content=MID, fields={
            "version_id": "ver-mid", "tftp_name": "mid.bin", "activate": "true",
        })
        R(st == 201, "B 服务 mid.bin(200000) 上传并激活", f"status={st}")
        st, _ = set_limit(baseB, 1472)
        R(st == 200, "B 服务上限置 1472")

        gateF = threading.Event()
        block1_seen = threading.Event()

        def on_mid_block(block: int, payload: bytes, duplicate: bool) -> None:
            if block == 1 and not duplicate:
                block1_seen.set()
                gateF.wait(timeout=20)

        cF = TftpClient(host="127.0.0.1", port=tftpB, deadline=40.0,
                        socket_timeout=0.5, blksize=1468, on_block=on_mid_block)
        boxF = run_client_thread(cF, "mid.bin")
        pF = wait_client_port(cF)
        R(block1_seen.wait(timeout=10), "F1 在途大传输已发出块1（B=1468）并卡在 ACK 前")
        recF = find_rec(baseB, pF, expect_status="in_progress", timeout=8)
        R(recF["block_size"] == 1468 and recF["payload_limit_bytes"] == 1472
          and recF["oack_options"] == {"blksize": "1468"}
          and recF["status"] == "in_progress",
          "F2 调上限前在途记录冻结块长 1468 / 上限快照 1472",
          json.dumps({k: recF[k] for k in ("status", "block_size", "payload_limit_bytes",
                                           "oack_options", "awaited_block")}, ensure_ascii=False))

        # 传输进行中把上限调到最小值 516。
        st, body = set_limit(baseB, 516)
        R(st == 200 and body["config"]["max_block_size"] == 512,
          "F3 传输途中 PUT 上限=516 成功", f"status={st} body={body.get('config')}")
        _, cfg_now = http_get(baseB, "/api/tftp/payload-limit")
        R(cfg_now["payload_limit_bytes"] == 516 and cfg_now["max_block_size"] == 512,
          "F4 全局策略已变为 516/块512")
        _, recF_after = http_get(baseB, f"/api/transfers/{recF['id']}")
        R(recF_after["block_size"] == 1468 and recF_after["payload_limit_bytes"] == 1472
          and recF_after["status"] == "in_progress",
          "F5 在途传输详情的实际块长/上限快照保持 1468/1472 不变",
          json.dumps({k: recF_after[k] for k in ("block_size", "payload_limit_bytes",
                                                 "status", "acknowledged_bytes")},
                     ensure_ascii=False))

        gateF.set()
        boxF["thread"].join(timeout=40)
        R(not boxF["thread"].is_alive() and "error" not in boxF and boxF.get("data") == MID,
          "F6 放行后原传输按 1468 块长完成且内容一致", f"error={boxF.get('error')}")
        rF = find_rec(baseB, pF, expect_status="completed")
        R(rF["block_size"] == 1468 and rF["acknowledged_bytes"] == 200000
          and rF["status"] == "completed",
          "F7 原传输最终记录仍是 block_size=1468、已确认 200000",
          json.dumps({k: rF[k] for k in ("block_size", "acknowledged_bytes", "status")},
                     ensure_ascii=False))

        # 调上限后的新 RRQ：客户端要 1428，但全局上限 516 -> 协商 512。
        cF2 = TftpClient(host="127.0.0.1", port=tftpB, deadline=25.0, blksize=1428)
        dataF2 = cF2.download("mid.bin")
        pF2 = cF2.local_port
        rF2 = find_rec(baseB, pF2, expect_status="completed")
        R(dataF2 == MID and cF2.negotiated_block_size == 512
          and cF2.oack_options == {"blksize": "512"},
          "F8 调上限后的新传输按新上限协商到 512（客户端请求 1428 被截断）",
          f"neg={cF2.negotiated_block_size} oack={cF2.oack_options}")
        R(rF2["block_size"] == 512 and rF2["payload_limit_bytes"] == 516
          and max((n for _, n, d in cF2.received_blocks if not d), default=0) == 512,
          "F9 新传输记录 block_size=512、上限快照=516、满块载荷恰 512",
          json.dumps({k: rF2[k] for k in ("block_size", "payload_limit_bytes")}, ensure_ascii=False))

        # 再调回 1472：新传输重新允许 >512。
        st, _ = set_limit(baseB, 1472)
        R(st == 200, "F10 上限调回 1472")
        cF3 = TftpClient(host="127.0.0.1", port=tftpB, deadline=25.0, blksize=1468)
        dataF3 = cF3.download("mid.bin")
        rF3 = find_rec(baseB, cF3.local_port, expect_status="completed")
        R(dataF3 == MID and cF3.negotiated_block_size == 1468
          and rF3["block_size"] == 1468 and rF3["payload_limit_bytes"] == 1472,
          "F11 恢复上限后新传输重新协商到 1468（API 热调整可逆）",
          f"neg={cF3.negotiated_block_size} rec={rF3['block_size']}")

    finally:
        LOG("\n[teardown] 停止核对服务")
        srvA.stop()
        srvB.stop()

    LOG("\n" + "=" * 64)
    LOG(f"块长/载荷上限核对完成：{report.passed} 项通过，{len(report.failed)} 项失败")
    if report.failed:
        LOG("失败项：" + "; ".join(report.failed))
        return 1
    LOG("全部新特性核对通过 ✅")
    return 0


if __name__ == "__main__":
    os.chdir(ROOT)
    raise SystemExit(main())
