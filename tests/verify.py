#!/usr/bin/env python3
"""端到端核对脚本（纯本地、自启 FastAPI + TFTP，不依赖 Docker）。

覆盖需求中的关键行为：
  1. 上传新版（multipart）、版本列表、激活换版、active 查询；
  2. 16 MiB 硬限制：恰好 16 MiB 拒绝(413)，16 MiB-1 接受；
  3. 换版瞬间在途传输钉住旧版本，换版后新 RRQ 走新版本；
  4. 丢 ACK -> 服务端超时重发 -> 收到所等块 ACK 才推进；
     重试用尽无 ACK -> failed，且其他终端照常下载；
  5. 文件大小为 512 整数倍时，0 字节空尾块也必须等 ACK 才算完成
     （含 2048 字节与恰好 512 字节两种）；
  6. 每笔可查 acknowledged_bytes / retransmissions / bytes_read_from_file；
  7. 数据卷持久化：重启进程后版本与 active 指针仍在，TFTP 仍可用。

运行：
    python3 tests/verify.py
退出码 0 表示全部核对通过。
"""

from __future__ import annotations

import json
import os
import socket
import sys
import tempfile
import threading
import time
import urllib.error
import urllib.request
import uuid
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(ROOT / "examples"))

import uvicorn  # noqa: E402

from app.config import Settings  # noqa: E402
from app.main import create_app  # noqa: E402
from tftp_download import TftpClient, build_rrq  # noqa: E402

LOG = lambda *a: print(*a, flush=True)


class Report:
    def __init__(self) -> None:
        self.passed = 0
        self.failed: list[str] = []

    def check(self, cond: bool, name: str, detail: str = "") -> None:
        if cond:
            self.passed += 1
            LOG(f"  ✅ PASS  {name}")
        else:
            self.failed.append(name)
            LOG(f"  ❌ FAIL  {name}" + (f"  -> {detail}" if detail else ""))


def free_port(kind: str) -> int:
    sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM if kind == "udp" else socket.SOCK_STREAM)
    sock.bind(("127.0.0.1", 0))
    port = sock.getsockname()[1]
    sock.close()
    return port


def http_get(base: str, path: str, timeout: float = 10.0):
    with urllib.request.urlopen(base + path, timeout=timeout) as resp:
        return resp.status, json.loads(resp.read().decode("utf-8"))


def http_post_json(base: str, path: str):
    req = urllib.request.Request(base + path, data=b"", method="POST")
    with urllib.request.urlopen(req, timeout=10) as resp:
        return resp.status, json.loads(resp.read().decode("utf-8"))


def multipart_upload(base: str, *, filename: str, content: bytes, fields: dict[str, str]):
    boundary = "----verify-" + uuid.uuid4().hex
    body = bytearray()
    for key, value in fields.items():
        body += f"--{boundary}\r\n".encode()
        body += f'Content-Disposition: form-data; name="{key}"\r\n\r\n'.encode()
        body += f"{value}\r\n".encode("utf-8")
    body += f"--{boundary}\r\n".encode()
    body += (
        f'Content-Disposition: form-data; name="file"; filename="{filename}"\r\n'
    ).encode("utf-8")
    body += b"Content-Type: application/octet-stream\r\n\r\n"
    body += content
    body += f"\r\n--{boundary}--\r\n".encode()
    req = urllib.request.Request(
        base + "/api/versions",
        data=bytes(body),
        method="POST",
        headers={"Content-Type": f"multipart/form-data; boundary={boundary}"},
    )
    try:
        with urllib.request.urlopen(req, timeout=60) as resp:
            return resp.status, json.loads(resp.read().decode("utf-8"))
    except urllib.error.HTTPError as exc:
        return exc.code, json.loads(exc.read().decode("utf-8"))


def wait_health(port: int, timeout: float = 25.0) -> None:
    deadline = time.time() + timeout
    last = None
    while time.time() < deadline:
        try:
            status, _ = http_get(f"http://127.0.0.1:{port}", "/healthz", timeout=2)
            if status == 200:
                return
        except Exception as exc:  # noqa: BLE001
            last = exc
        time.sleep(0.2)
    raise RuntimeError(f"HTTP 服务 {port} 未就绪：{last!r}")


class UvicornThread:
    def __init__(self, app, port: int):
        config = uvicorn.Config(app, host="127.0.0.1", port=port, log_level="error", lifespan="on")
        self.server = uvicorn.Server(config)
        self.thread = threading.Thread(target=self.server.run, name=f"uvicorn-{port}", daemon=True)

    def start(self) -> "UvicornThread":
        self.thread.start()
        wait_health(self.server.config.port)
        return self

    def stop(self) -> None:
        self.server.should_exit = True
        self.thread.join(timeout=20)
        if self.thread.is_alive():
            LOG(f"  [warn] uvicorn 线程 {self.server.config.port} 未在 20s 内退出")


def find_record(base: str, client_port: int, timeout: float = 15.0, expect_status: str | None = None):
    deadline = time.time() + timeout
    last = None
    while time.time() < deadline:
        try:
            _, data = http_get(base, "/api/transfers")
            for rec in data["transfers"]:
                if rec["client"]["port"] == client_port:
                    if expect_status is None or rec["status"] == expect_status:
                        return rec
                    last = rec
        except Exception as exc:  # noqa: BLE001
            last = exc
        time.sleep(0.1)
    raise AssertionError(f"找不到 client_port={client_port} 的记录"
                         f"（expect={expect_status}，last={last!r}）")


def start_client(*, tftp_port: int, name: str, result: dict, **kwargs) -> TftpClient:
    client = TftpClient(host="127.0.0.1", port=tftp_port, **kwargs)

    def target() -> None:
        try:
            result["data"] = client.download(name)
        except Exception as exc:  # noqa: BLE001
            result["error"] = repr(exc)

    thread = threading.Thread(target=target, name=f"tftp-client-{name}", daemon=True)
    result["thread"] = thread
    result["client"] = client
    thread.start()
    return client


def wait_client_port(client: TftpClient, timeout: float = 5.0) -> int:
    deadline = time.time() + timeout
    while client.local_port is None and time.time() < deadline:
        time.sleep(0.01)
    assert client.local_port is not None, "客户端未能绑定/发送 RRQ"
    return client.local_port


def pattern(seed: int, size: int) -> bytes:
    return bytes(((i * (seed + 7) + ((i >> 3) * seed)) & 0xFF) for i in range(size))


def main() -> int:
    report = Report()
    R = report.check
    tmp_root = Path(tempfile.mkdtemp(prefix="tftp-verify-"))
    LOG(f"[setup] 临时数据目录：{tmp_root}")

    # 主服务：短超时 + 充足重试，用于丢包/收尾/换版场景。
    http1 = free_port("tcp")
    tftp1 = free_port("udp")
    data1 = tmp_root / "data-main"
    settings1 = Settings(
        data_dir=str(data1), http_host="127.0.0.1", http_port=http1,
        tftp_host="127.0.0.1", tftp_port=tftp1,
        tftp_timeout=0.35, tftp_max_retries=10,
    )
    app1 = create_app(settings1)
    server1 = UvicornThread(app1, http1).start()
    base1 = f"http://127.0.0.1:{http1}"

    # 严格服务：1 次重发上限，用于“重试耗尽 -> failed”与故障隔离。
    http2 = free_port("tcp")
    tftp2 = free_port("udp")
    data2 = tmp_root / "data-strict"
    settings2 = Settings(
        data_dir=str(data2), http_host="127.0.0.1", http_port=http2,
        tftp_host="127.0.0.1", tftp_port=tftp2,
        tftp_timeout=0.25, tftp_max_retries=1,
    )
    app2 = create_app(settings2)
    server2 = UvicornThread(app2, http2).start()
    base2 = f"http://127.0.0.1:{http2}"

    OLD = pattern(11, 3000)          # 5*512 + 440（非整块）
    NEW = pattern(29, 2048)         # 恰好 4*512
    TAIL = pattern(47, 512)         # 恰好 1*512

    try:
        # ----------------------------------------------------------- S0
        LOG("\n[S0] 初始状态：无激活版本")
        _, active0 = http_get(base1, "/api/active")
        R(active0["active"] is None, "全新数据卷 /api/active 为 null")
        _, health = http_get(base1, "/healthz")
        R(health["status"] == "ok" and health["tftp"]["port"] == tftp1,
          "/healthz 正常且回报 TFTP 端口")

        # ----------------------------------------------------------- S1
        LOG("\n[S1] 上传三个版本并激活旧版")
        st, body = multipart_upload(base1, filename="old.bin", content=OLD, fields={
            "version_id": "ver-old", "tftp_name": "boot.bin",
            "note": "old 3000B", "activate": "true",
        })
        R(st == 201 and body["version"]["id"] == "ver-old" and body["activated"] is True,
          "上传旧版 ver-old 并立即激活 (201)", f"status={st} body={body}")

        st, body = multipart_upload(base1, filename="new.bin", content=NEW, fields={
            "version_id": "ver-new", "tftp_name": "boot.bin", "note": "new 2048B",
        })
        R(st == 201 and body["version"]["size"] == 2048 and body["activated"] is False,
          "上传新版 ver-new（不自动激活）", f"status={st} body={body}")

        st, body = multipart_upload(base1, filename="tail.bin", content=TAIL, fields={
            "version_id": "ver-tail", "tftp_name": "tail.bin",
        })
        R(st == 201, "上传恰好 512 字节的 ver-tail", f"status={st} body={body}")

        _, versions = http_get(base1, "/api/versions")
        ids = {v["id"] for v in versions["versions"]}
        R(ids == {"ver-old", "ver-new", "ver-tail"} and versions["active_version_id"] == "ver-old",
          "版本列表完整且 active=ver-old", f"ids={ids}")

        # 重复 version_id -> 409
        st, body = multipart_upload(base1, filename="x.bin", content=b"x", fields={
            "version_id": "ver-old", "tftp_name": "boot.bin",
        })
        R(st == 409, "重复 version_id 返回 409", f"status={st}")

        # ----------------------------------------------------------- S2
        LOG("\n[S2] 换版瞬间：两笔在途传输钉住旧版，期间丢 ACK")
        got_block1 = threading.Event()

        def on_c1_block(block: int, payload: bytes, duplicate: bool) -> None:
            if block == 1 and not duplicate:
                got_block1.set()

        box1: dict = {}
        c1 = start_client(
            tftp_port=tftp1, name="boot.bin", result=box1, deadline=25.0, linger=2.0,
            ack_filter=lambda b, a, d: (b == 1 and a == 1) or (b == 6 and a == 1),
            on_block=on_c1_block,
        )
        box2: dict = {}
        c2 = start_client(
            tftp_port=tftp1, name="boot.bin", result=box2, deadline=25.0, linger=0.5,
            ack_filter=lambda b, a, d: b == 3 and a == 1,
        )
        p1 = wait_client_port(c1)
        p2 = wait_client_port(c2)
        rec1_seen = find_record(base1, p1, expect_status=None)
        rec2_seen = find_record(base1, p2, expect_status=None)
        R(rec1_seen["version_id"] == "ver-old", "C1 在换版前建立并钉住 ver-old",
          f"version={rec1_seen['version_id']}")
        R(rec2_seen["version_id"] == "ver-old", "C2（其他终端）同样钉住 ver-old",
          f"version={rec2_seen['version_id']}")

        R(got_block1.wait(timeout=8), "C1 已收到旧版第 1 块（换版发生在传输途中）")

        switch_status, switch_body = http_post_json(base1, "/api/versions/ver-new/activate")
        R(switch_status == 200 and switch_body["active"]["id"] == "ver-new",
          "传输在途时切换 active -> ver-new", f"status={switch_status}")
        _, active_after = http_get(base1, "/api/active")
        R(active_after["active"]["id"] == "ver-new", "/api/active 立即反映新版")

        box1["thread"].join(timeout=30)
        box2["thread"].join(timeout=30)
        R(not box1["thread"].is_alive() and "error" not in box1,
          "C1（丢 2 个 ACK）线程正常结束", f"box1={box1.get('error')}")
        R(not box2["thread"].is_alive() and "error" not in box2,
          "C2（丢 1 个 ACK 的并发终端）线程正常结束", f"box2={box2.get('error')}")
        R(box1.get("data") == OLD, "C1 收到的内容与旧版 3000B 完全一致（版本钉扎）",
          f"len={len(box1.get('data', b''))}")
        R(box2.get("data") == OLD, "C2 收到的内容也是旧版（并发隔离）",
          f"len={len(box2.get('data', b''))}")

        r1 = find_record(base1, p1, expect_status="completed")
        R(r1["version_id"] == "ver-old" and r1["status"] == "completed",
          "C1 记录 completed 且仍归属 ver-old", json.dumps(r1, ensure_ascii=False))
        R(r1["retransmissions"] == 2,
          "C1 重发次数恰为 2（块1、块6 首个 ACK 丢失各触发一次）",
          f"retrans={r1['retransmissions']} packets={r1['data_packets_sent']}")
        R(r1["data_packets_sent"] == 8,
          "C1 DATA 发送总数=6 块 + 2 次重发=8（严格停等、无多余推进）",
          f"packets={r1['data_packets_sent']}")
        R(r1["acknowledged_bytes"] == 3000, "C1 acknowledged_bytes=3000",
          f"acked={r1['acknowledged_bytes']} acked_block={r1['acked_block']}")
        R(r1["bytes_read_from_file"] == 3000, "C1 bytes_read_from_file=3000（重发走缓存不重复读）",
          f"read={r1['bytes_read_from_file']}")
        R(r1["acked_block"] == 6, "C1 最终确认块号=6（短块）", f"acked_block={r1['acked_block']}")

        r2 = find_record(base1, p2, expect_status="completed")
        R(r2["version_id"] == "ver-old" and r2["retransmissions"] == 1
          and r2["data_packets_sent"] == 7,
          "C2 并发传输 completed、重发 1 次、发送 7 个 DATA",
          json.dumps({k: r2[k] for k in ("status", "retransmissions", "data_packets_sent", "version_id")}, ensure_ascii=False))
        R(r2["acknowledged_bytes"] == 3000 and r2["bytes_read_from_file"] == 3000,
          "C2 已确认字节/读文件字节均为 3000")

        # ----------------------------------------------------------- S3
        LOG("\n[S3] 换版后新下载走新版；2048B 整块文件的空尾块 ACK 丢失一次")
        box3: dict = {}
        c3 = start_client(
            tftp_port=tftp1, name="boot.bin", result=box3, deadline=25.0, linger=2.0,
            ack_filter=lambda b, a, d: b == 5 and a == 1,  # 块5 是 0 字节空尾块
        )
        p3 = wait_client_port(c3)
        box3["thread"].join(timeout=30)
        R("error" not in box3 and box3.get("data") == NEW,
          "C3 新下载收到 ver-new 的 2048B 内容", f"error={box3.get('error')} len={len(box3.get('data', b''))}")
        r3 = find_record(base1, p3, expect_status="completed")
        R(r3["version_id"] == "ver-new", "C3 归属新激活版本 ver-new（新下载走新版）",
          f"version={r3['version_id']}")
        R(r3["acked_block"] == 5, "C3 确认到块 5（=4 个满块 + 1 个空尾块）",
          f"acked_block={r3['acked_block']}")
        R(r3["acknowledged_bytes"] == 2048, "C3 acknowledged_bytes=2048（空尾块不增字节）",
          f"acked={r3['acknowledged_bytes']}")
        R(r3["bytes_read_from_file"] == 2048, "C3 bytes_read_from_file=2048",
          f"read={r3['bytes_read_from_file']}")
        R(r3["retransmissions"] == 1 and r3["data_packets_sent"] == 6,
          "C3 空尾块 ACK 丢失触发 1 次重发（共 6 个 DATA：4 满+1 空+1 重发）",
          f"retrans={r3['retransmissions']} packets={r3['data_packets_sent']}")
        empty_seen = any(b == 5 and n == 0 and not dup for b, n, dup in c3.received_blocks)
        R(empty_seen, "客户端确实收到了块 5 的 0 字节空尾块")

        # 无丢包的整块文件下载：空尾块 ACK 后正常完成，0 重发。
        c5 = TftpClient(host="127.0.0.1", port=tftp1, deadline=15.0, linger=0.3)
        data5 = c5.download("boot.bin")
        p5 = c5.local_port
        r5 = find_record(base1, p5, expect_status="completed")
        R(data5 == NEW and r5["retransmissions"] == 0 and r5["acked_block"] == 5
          and r5["status"] == "completed",
          "C5 无丢包下载 2048B：空尾块 ACK 后 completed，重发 0",
          json.dumps({k: r5[k] for k in ("status", "retransmissions", "acked_block")}, ensure_ascii=False))
        R(any(b == 5 and n == 0 for b, n, _ in c5.received_blocks),
          "C5 也收到了 0 字节空尾块")

        # ----------------------------------------------------------- S4
        LOG("\n[S4] 恰好 512 字节文件：单满块 + 空尾块，丢空尾 ACK")
        st, _ = http_post_json(base1, "/api/versions/ver-tail/activate")
        R(st == 200, "切换 active -> ver-tail")
        box4: dict = {}
        c4 = start_client(
            tftp_port=tftp1, name="tail.bin", result=box4, deadline=25.0, linger=2.0,
            ack_filter=lambda b, a, d: b == 2 and a == 1,  # 块2 是空尾块
        )
        p4 = wait_client_port(c4)
        box4["thread"].join(timeout=30)
        R("error" not in box4 and box4.get("data") == TAIL and len(box4.get("data", b"")) == 512,
          "C4 收到恰好 512B 内容", f"error={box4.get('error')}")
        r4 = find_record(base1, p4, expect_status="completed")
        R(r4["version_id"] == "ver-tail" and r4["acked_block"] == 2
          and r4["acknowledged_bytes"] == 512 and r4["bytes_read_from_file"] == 512,
          "C4 统计正确：确认块2（空尾）、已确认/已读=512",
          json.dumps({k: r4[k] for k in ("version_id", "acked_block", "acknowledged_bytes", "bytes_read_from_file")}, ensure_ascii=False))
        R(r4["retransmissions"] == 1 and r4["data_packets_sent"] == 3,
          "C4 空尾块重发 1 次（块1满 + 块2空 + 块2重发 = 3 DATA）",
          f"retrans={r4['retransmissions']} packets={r4['data_packets_sent']}")
        R(any(b == 2 and n == 0 and not dup for b, n, dup in c4.received_blocks),
          "C4 收到块 2 的 0 字节空尾块")

        # 文件名不匹配 -> TFTP ERROR（由客户端抛出 TftpError）
        c_bad = TftpClient(host="127.0.0.1", port=tftp1, deadline=5.0)
        bad_error = None
        try:
            c_bad.download("does-not-exist.bin")
        except Exception as exc:  # noqa: BLE001
            bad_error = repr(exc)
        R(bad_error is not None and "ERROR code=1" in bad_error,
          "RRQ 文件名与激活版本不匹配时收到 TFTP ERROR code=1", f"err={bad_error}")

        # ----------------------------------------------------------- S5
        LOG("\n[S5] 严格服务：ACK 全部缺失 -> 重试用尽 failed；其他终端照常")
        st, body = multipart_upload(base2, filename="old.bin", content=OLD, fields={
            "version_id": "ver-old-s", "tftp_name": "boot.bin", "activate": "true",
        })
        R(st == 201, "严格服务上传并激活旧版", f"status={st}")

        raw = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        raw.bind(("127.0.0.1", 0))
        raw.sendto(build_rrq("boot.bin"), ("127.0.0.1", tftp2))
        raw_port = raw.getsockname()[1]
        try:
            r6 = find_record(base2, raw_port, timeout=10, expect_status="failed")
            R(r6["status"] == "failed" and r6["version_id"] == "ver-old-s",
              "从不回 ACK 的传输在重试用尽后记为 failed",
              json.dumps({k: r6.get(k) for k in ("status", "error", "retransmissions", "awaited_block")}, ensure_ascii=False))
            R(r6["retransmissions"] == 1 and r6["awaited_block"] == 1,
              "严格配置(max_retries=1)下恰好重发 1 次块1 后失败",
              f"retrans={r6['retransmissions']} awaited={r6['awaited_block']}")
            R(bool(r6["error"]) and ("ACK" in r6["error"] or "确认" in r6["error"]),
              "失败原因记录了等待 ACK 超时/重试耗尽", f"error={r6['error']}")
        finally:
            raw.close()

        _, failed_list = http_get(base2, "/api/transfers?status=failed")
        R(any(t["id"] == r6["id"] for t in failed_list["transfers"]),
          "GET /api/transfers?status=failed 能查到失败笔")
        try:
            http_get(base2, f"/api/transfers/{r6['id']}")
            detail_ok = True
        except Exception:  # noqa: BLE001
            detail_ok = False
        R(detail_ok, "GET /api/transfers/{id} 返回失败笔详情")
        try:
            http_get(base1, "/api/transfers/tf-does-not-exist")
            not_found = False
        except urllib.error.HTTPError as exc:
            not_found = exc.code == 404
        R(not_found, "查询不存在的传输 ID 返回 404")

        c7 = TftpClient(host="127.0.0.1", port=tftp2, deadline=15.0, linger=0.3)
        data7 = c7.download("boot.bin")
        r7 = find_record(base2, c7.local_port, expect_status="completed")
        R(data7 == OLD and r7["status"] == "completed" and r7["retransmissions"] == 0,
          "同一严格服务上的另一终端正常下载成功（失败隔离）",
          json.dumps({k: r7[k] for k in ("status", "retransmissions")}, ensure_ascii=False))

        # ----------------------------------------------------------- S6
        LOG("\n[S6] 16 MiB 上传边界")
        too_big = b"Q" * (16 * 1024 * 1024)
        st, body = multipart_upload(base1, filename="toobig.bin", content=too_big, fields={
            "version_id": "ver-toobig", "tftp_name": "toobig.bin",
        })
        R(st == 413 and "16 MiB" in json.dumps(body, ensure_ascii=False),
          "恰好 16 MiB 的上传被拒绝 413（必须严格小于）", f"status={st} detail={body.get('detail')}")
        R(not (data1 / "versions" / "ver-toobig").exists(),
          "被拒上传的半成品目录已清理")

        max_ok = b"Z" * (16 * 1024 * 1024 - 1)
        st, body = multipart_upload(base1, filename="max.bin", content=max_ok, fields={
            "version_id": "ver-maxok", "tftp_name": "max.bin",
        })
        R(st == 201 and body["version"]["size"] == 16 * 1024 * 1024 - 1,
          "16 MiB-1 字节上传成功", f"status={st} size={body.get('version', {}).get('size')}")

        # ----------------------------------------------------------- S7
        LOG("\n[S7] 查询接口一致性")
        _, all_transfers = http_get(base1, "/api/transfers")
        _, rec_detail = http_get(base1, f"/api/transfers/{r1['id']}")
        R(rec_detail["id"] == r1["id"] and rec_detail["acknowledged_bytes"] == 3000,
          "单笔详情与列表记录一致")
        R(all_transfers["counts"]["completed"] >= 5 and all_transfers["counts"]["failed"] == 0,
          "主服务传输计数：至少 5 笔完成、0 笔失败", f"counts={all_transfers['counts']}")
        _, active_final = http_get(base1, "/api/active")
        R(active_final["active"]["id"] == "ver-tail", "主服务最终 active=ver-tail")

        # ----------------------------------------------------------- S8
        LOG("\n[S8] 数据卷持久化：重启服务进程后版本/指针仍在，TFTP 可用")
        server1.stop()
        app1b = create_app(settings1)
        server1b = UvicornThread(app1b, http1).start()
        try:
            _, versions_after = http_get(base1, "/api/versions")
            ids_after = {v["id"] for v in versions_after["versions"]}
            R({"ver-old", "ver-new", "ver-tail", "ver-maxok"} <= ids_after,
              "重启后所有版本元数据与文件仍在本地卷", f"ids={ids_after}")
            _, active_after_restart = http_get(base1, "/api/active")
            R(active_after_restart["active"]["id"] == "ver-tail",
              "重启后 active 指针恢复为 ver-tail")
            c8 = TftpClient(host="127.0.0.1", port=tftp1, deadline=15.0, linger=0.3)
            data8 = c8.download("tail.bin")
            R(data8 == TAIL, "重启后 TFTP 仍能按钉扎/激活规则下载 512B 文件")

            # ------------------------------------------------------- S9
            LOG("\n[S9] 0 字节文件：唯一的空 DATA 块也要等 ACK 才完成")
            st, body = multipart_upload(base1, filename="empty.bin", content=b"", fields={
                "version_id": "ver-empty", "tftp_name": "empty.bin", "activate": "true",
            })
            R(st == 201 and body["version"]["size"] == 0, "0 字节版本上传成功",
              f"status={st} body={body}")
            c9 = TftpClient(host="127.0.0.1", port=tftp1, deadline=10.0, linger=0.3)
            data9 = c9.download("empty.bin")
            p9 = c9.local_port
            r9 = find_record(base1, p9, expect_status="completed")
            R(data9 == b"" and r9["acked_block"] == 1 and r9["acknowledged_bytes"] == 0
              and r9["bytes_read_from_file"] == 0 and r9["retransmissions"] == 0,
              "0 字节传输 completed：块1 为空 DATA，其 ACK 后完成，统计全 0",
              json.dumps({k: r9[k] for k in ("status", "acked_block", "acknowledged_bytes",
                                             "bytes_read_from_file", "retransmissions")}, ensure_ascii=False))
            R(any(b == 1 and n == 0 for b, n, _ in c9.received_blocks),
              "客户端收到 0 字节 DATA 块 1")
        finally:
            server1b.stop()

    finally:
        LOG("\n[teardown] 停止测试服务")
        server1.stop()
        server2.stop()

    LOG("\n" + "=" * 64)
    LOG(f"核对完成：{report.passed} 项通过，{len(report.failed)} 项失败")
    if report.failed:
        LOG("失败项：" + "; ".join(report.failed))
        return 1
    LOG("全部关键行为核对通过 ✅")
    return 0


if __name__ == "__main__":
    os.chdir(ROOT)
    raise SystemExit(main())
