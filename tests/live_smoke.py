"""真实 HTTP 冒烟：上传 -> 暂扣 -> 补做 -> 放行 -> 下载校验 -> 边拼边读/坏段隔离。

运行前先启动服务（默认 DATA_DIR=./data）：
    DATA_DIR=/tmp/arch-live-data python -m app.web
然后：
    python -I tests/live_smoke.py
"""
import gzip
import json
import os
import sys
import time
import urllib.request
import uuid

BASE = "http://127.0.0.1:8000"
CHUNK = 64 * 1024
DATA_DIR = os.environ.get("DATA_DIR", os.path.join(os.getcwd(), "data"))


def http(method, path, data=None, headers=None):
    req = urllib.request.Request(BASE + path, data=data, method=method,
                                 headers=headers or {})
    try:
        with urllib.request.urlopen(req) as r:
            body = r.read()
            return r.status, body
    except urllib.error.HTTPError as e:
        return e.code, e.read()


def multipart(path, field, filename, slow=None):
    boundary = "----b" + uuid.uuid4().hex
    with open(path, "rb") as f:
        content = f.read()
    lines = [f"--{boundary}\r\n".encode(),
             f'Content-Disposition: form-data; name="{field}"; filename="{filename}"\r\n'.encode(),
             b"Content-Type: application/octet-stream\r\n\r\n", content, b"\r\n"]
    if slow is not None:
        lines += [f"--{boundary}\r\n".encode(),
                  b'Content-Disposition: form-data; name="slow"\r\n\r\n',
                  slow.encode(), b"\r\n"]
    lines.append(f"--{boundary}--\r\n".encode())
    return b"".join(lines), {"Content-Type": f"multipart/form-data; boundary={boundary}"}


def main():
    # 4 个完整 64 KiB 段 + 1 个 777 字节末段，共 5 段。
    block = b"live-smoke-0123456789-"  # 22 字节
    payload = (block * ((CHUNK * 4) // len(block) + 1))[:CHUNK * 4]
    payload += (b"tail-block-" * 100)[:777]
    assert len(payload) == CHUNK * 4 + 777
    src = "/tmp/arch-live-input.log"
    with open(src, "wb") as f:
        f.write(payload)

    body, headers = multipart(src, "logfile", "service.log", slow="0:4")
    # urllib 自动跟随 302，返回作业页 HTML；作业号从列表页取最新一条。
    code, _ = http("POST", "/jobs", body, headers)
    assert code == 200, code
    job = _latest_id()
    print("job:", job)

    def status():
        return json.loads(http("GET", f"/api/jobs/{job}")[1])

    # 等段 0 进入 RUNNING 后立刻暂扣。
    assert _wait(lambda: status()["chunks"][0]["state"] == "RUNNING"), "chunk0 running"
    code, _ = http("POST", f"/api/jobs/{job}/chunks/0/hold")
    assert code == 200, ("hold", code)
    print("hold chunk0 OK")

    assert _wait(lambda: any(h["idx"] == 0 and h["arrived"]
                             for h in status()["held"])), "report parked"
    st = status()
    print("held record:", [h for h in st["held"] if h["idx"] == 0])
    assert st["chunks"][0]["state"] == "RUNNING"

    code, _ = http("POST", f"/api/jobs/{job}/chunks/0/redo")
    assert code == 200, ("redo", code)
    print("redo chunk0 OK")
    assert _wait(lambda: status()["status"] == "DONE", timeout=20), "job done"
    st = status()
    workers = sorted({c["last_worker"] for c in st["chunks"]})
    chunk0 = next(c for c in st["chunks"] if c["idx"] == 0)
    held0 = next(h for h in st["held"] if h["idx"] == 0)
    print("workers used:", workers, "| chunk0 final worker:", chunk0["last_worker"],
          "| held (stale) worker:", held0["worker"])
    assert workers == [0, 1], workers
    assert chunk0["last_worker"] != held0["worker"], "redo ran on the other executor"
    assert st["progress"] == 1.0

    code, rel = http("POST", f"/api/jobs/{job}/chunks/0/release")
    relj = json.loads(rel)
    print("release result:", relj)
    assert code == 200 and relj["applied"] is False

    # 完成前下载门控已过；现在下载并校验。
    code, archive = http("GET", f"/jobs/{job}/download")
    assert code == 200, code
    out = "/tmp/arch-live-archive.gz"
    with open(out, "wb") as f:
        f.write(archive)
    assert gzip.decompress(archive) == payload, "byte-identical"
    print(f"download OK: {len(archive)} bytes gzip, decompressed matches original "
          f"({len(payload)} bytes)")

    # gzip 成员数（5 段）。
    import zlib
    n, unused = 0, archive
    while unused:
        d = zlib.decompressobj(31)
        d.decompress(unused)
        unused = d.unused_data
        n += 1
    print("gzip members:", n)
    assert n == 5
    print("LIVE SMOKE PART 1 PASS")

    extract_smoke()


def line_bytes(n):
    head = f"L{n:08d}:".encode()
    return head + b"." * (128 - len(head) - 1) + b"\n"


def extract_smoke():
    """边拼边读 + 坏段隔离（针对真实 HTTP 服务）。"""
    print("\n--- extract smoke ---")
    tail = b"TAIL-LINE-NO-LF"
    payload = b"".join(line_bytes(i) for i in range(1, 4 * 512 + 1)) + tail
    src = "/tmp/arch-live-lines.log"
    with open(src, "wb") as f:
        f.write(payload)

    # 末段（段 4）压慢 3 秒，留出“拼接中”窗口。
    body, headers = multipart(src, "logfile", "lines.log", slow="4:3")
    code, _ = http("POST", "/jobs", body, headers)
    assert code == 200, code
    job = _latest_id()
    print("extract job:", job)

    def status():
        return json.loads(http("GET", f"/api/jobs/{job}")[1])

    # 拼接中：可读行数推进到 2048（末段未好，未带 LF 的末行不开放）。
    assert _wait(lambda: status()["readable_lines"] == 2048), "readable 2048"
    assert status()["status"] == "RUNNING", "still assembling"
    print("readable_lines while RUNNING:", status()["readable_lines"])

    # 边拼边读：下载第 100..200 行，逐字节核对。
    code, body = http("GET", f"/jobs/{job}/extract?start=100&end=200")
    assert code == 200, (code, body[:200])
    expect = b"".join(line_bytes(i) for i in range(100, 201))
    assert body == expect, "extracted bytes mismatch"
    print(f"extract 100..200 while RUNNING OK ({len(body)} bytes)")

    # 越界：409 并提示当时可读行数。
    code, body = http("GET", f"/jobs/{job}/extract?start=2048&end=2049")
    j = json.loads(body)
    assert code == 409 and j["ok"] is False and j["readable"] == 2048, (code, j)
    print("out-of-range rejected while RUNNING:", j["reason"])

    # 提取期间后续成员照常拼接：作业完成，末行开放。
    assert _wait(lambda: status()["status"] == "DONE", timeout=20), "job done"
    assert status()["readable_lines"] == 2049
    code, body = http("GET", f"/jobs/{job}/extract?start=2049&end=2049")
    assert code == 200 and body == tail, (code, body)
    print("unterminated tail line readable after DONE:", body)

    # 坏段隔离：直接损坏 archive.gz 的段 1 成员（保持长度不变）。
    archive = os.path.join(DATA_DIR, job, "archive.gz")
    index = os.path.join(DATA_DIR, job, "archive.index")
    if not (os.path.exists(archive) and os.path.exists(index)):
        print("SKIP corrupt-member smoke: 服务端数据目录不可达（", archive, "）")
        print("LIVE SMOKE PASS")
        return
    entries = [tuple(map(int, ln.split())) for ln in open(index)]
    with open(archive, "rb") as f:
        good = f.read()
    off, length, _, _ = entries[1]
    bad = bytearray(good)
    bad[off + 10 + (length - 18) // 2] ^= 0xFF
    with open(archive, "wb") as f:
        f.write(bad)
    try:
        code, body = http("GET", f"/jobs/{job}/extract?start=513&end=1024")
        j = json.loads(body)
        assert code == 422 and j.get("member") == 1, (code, j)
        print("corrupt member reported:", j["reason"])
        code, body = http("GET", f"/jobs/{job}/extract?start=1025&end=1536")
        assert code == 200 and body == b"".join(
            line_bytes(i) for i in range(1025, 1537)), (code, body[:120])
        print("intact range after corrupt member still extracts OK")
    finally:
        with open(archive, "wb") as f:
            f.write(good)
    code, body = http("GET", f"/jobs/{job}/extract?start=513&end=1024")
    assert code == 200, code
    print("archive restored, range extracts again")
    print("LIVE SMOKE PASS")


def _latest_id():
    import re
    html = http("GET", "/")[1].decode()
    ids = re.findall(r"/jobs/([0-9a-f]{12})", html)
    return ids[0]


def _wait(pred, timeout=15.0):
    end = time.time() + timeout
    while time.time() < end:
        if pred():
            return True
        time.sleep(0.1)
    return False


if __name__ == "__main__":
    main()
