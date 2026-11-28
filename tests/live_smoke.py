"""真实 HTTP 冒烟：上传 -> 暂扣 -> 补做 -> 放行 -> 下载校验。仅用于手动验证。"""
import gzip
import json
import os
import sys
import time
import urllib.request
import uuid

BASE = "http://127.0.0.1:8000"
CHUNK = 64 * 1024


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
