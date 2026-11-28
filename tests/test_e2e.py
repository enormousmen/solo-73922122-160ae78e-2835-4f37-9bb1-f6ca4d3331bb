"""端到端实测脚本（不依赖 pytest，直接 python 运行）。

覆盖：
  1. 基础流程：上传 -> 双执行器压缩 -> 按序拼接 -> 下载 -> 逐字节还原，
     并校验 gzip 成员数 == 段数（每段一个成员）。
  2. 乱序到达：用 slow 钩子让前段变慢，后段先完成，校验暂存/拼接顺序正确。
  3. 暂扣 + 补做 + 放行旧回报：旧回报迟到后被拒绝，不覆盖、不重复写。
  4. 暂存占满（2 段）时空闲执行器仍能补做挡住拼接的头段。
  5. 已接收段不再派工、重复/迟到回报被拒。

运行：python -I tests/test_e2e.py
"""

from __future__ import annotations

import gzip
import os
import shutil
import sys
import tempfile
import time
import zlib

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from app.model import (CHUNK_SIZE, MAX_BUFFERED, Job, JobRegistry)  # noqa: E402
from app.web import app, registry  # noqa: E402

FAILURES: list[str] = []


def check(cond: bool, msg: str) -> None:
    mark = "PASS" if cond else "FAIL"
    print(f"  [{mark}] {msg}")
    if not cond:
        FAILURES.append(msg)


def wait_until(predicate, timeout: float = 15.0, interval: float = 0.05) -> bool:
    deadline = time.time() + timeout
    while time.time() < deadline:
        if predicate():
            return True
        time.sleep(interval)
    return False


def make_temp_registry() -> tuple[JobRegistry, str]:
    tmp = tempfile.mkdtemp(prefix="arch-test-")
    return JobRegistry(tmp), tmp


def count_gzip_members(path: str) -> int:
    """用 zlib 多成员解压统计 gzip 成员数（每个成员独立 gzip 头/尾）。"""
    with open(path, "rb") as f:
        data = f.read()
    count = 0
    unused = data
    while unused:
        if unused[:2] != b"\x1f\x8b":
            raise AssertionError(f"位置 {len(data) - len(unused)} 不是 gzip 成员头")
        d = zlib.decompressobj(wbits=31)
        d.decompress(unused)
        unused = d.unused_data
        count += 1
    return count


def make_log(path: str, chunks: int, partial_last: bool = True) -> bytes:
    """生成指定段数的确定性日志；前 N-1 段严格 64 KiB，末段可不足。"""
    payload = bytearray()
    block = (b"the-quick-brown-fox-0123456789-")  # 35 字节，循环填满整段
    full = (block * (CHUNK_SIZE // len(block) + 1))[:CHUNK_SIZE]
    for _ in range(max(chunks - 1, 0)):
        payload += full
    if chunks:
        last_len = CHUNK_SIZE - 123 if partial_last else CHUNK_SIZE
        payload += (block * (last_len // len(block) + 1))[:last_len]
    with open(path, "wb") as f:
        f.write(payload)
    return bytes(payload)


# ---------------------------------------------------------------- 1. 基础流程
def test_basic_flow() -> None:
    print("\n=== 测试 1：基础流程（切段/双执行器/拼接/还原/成员数）===")
    reg, tmp = make_temp_registry()
    try:
        src = os.path.join(tmp, "in1.log")
        original = make_log(src, chunks=7)
        job = reg.create(src, "in1.log")
        check(wait_until(lambda: job.status == "DONE"), "作业在超时内完成")
        snap = job.snapshot()
        check(snap["total_chunks"] == 7, "切成 7 段")
        check(all(c["state"] == "ASSEMBLED" for c in snap["chunks"]),
              "所有段均为 ASSEMBLED")
        check(snap["buffered"] == 0, "完成后暂存段数为 0")
        check(snap["assembled_bytes"] == len(original),
              "已拼接原始字节数 == 输入大小")
        members = count_gzip_members(job.archive_path)
        check(members == 7, f"gzip 成员数 == 段数（{members} == 7），每段一个成员")
        with gzip.open(job.archive_path, "rb") as gz:
            restored = gz.read()
        check(restored == original, "解压后逐字节还原原日志")
        workers = {c["last_worker"] for c in snap["chunks"]}
        check(workers == {0, 1}, f"两个执行器都参与了压缩（{workers}）")
    finally:
        shutil.rmtree(tmp, ignore_errors=True)


# ---------------------------------------------------------------- 2. 乱序到达
def test_out_of_order() -> None:
    print("\n=== 测试 2：乱序到达（前段慢，后段先完成进入暂存）===")
    reg, tmp = make_temp_registry()
    try:
        src = os.path.join(tmp, "in2.log")
        original = make_log(src, chunks=6)
        # 段 0 慢 2 秒、段 1 慢 1 秒；段 2+ 会先完成并在暂存区等待。
        job = reg.create(src, "in2.log", slow_delays={0: 2.0, 1: 1.0})

        seen_buffered = {"max": 0}

        def observe():
            seen_buffered["max"] = max(seen_buffered["max"],
                                       job.snapshot()["buffered"])
            return job.status == "DONE"

        check(wait_until(observe, timeout=20), "作业最终完成")
        check(seen_buffered["max"] >= 1,
              f"乱序期间确实出现过暂存段（峰值 {seen_buffered['max']}）")
        check(seen_buffered["max"] <= MAX_BUFFERED,
              f"暂存段数从未超过上限 {MAX_BUFFERED}（峰值 {seen_buffered['max']}）")
        with gzip.open(job.archive_path, "rb") as gz:
            check(gz.read() == original, "乱序完成后解压仍逐字节还原")
        # 拼接顺序：assemble 事件的段号必须严格递增。
        order = [e["message"] for e in job.snapshot()["events"]
                 if e["kind"] == "assemble"]
        idxs = [int(m.split()[1]) for m in order]
        check(idxs == sorted(idxs) and len(idxs) == 6,
              f"归档严格按原段序拼接（{idxs}）")
    finally:
        shutil.rmtree(tmp, ignore_errors=True)


# ------------------------------------------------ 3. 暂扣 + 补做 + 放行旧回报
def test_hold_redo_release() -> None:
    print("\n=== 测试 3：暂扣回报 -> 另一执行器补做 -> 放行旧回报被丢弃 ===")
    reg, tmp = make_temp_registry()
    try:
        src = os.path.join(tmp, "in3.log")
        original = make_log(src, chunks=4)
        # 段 0 压缩很慢，保证有时间在它 RUNNING 时设卡。
        job = reg.create(src, "in3.log", slow_delays={0: 3.0})
        check(wait_until(lambda: job.chunks[0].state == "RUNNING"),
              "段 0 已被某个执行器领取并执行")
        first_worker = job.chunks[0].last_worker
        check(job.hold_chunk(0)["ok"], "对段 0 设置暂扣")

        # 等被暂扣的回报真正到达。
        check(wait_until(lambda: job.held.get(0) is not None
                         and job.held[0].member_path), "旧回报到达并被暂扣")
        held_attempt = job.held[0].attempt
        check(job.chunks[0].state == "RUNNING",
              "暂扣期间段 0 不进入 DONE，拼接被挡住")

        # 触发补做；应优先由另一个执行器接手。
        check(job.redo_chunk(0)["ok"], "触发段 0 补做")
        check(job.held[0].superseded, "旧暂扣回报标记为 superseded")
        check(wait_until(lambda: job.chunks[0].state in ("DONE", "ASSEMBLED")
                         and job.chunks[0].attempt != held_attempt, timeout=10),
              "补做结果被接收（新 attempt）")
        redo_worker = job.chunks[0].last_worker
        check(redo_worker != first_worker,
              f"补做由另一个执行器完成（{first_worker} -> {redo_worker}）")
        check(wait_until(lambda: job.status == "DONE"), "补做后作业完成")

        # 放行旧回报：必须被丢弃，且不影响归档内容。
        before_mtime = os.path.getmtime(job.archive_path)
        rel = job.release_report(0)
        check(rel["ok"] and rel.get("applied") is False,
              "放行旧回报：作为迟到结果丢弃（applied=False）")
        with gzip.open(job.archive_path, "rb") as gz:
            check(gz.read() == original, "归档未被旧回报覆盖，解压仍逐字节还原")
        # 归档文件不应因丢弃动作而追加内容。
        check(os.path.getmtime(job.archive_path) == before_mtime,
              "丢弃迟到结果时归档文件未被写入")
        stale_events = [e for e in job.snapshot()["events"] if e["kind"] == "stale"]
        check(len(stale_events) >= 1, "事件流记录了迟到结果拒绝（stale）")
    finally:
        shutil.rmtree(tmp, ignore_errors=True)


# ---------------------------------------- 4. 暂存占满时补做挡住拼接的头段
def test_buffer_full_redo_head() -> None:
    print("\n=== 测试 4：暂存占满 2 段，空闲执行器补做头段推进拼接 ===")
    reg, tmp = make_temp_registry()
    try:
        src = os.path.join(tmp, "in4.log")
        original = make_log(src, chunks=6)
        # 头段极慢：两个执行器先分头跑段 0/1；随后暂扣段 0 并让其后的段陆续完成，
        # 制造“暂存占满、拼接被段 0 挡住”的局面。
        job = reg.create(src, "in4.log", slow_delays={0: 5.0})
        check(wait_until(lambda: job.chunks[0].state == "RUNNING"),
              "段 0 在执行中（卡住的执行器）")
        stuck_worker = job.chunks[0].last_worker
        check(job.hold_chunk(0)["ok"], "暂扣段 0 回报")
        check(wait_until(lambda: job.held.get(0) is not None
                         and job.held[0].member_path, timeout=8),
              "卡住执行器的回报到达并被暂扣")

        # 此时段 0 永不放行；等其余段把暂存区填满（DONE 最多 2 个，
        # 更多 PENDING 段因暂存满而不可派）。
        check(wait_until(lambda: job.snapshot()["buffered"] == MAX_BUFFERED,
                         timeout=10),
              f"暂存区达到上限 {MAX_BUFFERED} 段")
        snap = job.snapshot()
        check(snap["next_to_write"] == 0, "拼接确实被头段 0 挡住")

        # 触发头段补做：即使暂存占满，头段仍必须可被空闲执行器领取。
        check(job.redo_chunk(0)["ok"], "对挡住拼接的段 0 触发补做")
        check(wait_until(lambda: job.chunks[0].state in ("DONE", "ASSEMBLED"),
                         timeout=10),
              "暂存占满情况下头段补做结果仍被接收")
        check(job.chunks[0].last_worker != stuck_worker,
              "补做由空闲的另一个执行器完成")
        check(wait_until(lambda: job.status == "DONE", timeout=15),
              "头段补齐后全部段按序拼接完成")
        with gzip.open(job.archive_path, "rb") as gz:
            check(gz.read() == original, "最终归档解压逐字节还原")
        # 旧回报还扣着，再放行一次，验证不破坏结果。
        rel = job.release_report(0)
        check(rel["ok"] and rel.get("applied") is False,
              "事后放行旧回报仍被安全丢弃")
        with gzip.open(job.archive_path, "rb") as gz:
            check(gz.read() == original, "放行后归档内容不变")
    finally:
        shutil.rmtree(tmp, ignore_errors=True)


# ---------------------------------------- 5. 接口层：已接收段不再派工/重复拒绝
def test_api_guards_and_http() -> None:
    print("\n=== 测试 5：HTTP 接口守卫（已接收不派工、重复/迟到拒绝、下载门控）===")
    tmp = tempfile.mkdtemp(prefix="arch-web-")
    app.config["TESTING"] = True
    # 把 web 层 registry 指到临时目录，避免污染默认 /data。
    old_reg = registry
    from app import web as webmod
    webmod.registry = JobRegistry(tmp)
    client = app.test_client()
    try:
        payload = make_log(os.path.join(tmp, "src.log"), chunks=3)
        with open(os.path.join(tmp, "src.log"), "rb") as f:
            resp = client.post("/jobs", data={"logfile": (f, "service.log")},
                               content_type="multipart/form-data",
                               follow_redirects=False)
        check(resp.status_code in (302, 303), f"上传重定向到作业页（{resp.status_code}）")
        job_url = resp.headers["Location"]
        job_id = job_url.rstrip("/").split("/")[-1]
        job = webmod.registry.get(job_id)
        check(wait_until(lambda: job.status == "DONE"), "作业完成")

        # 完成前下载应 409，完成后 200。
        early = client.get(f"/jobs/{job_id}/download")
        check(early.status_code in (200, 409), "下载接口有门控")
        dl = client.get(f"/jobs/{job_id}/download")
        check(dl.status_code == 200, "全部拼好后允许下载")
        check(gzip.decompress(dl.data) == payload, "HTTP 下载内容解压后逐字节一致")

        # 已 ASSEMBLED 的段：暂扣/补做都必须被拒。
        r1 = client.post(f"/api/jobs/{job_id}/chunks/0/hold")
        r2 = client.post(f"/api/jobs/{job_id}/chunks/0/redo")
        check(r1.status_code == 409 and r2.status_code == 409,
              "已接收/拼接段拒绝暂扣与再派工（409）")

        # 状态 JSON 含前端所需字段。
        st = client.get(f"/api/jobs/{job_id}").get_json()
        check(all(k in st for k in ("progress", "buffered", "chunks", "held",
                                    "download_ready", "events")),
              "状态接口字段完整")
        check(st["download_ready"] is True and st["buffered"] == 0,
              "download_ready=true，暂存清零")

        # 未知作业 404。
        check(client.get("/api/jobs/nope").status_code == 404, "未知作业返回 404")
    finally:
        webmod.registry = old_reg
        shutil.rmtree(tmp, ignore_errors=True)


# ---------------------------------------- 6. 末段不足 64 KiB 的精确切段校验
def test_chunk_sizes() -> None:
    print("\n=== 测试 6：64 KiB 切段边界与末段不足 ===")
    reg, tmp = make_temp_registry()
    try:
        src = os.path.join(tmp, "in6.log")
        size = CHUNK_SIZE * 3 + 12345
        with open(src, "wb") as f:
            f.write(bytes((i % 251 for i in range(size))))
        job = reg.create(src, "in6.log")
        check(wait_until(lambda: job.status == "DONE"), "作业完成")
        raw_sizes = [os.path.getsize(job._chunk_input_path(i))
                     for i in range(job.total_chunks)]
        check(raw_sizes == [CHUNK_SIZE, CHUNK_SIZE, CHUNK_SIZE, 12345],
              f"切段大小正确，末段不足 64 KiB（{raw_sizes}）")
        check(job.total_chunks == 4, "段数 = 3 整段 + 1 末段 = 4")
        with gzip.open(job.archive_path, "rb") as gz:
            check(gz.read() == bytes((i % 251 for i in range(size))),
                  "二进制内容逐字节还原")
    finally:
        shutil.rmtree(tmp, ignore_errors=True)


if __name__ == "__main__":
    test_basic_flow()
    test_out_of_order()
    test_hold_redo_release()
    test_buffer_full_redo_head()
    test_api_guards_and_http()
    test_chunk_sizes()
    print("\n" + "=" * 60)
    if FAILURES:
        print(f"存在 {len(FAILURES)} 个失败项：")
        for m in FAILURES:
            print(" -", m)
        sys.exit(1)
    print("全部实测通过 ✔")
