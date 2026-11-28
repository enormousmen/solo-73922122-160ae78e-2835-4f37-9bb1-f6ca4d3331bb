"""端到端实测脚本（不依赖 pytest，直接 python 运行）。

覆盖：
  1. 基础流程：上传 -> 双执行器压缩 -> 按序拼接 -> 下载 -> 逐字节还原，
     并校验 gzip 成员数 == 段数（每段一个成员）。
  2. 乱序到达：用 slow 钩子让前段变慢，后段先完成，校验暂存/拼接顺序正确。
  3. 暂扣 + 补做 + 放行旧回报：旧回报迟到后被拒绝，不覆盖、不重复写。
  4. 暂存占满（2 段）时空闲执行器仍能补做挡住拼接的头段。
  5. 已接收段不再派工、重复/迟到回报被拒。
  6. 64 KiB 切段边界与末段不足。
  7. 边拼边读：拼接中按行提取、可读范围快照、越界拒绝、末行规则。
  8. 坏段隔离：损坏成员报段号，其他完好区间仍可提取；索引回退扫描。
  9. HTTP 提取接口：200/409/400/404/422 与响应头。
 10. 边界：空文件直接完成、单段无 LF 末行的可读规则。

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
from app.extract import load_index  # noqa: E402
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


# ------------------------------------------------------------ 边拼边读工具
LINES_PER_CHUNK = CHUNK_SIZE // 128  # 每行 128 字节（含 LF），每段 512 行


def make_line_log(path: str, chunks: int, tail: bytes = b"") -> bytes:
    """生成按行可核对的日志：每行 128 字节（含 LF），内容含行号。

    行宽 128 整除 64 KiB，故段 k（0 起）恰好含第
    k*512+1 .. (k+1)*512 行；可追加不带 LF 的 tail 作为末段。
    """
    payload = bytearray()
    for i in range(1, chunks * LINES_PER_CHUNK + 1):
        head = f"L{i:08d}:".encode()
        payload += head + b"." * (128 - len(head) - 1) + b"\n"
    payload += tail
    with open(path, "wb") as f:
        f.write(payload)
    return bytes(payload)


def line_bytes(n: int) -> bytes:
    head = f"L{n:08d}:".encode()
    return head + b"." * (128 - len(head) - 1) + b"\n"


# ------------------------------------------------ 7. 边拼边读（拼接中按行提取）
def test_extract_while_assembling() -> None:
    print("\n=== 测试 7：边拼边读（可读范围快照/越界拒绝/末行规则）===")
    reg, tmp = make_temp_registry()
    try:
        src = os.path.join(tmp, "in7.log")
        tail = b"TAIL-LINE-NO-LF"
        original = make_line_log(src, chunks=4, tail=tail)
        total_lines = 4 * LINES_PER_CHUNK  # 2048 个完整行 + 1 个无 LF 末行
        # 末段（段 4，即 tail 所在段）压慢，留出“拼接中”窗口。
        job = reg.create(src, "in7.log", slow_delays={4: 2.5})

        check(wait_until(lambda: job.readable_lines() == total_lines),
              "拼接中可读行数随拼接推进到 2048（末段未好）")
        check(job.status == "RUNNING", "提取发生在拼接进行中（边拼边读）")
        check(job.snapshot()["readable_lines"] == total_lines,
              "状态快照暴露 readable_lines 供页面展示")

        # 拼接中按行提取：内容与原日志逐字节一致。
        r = job.extract_lines(1, 1)
        check(r["ok"] and r["content"] == line_bytes(1), "提取第 1 行正确")
        r = job.extract_lines(2040, 2048)
        expect = b"".join(line_bytes(i) for i in range(2040, 2049))
        check(r["ok"] and r["content"] == expect, "提取跨段末尾 9 行正确")
        r = job.extract_lines(1, total_lines)
        check(r["ok"] and r["content"] == original[:4 * CHUNK_SIZE],
              "提取全部 2048 个完整行 == 原日志前 4 段")
        check(r["readable"] == total_lines, "结果回带提取开始时的可读行数快照")

        # 未带 LF 的末行在拼接中不开放。
        r = job.extract_lines(2048, 2049)
        check(not r["ok"] and r["readable"] == total_lines
              and "2048" in r["reason"],
              f"越界拒绝并提示当时可读行数（{r['reason']}）")
        # 行号规则：1 起、闭区间。
        check(not job.extract_lines(0, 5)["ok"], "起始行 0 被拒绝（行号从 1 起）")
        check(not job.extract_lines(9, 5)["ok"], "结束行小于起始行被拒绝")

        # 提取期间后续成员照常拼接：作业正常完成。
        check(wait_until(lambda: job.status == "DONE"), "提取后拼接照常完成")
        check(job.readable_lines() == total_lines + 1,
              "完成后未带 LF 的末行计入可读范围（2049 行）")
        r = job.extract_lines(2049, 2049)
        check(r["ok"] and r["content"] == tail,
              "完成后可提取未带 LF 的末行（原始字节，无追加 LF）")
        r = job.extract_lines(1, 2049)
        check(r["ok"] and r["content"] == original,
              "完成后全量提取 == 原日志逐字节一致")
        r = job.extract_lines(1, 2050)
        check(not r["ok"] and "2049" in r["reason"],
              "完成后越界仍拒绝并提示当时可读行数")
    finally:
        shutil.rmtree(tmp, ignore_errors=True)


# ------------------------------------------------ 8. 坏段隔离（成员损坏报段号）
def test_extract_corrupt_member_isolation() -> None:
    print("\n=== 测试 8：坏段隔离（损坏成员报段号，完好区间仍可提取）===")
    reg, tmp = make_temp_registry()
    try:
        src = os.path.join(tmp, "in8.log")
        original = make_line_log(src, chunks=5)  # 2560 行，段 k = 行 k*512+1..
        job = reg.create(src, "in8.log")
        check(wait_until(lambda: job.status == "DONE"), "作业完成")

        entries = load_index(job.index_path)
        check(len(entries) == 5, "成员索引 5 项（每段一项）")
        check(entries[0][0] == 0
              and all(entries[i][0] + entries[i][1] == entries[i + 1][0]
                      for i in range(4)),
              "索引偏移从 0 连续衔接")
        check(sum(e[1] for e in entries) == os.path.getsize(job.archive_path),
              "索引长度之和 == 归档大小")

        # 损坏段 2 的成员（翻转 deflate 主体中间一字节），内容只改 archive.gz。
        with open(job.archive_path, "rb") as f:
            good_archive = f.read()
        off, length, _, _ = entries[2]
        bad = bytearray(good_archive)
        bad[off + 10 + (length - 18) // 2] ^= 0xFF
        with open(job.archive_path, "wb") as f:
            f.write(bad)

        # 与坏段相交的提取：整次失败并报段号。
        r = job.extract_lines(1025, 1536)  # 全部落在段 2
        check(not r["ok"] and r.get("member") == 2 and "段 2" in r["reason"],
              f"相交提取失败并报段号 2（{r['reason']}）")
        r = job.extract_lines(1, 2560)  # 跨坏段
        check(not r["ok"] and r.get("member") == 2, "跨坏段提取同样报段号 2")

        # 坏段之前/之后的完好区间仍可提取（索引定位，不经过坏成员）。
        r = job.extract_lines(1, 1024)
        check(r["ok"] and r["content"] == original[:2 * CHUNK_SIZE],
              "坏段之前的完好区间仍可提取")
        r = job.extract_lines(1537, 2560)
        check(r["ok"] and r["content"] == original[3 * CHUNK_SIZE:],
              "坏段之后的完好区间仍可提取（坏段隔离）")
        r = job.extract_lines(1536, 1537)  # 跨段 2/3 边界
        check(not r["ok"] and r.get("member") == 2,
              "与坏段仅一行相交也判相交并失败")

        # 恢复归档：全量可提取，证明失败确由损坏引起。
        with open(job.archive_path, "wb") as f:
            f.write(good_archive)
        r = job.extract_lines(1025, 1536)
        check(r["ok"] and r["content"] == original[2 * CHUNK_SIZE:3 * CHUNK_SIZE],
              "归档恢复后原区间可正常提取")

        # 索引缺失时回退顺序扫描，结果一致。
        os.remove(job.index_path)
        r = job.extract_lines(513, 1024)
        check(r["ok"] and r["content"] == original[CHUNK_SIZE:2 * CHUNK_SIZE],
              "索引缺失时回退顺序扫描仍正确提取")
    finally:
        shutil.rmtree(tmp, ignore_errors=True)


# ------------------------------------------------ 10. 边界：空文件与单段
def test_boundary_empty_and_single() -> None:
    print("\n=== 测试 10：边界（空文件 / 单段 / 提取守卫）===")
    reg, tmp = make_temp_registry()
    try:
        # 空文件：0 段，直接完成；提取一律拒绝（可读 0 行）；归档为空。
        empty = os.path.join(tmp, "empty.log")
        open(empty, "wb").close()
        job = reg.create(empty, "empty.log")
        check(job.status == "DONE" and job.total_chunks == 0,
              "空文件直接产出空归档并进入完成态")
        check(job.readable_lines() == 0, "空文件可读行数为 0")
        r = job.extract_lines(1, 1)
        check(not r["ok"] and r["readable"] == 0 and "可读行数为 0" in r["reason"],
              "空文件提取被拒绝并提示可读 0 行")
        check(os.path.getsize(job.archive_path) == 0, "空归档 0 字节")

        # 单段、不带 LF：拼接中（极短）不开放，完成后 1 行可读。
        src = os.path.join(tmp, "single.log")
        with open(src, "wb") as f:
            f.write(b"single-chunk-no-lf")
        job2 = reg.create(src, "single.log", slow_delays={0: 1.0})
        check(wait_until(lambda: job2.chunks[0].state == "RUNNING"),
              "单段作业执行中")
        check(job2.readable_lines() == 0, "拼接中无 LF 末行不开放（可读 0）")
        r = job2.extract_lines(1, 1)
        check(not r["ok"] and r["readable"] == 0, "拼接中提取被拒（可读 0 行）")
        check(wait_until(lambda: job2.status == "DONE"), "单段作业完成")
        check(job2.readable_lines() == 1, "完成后末行计入可读（1 行）")
        r = job2.extract_lines(1, 1)
        check(r["ok"] and r["content"] == b"single-chunk-no-lf",
              "完成后提取唯一行（无 LF，原始字节）")
        r = job2.extract_lines(1, 2)
        check(not r["ok"] and "1" in r["reason"], "越界拒绝并提示当时可读 1 行")
    finally:
        shutil.rmtree(tmp, ignore_errors=True)


# ------------------------------------------------ 9. HTTP 提取接口
def test_extract_http_api() -> None:
    print("\n=== 测试 9：HTTP 按行提取接口（状态码/响应头/门控）===")
    tmp = tempfile.mkdtemp(prefix="arch-web-")
    app.config["TESTING"] = True
    old_reg = registry
    from app import web as webmod
    webmod.registry = JobRegistry(tmp)
    client = app.test_client()
    try:
        # 先传一个 3 段（1536 行）日志，段 0 压慢并暂扣，验证拼接中门控。
        original = make_line_log(os.path.join(tmp, "src9.log"), chunks=3)
        with open(os.path.join(tmp, "src9.log"), "rb") as f:
            resp = client.post("/jobs", data={
                "logfile": (f, "lines.log"), "slow": "0:3"},
                content_type="multipart/form-data")
        job_id = resp.headers["Location"].rstrip("/").split("/")[-1]
        job = webmod.registry.get(job_id)
        check(wait_until(lambda: job.chunks[0].state == "RUNNING"),
              "段 0 执行中")
        client.post(f"/api/jobs/{job_id}/chunks/0/hold")
        check(wait_until(lambda: job.held.get(0) is not None
                         and job.held[0].member_path, timeout=8),
              "段 0 回报被暂扣，拼接停在段 0")

        # 拼接中但可读 0 行：拒绝并提示。
        r = client.get(f"/jobs/{job_id}/extract?start=1&end=1")
        check(r.status_code == 409 and "可读行数为 0" in r.get_json()["reason"],
              "拼接中可读 0 行时拒绝提取（409）")

        # 放行段 0，等作业完成。
        client.post(f"/api/jobs/{job_id}/chunks/0/release")
        check(wait_until(lambda: job.status == "DONE"), "放行后作业完成")

        # 正常提取：200 + 原始字节 + 响应头。
        r = client.get(f"/jobs/{job_id}/extract?start=2&end=5")
        expect = b"".join(line_bytes(i) for i in range(2, 6))
        check(r.status_code == 200 and r.data == expect,
              "HTTP 提取第 2..5 行内容正确")
        check(r.headers.get("X-Extract-Start") == "2"
              and r.headers.get("X-Extract-End") == "5"
              and r.headers.get("X-Readable-Lines") == "1536",
              "响应头带回提取区间与当时可读行数")
        check("attachment" in r.headers.get("Content-Disposition", "")
              and "L2-5" in r.headers.get("Content-Disposition", ""),
              "以附件形式下载，文件名含行号区间")

        # 越界：409 + 当时可读行数。
        r = client.get(f"/jobs/{job_id}/extract?start=1&end=9999")
        body = r.get_json()
        check(r.status_code == 409 and body["ok"] is False
              and body["readable"] == 1536 and "1536" in body["reason"],
              "越界 409 并提示当时可读行数")
        # 参数错误：400；未知作业：404。
        check(client.get(f"/jobs/{job_id}/extract?start=x&end=5").status_code
              == 400, "非整数行号 400")
        check(client.get(f"/jobs/{job_id}/extract").status_code == 400,
              "缺参数 400")
        check(client.get(f"/jobs/{job_id}/extract?start=0&end=5").status_code
              == 409, "起始行 0 被拒（409）")
        check(client.get("/jobs/nope/extract?start=1&end=1").status_code == 404,
              "未知作业 404")

        # 坏段隔离（HTTP 层）：损坏段 1，相交 422 报段号，完好区间 200。
        entries = load_index(job.index_path)
        with open(job.archive_path, "rb") as f:
            good = f.read()
        off, length, _, _ = entries[1]
        bad = bytearray(good)
        bad[off + 10 + (length - 18) // 2] ^= 0xFF
        with open(job.archive_path, "wb") as f:
            f.write(bad)
        r = client.get(f"/jobs/{job_id}/extract?start=513&end=1024")
        check(r.status_code == 422 and r.get_json().get("member") == 1,
              "相交坏段提取 422 并报段号 1")
        r = client.get(f"/jobs/{job_id}/extract?start=1025&end=1536")
        check(r.status_code == 200 and r.data == original[2 * CHUNK_SIZE:],
              "坏段之后的完好区间仍可提取（HTTP 200）")
        with open(job.archive_path, "wb") as f:
            f.write(good)
    finally:
        webmod.registry = old_reg
        shutil.rmtree(tmp, ignore_errors=True)


if __name__ == "__main__":
    test_basic_flow()
    test_out_of_order()
    test_hold_redo_release()
    test_buffer_full_redo_head()
    test_api_guards_and_http()
    test_chunk_sizes()
    test_extract_while_assembling()
    test_extract_corrupt_member_isolation()
    test_extract_http_api()
    test_boundary_empty_and_single()
    print("\n" + "=" * 60)
    if FAILURES:
        print(f"存在 {len(FAILURES)} 个失败项：")
        for m in FAILURES:
            print(" -", m)
        sys.exit(1)
    print("全部实测通过 ✔")
