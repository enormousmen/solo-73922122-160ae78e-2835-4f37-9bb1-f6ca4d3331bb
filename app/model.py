"""归档作业的核心状态机。

设计要点
========
* 每个作业有两个本地执行器线程（worker 0 / worker 1），各自领取“段任务”后
  在锁外完成 gzip 压缩，再持锁回报。
* 段有四种状态：PENDING（待派工）、RUNNING（执行中）、DONE（结果已接收，
  可能在暂存区等前段）、ASSEMBLED（已按序写入归档）。
* 每次派工带单调递增的 attempt_id；迟到/旧 attempt 的回报一律拒绝，
  因此“补做完成后再放行旧回报”不会覆盖或重复写入。
* 暂存区（已 DONE 但等待前段的段）最多 2 个：调度器只有在
  ``idx == next_to_write``（挡住拼接的头段）或暂存未满时才派新段，
  所以暂存占满时空闲执行器仍可补做头段，而不会去拿更远的段。
* 归档由若干独立 gzip 成员顺序拼接而成，每个段恰好一个成员；
  ``gzip -d`` 对多成员 gzip 按序解压，逐字节还原原日志。
* 拼接泵在写归档的同时维护 ``archive.index``（成员偏移/长度/LF 数/尾标志），
  支撑“边拼边读”：值班员可按起止行号提取已拼好部分的日志原文，
  只解压并完整校验与所选行相交的成员（见 ``app/extract.py``）。
"""

from __future__ import annotations

import gzip
import os
import threading
import time
import uuid
from collections import deque
from dataclasses import dataclass, field
from typing import Optional

from .extract import (IndexInconsistentError, MemberCorruptError,
                      extract_indexed, extract_lines, load_index)

# 段大小固定 64 KiB，最后一段允许不足。
CHUNK_SIZE = 64 * 1024
# 最多暂存两段“已接收却在等前段”的结果。
MAX_BUFFERED = 2
# 页面事件日志保留条数。
EVENT_LOG_MAX = 1000
WORKER_COUNT = 2


@dataclass
class Chunk:
    idx: int
    state: str = "PENDING"  # PENDING / RUNNING / DONE / ASSEMBLED
    attempt: int = 0
    last_worker: Optional[int] = None  # 最近一次派给哪个执行器
    member_path: Optional[str] = None  # 当前有效结果（gzip 成员）的路径
    received_at: Optional[float] = None  # 结果被接收的时间

    def to_dict(self) -> dict:
        return {
            "idx": self.idx,
            "state": self.state,
            "attempt": self.attempt,
            "last_worker": self.last_worker,
            "received_at": self.received_at,
        }


@dataclass
class HeldRecord:
    """被暂扣、尚未应用的完成回报（按段号绑定，每段至多一条）。"""

    idx: int
    attempt: int  # 占位时为当时的 attempt；回报到达后回填为实际 attempt
    worker: int
    member_path: str
    created_at: float = field(default_factory=time.time)
    superseded: bool = False  # 该段已触发补做，旧 attempt 的回报不再拦截
    applied: bool = False  # True 表示放行后被接收；False 表示作为迟到结果丢弃

    def to_dict(self) -> dict:
        return {
            "idx": self.idx,
            "attempt": self.attempt,
            "worker": self.worker,
            "created_at": self.created_at,
            "superseded": self.superseded,
            "applied": self.applied,
            "arrived": bool(self.member_path),
        }


class Job:
    def __init__(self, job_id: str, upload_path: str, original_name: str,
                 data_dir: str, slow_delays: Optional[dict] = None):
        self.job_id = job_id
        self.upload_path = upload_path
        self.original_name = original_name
        self.dir = os.path.join(data_dir, job_id)
        os.makedirs(self.dir, exist_ok=True)

        # 切段并落盘，保证后续处理只按段索引读固定切片。
        self.chunks_dir = os.path.join(self.dir, "chunks")
        os.makedirs(self.chunks_dir, exist_ok=True)
        self.parts_dir = os.path.join(self.dir, "parts")
        os.makedirs(self.parts_dir, exist_ok=True)
        self.archive_path = os.path.join(self.dir, "archive.gz")
        # 成员索引：每行 "偏移 长度 LF数 尾标志"，与归档在同一临界区追加，
        # 供按行提取时只定位/解压相交成员。
        self.index_path = os.path.join(self.dir, "archive.index")

        self._split_input()

        self.chunks: list[Chunk] = [Chunk(i) for i in range(self.total_chunks)]
        # key: idx —— 每段至多一条暂扣占位；补做后旧占位标记 superseded。
        self.held: dict[int, HeldRecord] = {}
        self.next_attempt = 0
        self.next_to_write = 0  # 下一个该按序拼接的段号
        self.assembled_bytes = 0  # 已拼接的原始字节数（用于进度展示）
        # 已拼入归档的完整行数（以 LF 结尾的行）。未带 LF 的末行只在
        # 作业完成后才计入可读范围。
        self.readable_complete_lines = 0
        # 已拼入归档的 gzip 成员字节数（== 下一个成员的归档内偏移）。
        self.assembled_member_bytes = 0
        # 完成时若末行不带 LF 则补 1 行（拼接中不开放该行）。
        self._final_extra_line = 0
        # 空文件没有任何段，直接进入完成态（下载得到空归档）。
        self.status = "DONE" if self.total_chunks == 0 else "RUNNING"
        self.error: Optional[str] = None
        self.created_at = time.time()

        # 测试钩子：chunk idx -> 额外压缩耗时秒数，方便稳定制造乱序。
        self.slow_delays = dict(slow_delays or {})

        self.lock = threading.RLock()
        self.cond = threading.Condition(self.lock)
        self.events: deque = deque(maxlen=EVENT_LOG_MAX)
        self._stop = threading.Event()
        self.workers: list[threading.Thread] = []

    # ------------------------------------------------------------------ 初始化
    def _split_input(self) -> None:
        total = 0
        idx = 0
        with open(self.upload_path, "rb") as src:
            while True:
                data = src.read(CHUNK_SIZE)
                if not data:
                    break
                with open(self._chunk_input_path(idx), "wb") as dst:
                    dst.write(data)
                total += 1
                idx += 1
        self.total_chunks = total
        self.input_size = os.path.getsize(self.upload_path)
        if total == 0:
            # 空文件：空归档（0 字节，gzip -dc 同样还原为空内容）。
            open(self.archive_path, "wb").close()

    def _chunk_input_path(self, idx: int) -> str:
        return os.path.join(self.chunks_dir, f"chunk_{idx:06d}.raw")

    def _part_path(self, idx: int, attempt: int) -> str:
        return os.path.join(self.parts_dir, f"part_{idx:06d}_a{attempt:03d}.gz")

    # ------------------------------------------------------------------ 事件
    def log(self, kind: str, message: str) -> None:
        with self.lock:
            self.events.append({"at": time.time(), "kind": kind, "message": message})

    # ------------------------------------------------------------------ 调度
    def _normal_candidates_locked(self) -> list[Chunk]:
        """可新派的 PENDING 段，受暂存区容量约束。

        补做段同样是 PENDING，因此无需单独队列：
        * 被暂扣段触发补做后回到 PENDING，会被空闲执行器优先领取；
          排序时尽量避开它原来的执行器，让“另一个执行器”接手。
        * 头段（挡住拼接的段）即使暂存占满也始终可派，保证补做能推进拼接。
        """
        buffered = self._buffered_count_locked()
        out = []
        for c in self.chunks:
            if c.state != "PENDING":
                continue
            # 头段（挡住拼接的段）永远可派；其余段只有暂存区有空位才可派。
            if c.idx == self.next_to_write or buffered < MAX_BUFFERED:
                out.append(c)
        return out

    def _buffered_count_locked(self) -> int:
        return sum(1 for c in self.chunks if c.state == "DONE")

    def claim_work(self, worker_id: int) -> Optional[dict]:
        """执行器领任务。返回 None 表示当前无活可干。

        派工规则：
        * 补做段（last_worker 有值、回到 PENDING 的段）只由“另一个”空闲
          执行器领取——卡住执行器自己不会被重新派到同一段；
        * 正常派工按段号顺序推进，同样优先选择不是自己上次处理的段；
        * 头段（挡住拼接的段）即使暂存占满也始终可派，保证补做能推进拼接。
        """
        with self.cond:
            if self.status != "RUNNING":
                return None

            candidates = self._normal_candidates_locked()
            if not candidates:
                return None

            redo, fresh = [], []
            for c in candidates:
                # last_worker 非空却处于 PENDING：一定是补做段。
                (redo if c.last_worker is not None else fresh).append(c)
            # 补做段只由“另一个”执行器领取：当前执行器是原执行者时直接跳过，
            # 两个执行器时必然存在另一个空闲执行器，不会丢任务。
            redo.sort(key=lambda c: c.idx)
            pick = next((c for c in redo if c.last_worker != worker_id), None)
            if pick is None:
                fresh.sort(key=lambda c: c.idx)
                pick = fresh[0] if fresh else None
            if pick is None:
                return None
            chunk = pick
            is_redo = chunk.last_worker is not None

            self.next_attempt += 1
            attempt = self.next_attempt
            chunk.attempt = attempt
            chunk.state = "RUNNING"
            chunk.last_worker = worker_id
            reason = "补做" if is_redo else "派工"
            self.log("dispatch",
                     f"执行器 {worker_id} {reason} 段 {chunk.idx}（attempt {attempt}）")
            return {
                "idx": chunk.idx,
                "attempt": attempt,
                "input_path": self._chunk_input_path(chunk.idx),
                "part_path": self._part_path(chunk.idx, attempt),
                "slow_delay": self.slow_delays.get(chunk.idx, 0),
            }

    # ------------------------------------------------------------------ 回报
    def submit_report(self, idx: int, attempt: int, worker_id: int,
                      member_path: str) -> dict:
        """执行器完成压缩后回报。返回 {"accepted": bool, "reason": str}。"""
        with self.cond:
            if idx < 0 or idx >= len(self.chunks):
                return {"accepted": False, "reason": "未知段号"}
            chunk = self.chunks[idx]
            if chunk.attempt != attempt:
                self.log("stale",
                         f"执行器 {worker_id} 段 {idx} attempt {attempt} 迟到，"
                         f"当前 attempt {chunk.attempt}，拒绝写入")
                self._safe_remove(member_path)
                return {"accepted": False, "reason": "迟到结果：attempt 已过期"}
            if chunk.state in ("DONE", "ASSEMBLED"):
                # 同 attempt 重复回报：已接收的段不再二次写入。
                self.log("duplicate",
                         f"执行器 {worker_id} 段 {idx} 重复回报，拒绝重复写入")
                self._safe_remove(member_path)
                return {"accepted": False, "reason": "该段已接收，禁止重复写入"}
            if not os.path.exists(member_path):
                return {"accepted": False, "reason": "压缩结果文件不存在"}

            chunk.state = "DONE"
            chunk.member_path = member_path
            chunk.received_at = time.time()
            self.log("receive",
                     f"执行器 {worker_id} 段 {idx} 完成回报已接收（attempt {attempt}）")
            self._pump_assembly_locked()
            self._maybe_finish_locked()
            self.cond.notify_all()
            return {"accepted": True, "reason": "已接收"}

    def _pump_assembly_locked(self) -> None:
        """把从 next_to_write 开始连续就绪的段按序拼进归档。"""
        # 以二进制追加方式逐成员拼接；每个 part 都是独立 gzip 成员。
        # 归档与成员索引在同一临界区写入，提取时才能按索引直接定位成员。
        with open(self.archive_path, "ab") as archive, \
                open(self.index_path, "a", encoding="ascii") as index:
            while self.next_to_write < len(self.chunks):
                chunk = self.chunks[self.next_to_write]
                if chunk.state != "DONE":
                    break
                member_offset = self.assembled_member_bytes
                with open(chunk.member_path, "rb") as part:
                    while True:
                        block = part.read(1024 * 1024)
                        if not block:
                            break
                        archive.write(block)
                member_len = os.path.getsize(chunk.member_path)
                chunk.state = "ASSEMBLED"
                self.assembled_bytes += os.path.getsize(
                    self._chunk_input_path(chunk.idx))
                # 段原文是定界事实来源：按 LF 数出本段贡献的完整行数，
                # 并记录末 LF 后是否还有字节（触及下一行）。
                with open(self._chunk_input_path(chunk.idx), "rb") as raw:
                    raw_data = raw.read()
                lf_count = raw_data.count(b"\n")
                trailing = 1 if raw_data and not raw_data.endswith(b"\n") else 0
                self.readable_complete_lines += lf_count
                self.assembled_member_bytes += member_len
                index.write(f"{member_offset} {member_len} {lf_count} "
                            f"{trailing}\n")
                self.next_to_write += 1
                self.log("assemble", f"段 {chunk.idx} 已按序拼入归档")
            # 整个泵在锁内完成并在此落盘：外部一旦能观察到
            # readable_complete_lines 增长，索引行必然已同步可见，
            # 提取方（快照后可并发读盘）永远拿到一致视图。
            archive.flush()
            os.fsync(archive.fileno())
            index.flush()
            os.fsync(index.fileno())

    def _maybe_finish_locked(self) -> None:
        if self.status == "RUNNING" and all(
                c.state == "ASSEMBLED" for c in self.chunks):
            self.status = "DONE"
            # 未带 LF 的末行只在完成后才计入可读范围。
            self._final_extra_line = 1 if (self.input_size > 0
                                           and self._last_byte_is_not_lf()) else 0
            self.log("done", f"全部 {len(self.chunks)} 段拼接完成，归档可下载")
            self.cond.notify_all()

    # ------------------------------------------------------------- 边拼边读
    def readable_lines(self) -> int:
        """提取开始时点的可读行数（1 起计行的上界）。

        * 拼接中：只开放已写入 LF 的完整行；未带 LF 的末行等作业完成后再开放。
        * 完成后：全部行可读——末行即使不带 LF 也计入。
        """
        with self.lock:
            return self.readable_complete_lines + self._final_extra_line

    def _last_byte_is_not_lf(self) -> bool:
        try:
            with open(self.upload_path, "rb") as f:
                f.seek(-1, os.SEEK_END)
                return f.read(1) != b"\n"
        except OSError:
            return False

    def extract_lines(self, start: int, end: int) -> dict:
        """按起止行号（1 起、闭区间）从 archive.gz 提取日志原文。

        每次提取按**提取开始时**的可读范围处理：先快照当时的可读行数，
        超出范围直接拒绝并提示该快照值；提取期间后续成员照常拼接，
        新拼入的行对本次提取不可见（下次提取才可见）。

        只解压并完整校验与所选行相交的 gzip 成员；遇成员损坏整次失败
        并报段号，其他完好区间仍可再次提取。
        """
        if start < 1:
            return {"ok": False, "reason": "起始行号必须 >= 1（行号从 1 起）"}
        if end < start:
            return {"ok": False, "reason": "结束行号必须 >= 起始行号"}
        readable = self.readable_lines()  # 提取开始时的可读范围快照
        if readable == 0:
            return {"ok": False, "reason": "当前可读行数为 0，暂无可提取的完整行",
                    "readable": 0}
        if end > readable:
            return {"ok": False,
                    "reason": f"超出范围：当前可读 {readable} 行"
                              f"（请求 {start}..{end}）",
                    "readable": readable}
        try:
            content, actual_start, actual_end = self._extract_from_archive(
                start, end)
        except MemberCorruptError as exc:
            self.log("extract",
                     f"提取第 {start}..{end} 行失败：段 {exc.member_index} 成员损坏"
                     f"（{exc.detail}）")
            return {"ok": False, "member": exc.member_index,
                    "reason": str(exc), "readable": readable}
        except ValueError as exc:
            # 索引/归档与快照不一致等意外情况：干净地拒绝，不抛 500。
            self.log("extract", f"提取第 {start}..{end} 行失败：{exc}")
            return {"ok": False, "reason": f"提取失败：{exc}",
                    "readable": readable}
        self.log("extract",
                 f"提取第 {actual_start}..{actual_end} 行完成"
                 f"（{len(content)} 字节，快照可读 {readable} 行）")
        return {"ok": True, "content": content,
                "start": actual_start, "end": actual_end,
                "readable": readable}

    def _extract_from_archive(self, start: int, end: int):
        """优先按成员索引只解压相交成员；索引异常时回退顺序扫描。"""
        try:
            entries = load_index(self.index_path)
        except (OSError, IndexInconsistentError) as exc:
            self.log("extract", f"成员索引不可用（{exc}），回退顺序扫描提取")
            return extract_lines(self.archive_path, start, end)
        return extract_indexed(self.archive_path, entries, start, end)

    # --------------------------------------------------------- 暂扣 / 补做 / 放行
    def hold_chunk(self, idx: int) -> dict:
        """暂扣某段的完成回报：执行器回报后先挂起，不进入接收流程。

        语义：对该段“下一次回报”设卡。若段正在执行/待派，回报会被挂起；
        若已完成/已拼接，则没有可暂扣的回报。
        """
        with self.cond:
            chunk = self.chunks[idx]
            if chunk.state in ("DONE", "ASSEMBLED"):
                return {"ok": False, "reason": "段已接收/拼接，无法暂扣"}
            if idx in self.held and not self.held[idx].superseded:
                return {"ok": False, "reason": "该段回报已处于暂扣状态"}
            # 占位记录：worker/path 在回报到达时回填。
            self.held[idx] = HeldRecord(
                idx=idx, attempt=chunk.attempt, worker=-1, member_path="")
            self.log("hold", f"人工暂扣段 {idx}（attempt {chunk.attempt}）的完成回报")
            self.cond.notify_all()
            return {"ok": True}

    def park_report_if_held(self, idx: int, attempt: int, worker_id: int,
                            member_path: str) -> Optional[dict]:
        """执行器回报路径上调用：若该 attempt 被暂扣，则把回报挂起。

        返回非 None 表示已被暂扣（调用方不应继续接收流程）。
        若暂扣后又触发过补做（superseded），旧回报走正常的“迟到拒绝”路径。
        """
        with self.cond:
            rec = self.held.get(idx)
            if rec is None or rec.superseded:
                return None
            rec.attempt = attempt
            rec.worker = worker_id
            rec.member_path = member_path
            self.log("held",
                     f"执行器 {worker_id} 段 {idx} 回报到达，已暂扣（attempt {attempt}）")
            self.cond.notify_all()
            return {"accepted": False, "reason": "回报被暂扣，等待人工放行"}

    def redo_chunk(self, idx: int) -> dict:
        """让另一个执行器补做某段：当前 attempt 作废，段回到待派工。

        已接收（DONE/ASSEMBLED）的段一律不再派工。被暂扣的旧回报保留，
        放行时按“迟到结果”规则丢弃，不覆盖补做结果。
        """
        with self.cond:
            chunk = self.chunks[idx]
            if chunk.state in ("DONE", "ASSEMBLED"):
                return {"ok": False, "reason": "已接收的段不再派工"}
            old_attempt = chunk.attempt
            rec = self.held.get(idx)
            if rec is not None and not rec.superseded:
                # 暂扣占位/已到达的旧回报从此不再拦截新回报，等待人工放行后丢弃。
                rec.superseded = True
            chunk.state = "PENDING"
            chunk.attempt = 0  # 新 attempt 由 claim_work 统一分配
            self.log("redo",
                     f"段 {idx} 触发补做，旧 attempt {old_attempt} 作废，"
                     f"等待空闲执行器接手")
            self.cond.notify_all()
            return {"ok": True}

    def release_report(self, idx: int) -> dict:
        """放行一条被暂扣的旧回报。

        * 若该段已被补做并接收/拼接：旧回报丢弃，不覆盖、不重复写。
        * 若该段仍在等这份结果：正常接收并尝试拼接。
        """
        with self.cond:
            rec = self.held.pop(idx, None)
            if rec is None:
                return {"ok": False, "reason": "找不到该暂扣回报"}
            chunk = self.chunks[idx]
            stale = (rec.superseded or chunk.attempt != rec.attempt
                     or chunk.state in ("DONE", "ASSEMBLED"))
            if stale or not rec.member_path:
                rec.applied = False
                self._safe_remove(rec.member_path)
                self.log("stale",
                         f"放行段 {idx} 旧 attempt {rec.attempt} 回报：该段已由新 attempt "
                         f"{chunk.attempt} 完成（或回报尚未到达），旧结果丢弃，"
                         f"未覆盖任何数据")
                return {"ok": True, "applied": False}
            # 仍是当前 attempt 且尚未接收：应用这份迟到的回报。
            result = self.submit_report(idx, rec.attempt, rec.worker, rec.member_path)
            rec.applied = bool(result.get("accepted"))
            return {"ok": True, "applied": rec.applied, "result": result}

    # ------------------------------------------------------------------ 工具
    @staticmethod
    def _safe_remove(path: str) -> None:
        try:
            if path:
                os.remove(path)
        except OSError:
            pass

    def set_slow(self, idx: int, seconds: float) -> dict:
        with self.lock:
            if idx < 0 or idx >= len(self.chunks):
                return {"ok": False, "reason": "未知段号"}
            self.slow_delays[idx] = max(0.0, float(seconds))
            self.log("debug", f"设置段 {idx} 压缩延迟 {seconds}s（测试钩子）")
            return {"ok": True}

    def snapshot(self) -> dict:
        with self.lock:
            return {
                "job_id": self.job_id,
                "original_name": self.original_name,
                "status": self.status,
                "error": self.error,
                "total_chunks": len(self.chunks),
                "next_to_write": self.next_to_write,
                "buffered": self._buffered_count_locked(),
                "max_buffered": MAX_BUFFERED,
                "input_size": self.input_size,
                "assembled_bytes": self.assembled_bytes,
                "readable_lines": self.readable_lines(),
                "progress": (self.assembled_bytes / self.input_size
                             if self.input_size else 1.0),
                "chunks": [c.to_dict() for c in self.chunks],
                "held": [r.to_dict() for r in sorted(self.held.values(),
                                                     key=lambda r: r.idx)],
                "events": list(self.events),
                "workers": [
                    {"id": t.name, "alive": t.is_alive()}
                    for t in self.workers
                ],
                "download_ready": self.status == "DONE",
            }

    def wait_event(self, timeout: float = 15.0) -> None:
        with self.cond:
            self.cond.wait(timeout=timeout)

    def request_stop(self) -> None:
        self._stop.set()
        with self.cond:
            self.cond.notify_all()


class JobRegistry:
    def __init__(self, data_dir: str):
        self.data_dir = data_dir
        os.makedirs(data_dir, exist_ok=True)
        self._jobs: dict[str, Job] = {}
        self._lock = threading.Lock()

    def create(self, upload_path: str, original_name: str,
               slow_delays: Optional[dict] = None) -> Job:
        job_id = uuid.uuid4().hex[:12]
        with self._lock:
            job = Job(job_id, upload_path, original_name, self.data_dir,
                      slow_delays=slow_delays)
            self._jobs[job_id] = job
        if job.total_chunks == 0:
            job.log("info", "空文件：0 个段，直接生成空归档")
            return job
        for wid in range(WORKER_COUNT):
            t = threading.Thread(target=_worker_loop, args=(job, wid),
                                 name=f"worker-{wid}", daemon=True)
            job.workers.append(t)
            t.start()
        job.log("info",
                f"作业创建：{job.total_chunks} 段（每段 {CHUNK_SIZE // 1024} KiB，"
                f"末段可不足），{WORKER_COUNT} 个执行器并行压缩")
        return job

    def get(self, job_id: str) -> Optional[Job]:
        return self._jobs.get(job_id)

    def all(self) -> list[Job]:
        return list(self._jobs.values())


def _do_compress(task: dict) -> None:
    """锁外执行：把一段原始数据压成一个独立 gzip 成员。"""
    delay = task.get("slow_delay") or 0
    if delay:
        time.sleep(delay)
    with open(task["input_path"], "rb") as src:
        data = src.read()
    # mtime=0 让产物确定化，便于核对；每个 part 是带完整头尾的独立 gzip 成员。
    with open(task["part_path"], "wb") as raw:
        with gzip.GzipFile(filename="", mode="wb", fileobj=raw, mtime=0) as gz:
            gz.write(data)


def _worker_loop(job: Job, worker_id: int) -> None:
    while not job._stop.is_set():
        with job.cond:
            if job.status != "RUNNING":
                return
        task = job.claim_work(worker_id)
        if task is None:
            # 没活（暂存占满且头段在别的执行器手里，或在等人工操作）：
            # 等待补做/放行等通知，避免空转。
            with job.cond:
                if job.status != "RUNNING":
                    return
                job.cond.wait(timeout=0.5)
            continue

        idx, attempt = task["idx"], task["attempt"]
        try:
            _do_compress(task)
        except Exception as exc:  # pragma: no cover - 压缩失败兜底
            job.log("error", f"执行器 {worker_id} 压缩段 {idx} 失败：{exc}")
            with job.cond:
                chunk = job.chunks[idx]
                if chunk.attempt == attempt and chunk.state == "RUNNING":
                    chunk.state = "PENDING"
                    chunk.attempt = 0
                    job.cond.notify_all()
            continue

        # 回报路径：先查暂扣，再走正常接收；所有过期/重复情况都在锁内判定。
        parked = job.park_report_if_held(
            idx, attempt, worker_id, task["part_path"])
        if parked is not None:
            continue
        job.submit_report(idx, attempt, worker_id, task["part_path"])
