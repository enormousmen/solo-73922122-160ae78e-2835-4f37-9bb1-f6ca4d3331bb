"""多成员 gzip 归档的按行提取。

设计要点
========
* 归档是若干独立 gzip 成员的顺序字节拼接，成员号 == 段号（0 起）。
* gzip 成员边界本身要靠解压才能发现；为了**只解压与所选行相交的成员**，
  拼接泵在写归档的同时维护 ``archive.index``（每行 ``偏移 长度 LF数 尾标志``，
  与归档在同一临界区写入；尾标志=1 表示末 LF 后还有字节）。提取时按索引
  直接定位相交成员，只从 archive.gz 读取这些成员的字节——日志原文只来自
  archive.gz，索引仅承载成员定位信息，不含日志内容。
* 每个被解压的成员都从头解压到尾做完整校验（deflate 流、CRC32、ISIZE），
  保证交付的字节确实来自完好成员；解压输出**保留原始字节**。
* 索引缺失或与归档不一致时回退为顺序扫描（扫到覆盖所选区间即停），
  保证功能可用，只是坏成员会波及定位它之后的区间。
* 解析器只认本服务生成的成员格式（deflate、无 FEXTRA/FNAME 等可选字段），
  其余标志或结构损坏一律视为成员损坏，报出成员号（== 段号）。
"""

from __future__ import annotations

import struct
import zlib

# 每个成员头/尾的固定开销：10 字节头 + 8 字节尾（CRC32 + ISIZE）。
_HEADER_LEN = 10
_TRAILER_LEN = 8


class MemberCorruptError(Exception):
    """某个 gzip 成员损坏或格式不符。message 中带成员号（== 段号）。"""

    def __init__(self, member_index: int, detail: str):
        self.member_index = member_index
        self.detail = detail
        super().__init__(f"成员 {member_index}（段 {member_index}）损坏：{detail}")


class IndexInconsistentError(Exception):
    """archive.index 与 archive.gz 对不上，调用方应回退顺序扫描。"""


def _fail(idx: int, detail: str) -> None:
    raise MemberCorruptError(idx, detail)


def parse_member_header(data: bytes, offset: int, idx: int) -> int:
    """解析 offset 处的成员头，返回 deflate 流的起始偏移。"""
    if offset + _HEADER_LEN > len(data):
        _fail(idx, "成员头不足 10 字节")
    if data[offset] != 0x1F or data[offset + 1] != 0x8B:
        _fail(idx, "缺少 gzip 魔数 1f 8b")
    if data[offset + 2] != 8:
        _fail(idx, f"压缩方法 {data[offset + 2]} 不是 deflate")
    flg = data[offset + 3]
    if flg & 0b11100000:
        _fail(idx, f"保留标志位被置位（FLG=0x{flg:02x}）")
    if flg & 0b00011100:  # FEXTRA / FNAME / FCOMMENT：本服务不生成，按损坏处理
        _fail(idx, f"出现不支持的可选头字段（FLG=0x{flg:02x}）")
    # MTIME(4) + XFL(1) + OS(1) 无需解析，直接跳过。
    return offset + _HEADER_LEN


def decompress_member(data: bytes, offset: int, idx: int) -> tuple[bytes, int]:
    """解压并完整校验 offset 处的单个成员，返回 (原始字节, 下一成员偏移)。

    校验点：deflate 流完整性、成员 8 字节尾、CRC32、ISIZE。
    """
    start = parse_member_header(data, offset, idx)
    d = zlib.decompressobj(-15)
    out = bytearray()
    try:
        # memoryview 切片零拷贝；max_length 限制单次输出，余量走 unconsumed_tail。
        view = memoryview(data)[start:]
        out += d.decompress(view, 64 * 1024 * 1024)
        while d.unconsumed_tail:
            out += d.decompress(d.unconsumed_tail, 64 * 1024 * 1024)
        out += d.flush()
    except zlib.error as exc:
        _fail(idx, f"deflate 解压失败：{exc}")
    if not d.eof:
        _fail(idx, "deflate 流被截断，缺少流结束标记")
    trailer_at = len(data) - len(d.unused_data)
    if trailer_at + _TRAILER_LEN > len(data):
        _fail(idx, "成员尾部不足 8 字节（缺 CRC32/ISIZE）")
    crc_expected, isize = struct.unpack_from("<II", data, trailer_at)
    if zlib.crc32(bytes(out)) != crc_expected:
        _fail(idx, "CRC32 校验不符")
    if (len(out) & 0xFFFFFFFF) != isize:
        _fail(idx, f"ISIZE 不符（尾记 {isize}，实际 {len(out)}）")
    return bytes(out), trailer_at + _TRAILER_LEN


def _slice_lines(selected: list[bytes], sel_base: int,
                 start: int, end: int) -> tuple[bytes, int, int]:
    """在相交成员拼成的字节串上切出第 start..end 行（保留原始字节）。"""
    blob = b"".join(selected)
    # 第 start 行起点：跳过它之前的 LF。blob 从首个相交成员开始，
    # 该成员之前已有 sel_base 个 LF，故 blob 内只需再跳 start-1-sel_base 个。
    pos = 0
    for _ in range(start - 1 - sel_base):
        pos = blob.index(b"\n", pos) + 1
    begin = pos

    # 从起点再数 end-start+1 个 LF，定位第 end 行终点（含该行自己的 LF）。
    want = end - start + 1
    found = 0
    while found < want:
        nxt = blob.find(b"\n", pos)
        if nxt == -1:
            break
        pos = nxt + 1
        found += 1
    if found == want:
        return blob[begin:pos], start, end
    # LF 不够数：第 end 行（或更末行）是未带 LF 的尾行，内容到数据末尾。
    finish = len(blob)
    actual_end = start + found + (1 if finish > pos else 0) - 1
    return blob[begin:finish], start, actual_end


def _member_touches(payload: bytes, lines_before: int, member_lines: int,
                    start: int, end: int) -> bool:
    """该成员是否含有第 start..end 行中至少一行的字节。"""
    # 完整行 lines_before+1 .. lines_before+member_lines；
    # 末 LF 之后若还有字节，则还触及下一行（未带 LF 的尾行的一部分）。
    has_trailing = bool(payload) and not payload.endswith(b"\n")
    last_touched = lines_before + member_lines + (1 if has_trailing else 0)
    return lines_before + 1 <= end and start <= last_touched


def load_index(index_path: str) -> list[tuple[int, int, int, int]]:
    """读取 archive.index，返回 [(偏移, 长度, LF数, 尾标志), ...]（按成员号序）。

    尾标志=1 表示该成员解压后末 LF 之后还有字节（触及下一行）。
    """
    entries: list[tuple[int, int, int, int]] = []
    with open(index_path, "r", encoding="ascii") as f:
        for line in f:
            parts = line.split()
            if len(parts) != 4:
                raise IndexInconsistentError(f"索引行格式异常：{line!r}")
            try:
                off, length, lf, trailing = (int(p) for p in parts)
            except ValueError:
                raise IndexInconsistentError(f"索引行非数字：{line!r}")
            if off < 0 or length <= 0 or lf < 0 or trailing not in (0, 1):
                raise IndexInconsistentError(f"索引行取值异常：{line!r}")
            entries.append((off, length, lf, trailing))
    # 偏移必须从 0 开始连续衔接，否则索引与归档对不上。
    expect = 0
    for off, length, _, _ in entries:
        if off != expect:
            raise IndexInconsistentError("索引偏移不连续")
        expect = off + length
    return entries


def extract_indexed(archive_path: str,
                    entries: list[tuple[int, int, int, int]],
                    start: int, end: int) -> tuple[bytes, int, int]:
    """按成员索引定位，只读取/解压/校验与第 start..end 行相交的成员。"""
    selected: list[bytes] = []
    sel_base = 0
    lines_before = 0
    todo: list[tuple[int, int, int]] = []  # (成员号, 偏移, 长度)
    for idx, (off, length, lf, trailing) in enumerate(entries):
        last_touched = lines_before + lf + trailing
        if lines_before + 1 <= end and start <= last_touched:
            if not todo:
                sel_base = lines_before
            todo.append((idx, off, length))
        lines_before += lf
        if lines_before >= end and todo:
            break  # 所选行区间已覆盖，后面的成员不读
    if not todo:
        raise ValueError(f"第 {start}..{end} 行未落在任何成员内"
                         f"（索引共 {lines_before} 个完整行）")

    with open(archive_path, "rb") as f:
        lines_before = sel_base
        for idx, off, length in todo:
            f.seek(off)
            blob = f.read(length)
            if len(blob) != length:
                _fail(idx, "成员字节数与索引不符（归档被截断）")
            payload, _ = decompress_member(blob, 0, idx)
            member_lines = payload.count(b"\n")
            # 用真实字节复核相交判定（索引只作定位，内容以归档为准）。
            if _member_touches(payload, lines_before, member_lines, start, end):
                selected.append(payload)
            lines_before += member_lines
    if not selected:
        raise ValueError(f"第 {start}..{end} 行未落在任何成员内")
    return _slice_lines(selected, sel_base, start, end)


def extract_lines(archive_path: str, start: int, end: int,
                  max_members: int = 1_000_000) -> tuple[bytes, int, int]:
    """顺序扫描版提取（索引缺失/不一致时的回退路径）。

    从头逐成员解压定位，覆盖所选区间即停；只收集相交成员的内容。
    """
    with open(archive_path, "rb") as f:
        data = f.read()

    selected: list[bytes] = []
    sel_base = 0
    lines_before = 0
    offset = 0
    idx = 0
    while offset < len(data):
        if idx >= max_members:
            _fail(idx, f"成员数超过上限 {max_members}，归档异常")
        payload, offset = decompress_member(data, offset, idx)
        member_lines = payload.count(b"\n")
        if _member_touches(payload, lines_before, member_lines, start, end):
            if not selected:
                sel_base = lines_before
            selected.append(payload)
        lines_before += member_lines
        idx += 1
        if selected and lines_before >= end:
            break  # 区间已覆盖，后续成员不再解压
    if not selected:
        raise ValueError(f"第 {start}..{end} 行未落在任何成员内"
                         f"（归档共 {lines_before} 个完整行）")
    return _slice_lines(selected, sel_base, start, end)
