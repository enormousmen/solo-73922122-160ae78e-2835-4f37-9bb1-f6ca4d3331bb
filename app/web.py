"""Flask 网页层：上传、作业监控、暂扣/补做/放行操作、归档下载、按行提取。"""

from __future__ import annotations

import os
import time
import uuid

from flask import (Flask, Response, abort, jsonify, redirect,
                   render_template, request, send_file, url_for)
from werkzeug.utils import secure_filename

from .model import CHUNK_SIZE, JobRegistry

DATA_DIR = os.environ.get("DATA_DIR", os.path.join(os.getcwd(), "data"))
MAX_UPLOAD = int(os.environ.get("MAX_UPLOAD_BYTES", 64 * 1024 * 1024))

app = Flask(__name__)
app.config["MAX_CONTENT_LENGTH"] = MAX_UPLOAD
registry = JobRegistry(DATA_DIR)


def _get_job_or_404(job_id: str):
    job = registry.get(job_id)
    if job is None:
        abort(404, description="作业不存在")
    return job


def _json_error(message: str, code: int = 400):
    return jsonify({"ok": False, "reason": message}), code


@app.get("/")
def index():
    jobs = sorted(registry.all(), key=lambda j: j.created_at, reverse=True)
    return render_template("index.html", jobs=jobs,
                           chunk_kib=CHUNK_SIZE // 1024,
                           max_upload_mib=MAX_UPLOAD // (1024 * 1024))


@app.post("/jobs")
def create_job():
    upload = request.files.get("logfile")
    if upload is None or upload.filename == "":
        return _json_error("请选择要上传的日志文件")
    safe_name = secure_filename(upload.filename) or "uploaded.log"

    job_id = uuid.uuid4().hex[:12]
    job_dir = os.path.join(DATA_DIR, job_id)
    os.makedirs(job_dir, exist_ok=True)
    upload_path = os.path.join(job_dir, "input" + os.path.splitext(safe_name)[1])
    upload.save(upload_path)

    # 测试钩子：?slow=段号:秒,段号:秒 —— 让指定段压缩更慢，稳定制造乱序。
    slow: dict[int, float] = {}
    raw_slow = request.form.get("slow", "").strip()
    if raw_slow:
        try:
            for pair in raw_slow.split(","):
                idx_s, sec_s = pair.split(":")
                slow[int(idx_s)] = float(sec_s)
        except ValueError:
            return _json_error("slow 参数格式应为 段号:秒,段号:秒")

    job = registry.create(upload_path, safe_name, slow_delays=slow)
    return redirect(url_for("job_page", job_id=job.job_id))


@app.get("/jobs/<job_id>")
def job_page(job_id: str):
    job = _get_job_or_404(job_id)
    return render_template("job.html", job=job.snapshot())


@app.get("/api/jobs/<job_id>")
def job_status(job_id: str):
    job = _get_job_or_404(job_id)
    return jsonify(job.snapshot())


@app.post("/api/jobs/<job_id>/chunks/<int:idx>/hold")
def hold_chunk(job_id: str, idx: int):
    job = _get_job_or_404(job_id)
    if idx >= len(job.chunks):
        return _json_error("段号超出范围", 404)
    result = job.hold_chunk(idx)
    code = 200 if result.get("ok") else 409
    return jsonify(result), code


@app.post("/api/jobs/<job_id>/chunks/<int:idx>/redo")
def redo_chunk(job_id: str, idx: int):
    job = _get_job_or_404(job_id)
    if idx >= len(job.chunks):
        return _json_error("段号超出范围", 404)
    result = job.redo_chunk(idx)
    code = 200 if result.get("ok") else 409
    return jsonify(result), code


@app.post("/api/jobs/<job_id>/chunks/<int:idx>/release")
def release_report(job_id: str, idx: int):
    job = _get_job_or_404(job_id)
    if idx >= len(job.chunks):
        return _json_error("段号超出范围", 404)
    result = job.release_report(idx)
    code = 200 if result.get("ok") else 409
    return jsonify(result), code


@app.post("/api/jobs/<job_id>/chunks/<int:idx>/slow")
def set_slow(job_id: str, idx: int):
    """测试钩子：给某段设置额外压缩耗时。"""
    job = _get_job_or_404(job_id)
    try:
        seconds = float(request.form.get("seconds", "0"))
    except ValueError:
        return _json_error("seconds 必须是数字")
    result = job.set_slow(idx, seconds)
    code = 200 if result.get("ok") else 404
    return jsonify(result), code


@app.get("/jobs/<job_id>/download")
def download(job_id: str):
    job = _get_job_or_404(job_id)
    if job.status != "DONE":
        abort(409, description="归档尚未全部拼接完成，暂不可下载")
    download_name = os.path.splitext(job.original_name)[0] + ".log.gz"
    return send_file(job.archive_path, mimetype="application/gzip",
                     as_attachment=True, download_name=download_name,
                     conditional=True)


@app.get("/jobs/<job_id>/extract")
def extract(job_id: str):
    """边拼边读：按起止行号（1 起、闭区间）下载日志原文。

    每次按提取开始时的可读范围处理；越界拒绝并提示当时可读行数。
    成员损坏时整次失败并返回段号，其他完好区间仍可提取。
    """
    job = _get_job_or_404(job_id)
    try:
        start = int(request.args.get("start", ""))
        end = int(request.args.get("end", ""))
    except ValueError:
        return _json_error("start/end 必须是整数行号（从 1 起）")
    result = job.extract_lines(start, end)
    if not result.get("ok"):
        code = 422 if "member" in result else 409
        return jsonify(result), code
    base = os.path.splitext(job.original_name)[0] or "log"
    name = f"{base}.L{result['start']}-{result['end']}.log"
    return Response(result["content"], mimetype="text/plain; charset=utf-8",
                    headers={
                        "Content-Disposition": f"attachment; filename={name}",
                        "X-Extract-Start": str(result["start"]),
                        "X-Extract-End": str(result["end"]),
                        "X-Readable-Lines": str(result["readable"]),
                    })


@app.get("/healthz")
def healthz():
    return {"ok": True, "ts": time.time()}


if __name__ == "__main__":
    # 本地直跑：python -m app.web
    app.run(host="0.0.0.0", port=int(os.environ.get("PORT", "8000")),
            threaded=True)
