"""WilTranscode server: FFmpeg job queue. Run: uvicorn app:app --host 0.0.0.0 --port 8000"""
import json, os, shutil, subprocess, tempfile, threading, time, uuid
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from fastapi import FastAPI, File, Form, HTTPException, UploadFile
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import FileResponse

MAX_MB = int(os.getenv("MAX_MB", "300"))
MAX_SECONDS = int(os.getenv("MAX_SECONDS", "180"))
MAX_SMOOTH_SECONDS = int(os.getenv("MAX_SMOOTH_SECONDS", "60"))
MAX_QUEUE = int(os.getenv("MAX_QUEUE", "5"))
TTL = int(os.getenv("TTL_SECONDS", "1800"))
ORIGINS = os.getenv("ALLOWED_ORIGIN", "*").split(",")
ROOT = Path(tempfile.gettempdir()) / "wiltranscode"
shutil.rmtree(ROOT, ignore_errors=True); ROOT.mkdir()
SIZES = {"1080x1920", "1080x1350", "1080x1080"}
JOBS, pool = {}, ThreadPoolExecutor(max_workers=1)

app = FastAPI()
app.add_middleware(CORSMiddleware, allow_origins=ORIGINS, allow_methods=["*"], allow_headers=["*"])

def probe(path):
    r = subprocess.run(["ffprobe", "-v", "error", "-protocol_whitelist", "file", "-show_streams", "-show_format", "-of", "json", str(path)],
                       capture_output=True, text=True, timeout=60)
    if r.returncode:
        raise ValueError("File tidak bisa dibaca.")
    d = json.loads(r.stdout)
    v = next((s for s in d["streams"] if s["codec_type"] == "video" and not s.get("disposition", {}).get("attached_pic")), None)
    if not v:
        raise ValueError("Tidak ada video di file ini.")
    num, den = map(float, v.get("avg_frame_rate", "0/1").split("/"))
    return {"w": v["width"], "h": v["height"], "fps": num / den if den else 0,
            "duration": float(d["format"].get("duration", 0)), "transfer": v.get("color_transfer", "")}

def build_filters(info, width, height, fit, fps, smooth, sharp):
    f, notes = [], []
    if info["transfer"] in ("smpte2084", "arib-std-b67"):
        f.append("zscale=t=linear:npl=100,format=gbrpf32le,zscale=p=bt709,tonemap=hable:desat=0,"
                 "zscale=t=bt709:m=bt709:r=tv,format=yuv420p")
        notes.append("Video HDR diubah ke SDR supaya warnanya tidak berubah liar saat diunggah.")
    mode = "increase" if fit == "cover" else "decrease"
    scale = (f"scale={width}:{height}:force_original_aspect_ratio={mode}:force_divisible_by=2"
             ":flags=lanczos+accurate_rnd:out_color_matrix=bt709:out_range=tv,format=yuv420p")
    rate, motion = f"fps={fps}", None
    if info["fps"] and info["fps"] < fps - 0.5:
        if smooth:
            motion = f"minterpolate=fps={fps}:mi_mode=mci:mc_mode=aobmc:me_mode=bidir:vsbmc=1"
            notes.append(f"Gerakan dihaluskan dari {info['fps']:.0f} ke {fps} FPS. Periksa bagian bergerak cepat.")
        else:
            rate = None
            notes.append(f"FPS asli {info['fps']:.0f} dipertahankan.")
    elif info["fps"] and info["fps"] <= fps + 0.5:
        rate = None
    # Interpolate on whichever frame size is smaller.
    big = info["w"] * info["h"] > width * height
    f += [scale, motion or rate] if big else [motion or rate, scale]
    f.append("crop=%d:%d" % (width, height) if fit == "cover" else f"pad={width}:{height}:(ow-iw)/2:(oh-ih)/2:black")
    if sharp > 0:
        f.append(f"unsharp=5:5:{sharp}:5:5:0")
    f.append("setsar=1")
    return ",".join(x for x in f if x), notes

def run(job_id, src, opts):
    job = JOBS[job_id]
    if job["status"] == "cancelled":
        return
    try:
        job["status"] = "processing"
        info = job["info"]
        vf, job["notes"] = build_filters(info, **opts)
        q = job["mbps"]
        out = ROOT / job_id / "out.mp4"
        cmd = ["ffmpeg", "-nostdin", "-y", "-v", "error", "-protocol_whitelist", "file", "-i", str(src),
               "-map", "0:V:0", "-map", "0:a:0?", "-vf", vf,
               "-c:v", "libx264", "-preset", os.getenv("PRESET", "slow"), "-crf", "18",
               "-maxrate", f"{q}M", "-bufsize", f"{q * 2}M", "-profile:v", "high", "-pix_fmt", "yuv420p",
               "-color_primaries", "bt709", "-color_trc", "bt709", "-colorspace", "bt709", "-color_range", "tv",
               "-c:a", "aac", "-b:a", "192k", "-ar", "48000", "-ac", "2", "-movflags", "+faststart",
               "-progress", "pipe:1", "-nostats", str(out)]
        with open(ROOT / job_id / "error.log", "w") as log:
            p = subprocess.Popen(cmd, stdout=subprocess.PIPE, stderr=log, text=True)
            job["proc"] = p
            for line in p.stdout:
                if job["status"] == "cancelled":
                    p.kill()
                if line.startswith("out_time_us=") and line.strip()[-1].isdigit():
                    job["progress"] = min(0.99, int(line.split("=")[1]) / 1e6 / max(info["duration"], 0.1))
            p.wait()
        if job["status"] == "cancelled":
            return
        if p.returncode or not out.exists():
            print((ROOT / job_id / "error.log").read_text()[-2000:])
            raise ValueError("FFmpeg gagal memproses video ini.")
        job.update(status="done", progress=1)
    except Exception as e:
        if job["status"] != "cancelled":
            job.update(status="error", error=str(e) if isinstance(e, ValueError) else "Kesalahan di server.")
            print(repr(e))
    finally:
        src.unlink(missing_ok=True)
        job["finished"] = time.time()

def cleanup():
    while True:
        for k, j in list(JOBS.items()):
            if j.get("finished") and time.time() - j["finished"] > TTL:
                shutil.rmtree(ROOT / k, ignore_errors=True); JOBS.pop(k, None)
        time.sleep(60)
threading.Thread(target=cleanup, daemon=True).start()

@app.get("/health")
def health():
    return {"ok": bool(shutil.which("ffmpeg"))}

@app.post("/jobs")
def create(file: UploadFile = File(...), size: str = Form("1080x1920"), fit: str = Form("contain"),
           fps: int = Form(30), smooth: bool = Form(False), mbps: int = Form(14), sharp: float = Form(0)):
    if size not in SIZES or fit not in ("contain", "cover") or fps not in (30, 60) or mbps not in (8, 14, 20) or not 0 <= sharp <= 1:
        raise HTTPException(400, "Pengaturan tidak valid.")
    if sum(j["status"] in ("queued", "processing") for j in JOBS.values()) >= MAX_QUEUE:
        raise HTTPException(429, "Server sedang penuh. Coba lagi sebentar.")
    job_id = uuid.uuid4().hex
    folder = ROOT / job_id; folder.mkdir()
    src = folder / "input"
    try:
        total = 0
        with open(src, "wb") as f:
            while chunk := file.file.read(1 << 20):
                total += len(chunk)
                if total > MAX_MB << 20:
                    raise HTTPException(413, f"Ukuran maksimal {MAX_MB} MB.")
                f.write(chunk)
        info = probe(src)
        limit = MAX_SMOOTH_SECONDS if smooth and fps == 60 and info["fps"] < 59.5 else MAX_SECONDS
        if info["duration"] > limit:
            raise HTTPException(400, f"Durasi maksimal untuk mode ini {limit} detik.")
    except (ValueError, HTTPException) as e:
        shutil.rmtree(folder, ignore_errors=True)
        raise e if isinstance(e, HTTPException) else HTTPException(400, str(e))
    w, h = map(int, size.split("x"))
    JOBS[job_id] = {"status": "queued", "progress": 0, "notes": [], "info": info, "mbps": mbps}
    pool.submit(run, job_id, src, dict(width=w, height=h, fit=fit, fps=fps, smooth=smooth, sharp=sharp))
    return {"id": job_id}

def get_job(job_id):
    if job_id not in JOBS:
        raise HTTPException(404, "Proses tidak ditemukan.")
    return JOBS[job_id]

@app.get("/jobs/{job_id}")
def status(job_id: str):
    j = get_job(job_id)
    return {k: j.get(k) for k in ("status", "progress", "notes", "error")}

@app.get("/jobs/{job_id}/file")
def download(job_id: str):
    if get_job(job_id)["status"] != "done":
        raise HTTPException(409, "Belum selesai.")
    return FileResponse(ROOT / job_id / "out.mp4", media_type="video/mp4")

@app.delete("/jobs/{job_id}")
def cancel(job_id: str):
    j = get_job(job_id)
    j["status"] = "cancelled"; j["finished"] = time.time()
    if j.get("proc"):
        j["proc"].kill()
    return {"ok": True}
