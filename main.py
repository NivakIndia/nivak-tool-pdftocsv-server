import os
import uuid
import shutil
import tempfile
import traceback
import json
from datetime import datetime, timedelta
from typing import Optional

from fastapi import FastAPI, UploadFile, File, HTTPException, Request, Depends, Header
from fastapi.responses import JSONResponse, FileResponse
from fastapi.middleware.cors import CORSMiddleware
from pydantic import BaseModel
from slowapi import Limiter, _rate_limit_exceeded_handler
from slowapi.util import get_remote_address
from slowapi.errors import RateLimitExceeded
from dotenv import load_dotenv
from itsdangerous import TimestampSigner, BadSignature
from loguru import logger
import redis
import clamd  # python-clamd
from celery.result import AsyncResult

load_dotenv()


REDIS_URL = os.getenv("REDIS_URL", "redis://localhost:6379/0")
CELERY_BROKER_URL = os.getenv("CELERY_BROKER_URL", "redis://localhost:6379/1")
CELERY_RESULT_BACKEND = os.getenv("CELERY_RESULT_BACKEND", "redis://localhost:6379/2")
CLAMD_HOST = os.getenv("CLAMD_HOST", "localhost")
CLAMD_PORT = int(os.getenv("CLAMD_PORT", "3310"))
MAX_UPLOAD = int(os.getenv("MAX_UPLOAD_SIZE_BYTES", "52428800"))  # default 50MB
OUTPUT_FILE_TTL = int(os.getenv("OUTPUT_FILE_TTL_SECONDS", "3600"))  # 1 hour
API_KEYS = [k.strip() for k in os.getenv("API_KEYS", "demo-key-12345").split(",") if k.strip()]
RATE_LIMIT = os.getenv("RATE_LIMIT", "60/minute")


redis_client = redis.Redis.from_url(REDIS_URL, decode_responses=True)

signer = TimestampSigner(os.getenv("SIGNER_SECRET", "super-secret-sign-key"))

logger.remove()
logger.add("logs/nivak_app.log", rotation="10 MB", retention="7 days",
           format="<green>{time:YYYY-MM-DD HH:mm:ss}</green> | <level>{level}</level> | {message} | {file}:{line}")

app = FastAPI()
app.add_middleware(
    CORSMiddleware, allow_origins=["*"], allow_credentials=True, allow_methods=["*"], allow_headers=["*"]
)

limiter = Limiter(key_func=get_remote_address)
app.state.limiter = limiter
app.add_exception_handler(RateLimitExceeded, _rate_limit_exceeded_handler)

from tasks import celery_app

async def verify_api_key(x_api_key: Optional[str] = Header(None)):
    if not x_api_key or x_api_key not in API_KEYS:
        raise HTTPException(status_code=401, detail="Invalid or missing API key")
    return x_api_key

@app.middleware("http")
async def max_upload_middleware(request: Request, call_next):
    try:
        cl = request.headers.get("content-length")
        if cl:
            if int(cl) > MAX_UPLOAD:
                return JSONResponse(status_code=413, content={"detail": "Upload too large"})
        response = await call_next(request)
        return response
    except Exception as e:
        logger.exception(f"Middleware error: {e}")
        raise

def scan_file_for_viruses(path: str) -> dict:
    try:
        cd = clamd.ClamdNetworkSocket(CLAMD_HOST, CLAMD_PORT, timeout=int(os.getenv("CLAMD_TIMEOUT", 10)))
        res = cd.scan(path)
        logger.debug(f"clamd scan result: {res}")
        return res or {}
    except Exception as e:
        logger.warning(f"Clamd network socket failed: {e}. Falling back to clamscan binary if available.")
        try:
            import subprocess
            proc = subprocess.run(["clamscan", path], capture_output=True, text=True, timeout=60)
            stdout = proc.stdout
            logger.debug(f"clamscan output: {stdout}")
            if "Infected files: 0" in stdout:
                return {path: ("OK", None)}
            if "FOUND" in stdout:
                return {path: ("FOUND", "clamscan-detected")}
            return {path: ("OK", None)}
        except Exception as ex:
            logger.exception("Both clamd and clamscan failed", ex)
            raise HTTPException(status_code=500, detail="Antivirus scan unavailable")

@app.get("/ping")
async def ping():
    return {"status": "ok", "time": datetime.utcnow().isoformat()}

@app.post("/upload")
@limiter.limit(RATE_LIMIT)
async def upload_pdf(request: Request, file: UploadFile = File(...), api_key: str = Depends(verify_api_key)):
    if file.content_type != "application/pdf":
        raise HTTPException(status_code=400, detail="Invalid file type. Only PDF files are accepted.")

    tmp_dir = tempfile.gettempdir()
    uid = uuid.uuid4().hex
    tmp_filename = f"nivak_upload_{uid}.pdf"
    tmp_path = os.path.join(tmp_dir, tmp_filename)

    # save to disk with manual streaming to also measure size
    total_written = 0
    CHUNK = 1024 * 1024
    try:
        with open(tmp_path, "wb") as out_f:
            while True:
                chunk = await file.read(CHUNK)
                if not chunk:
                    break
                out_f.write(chunk)
                total_written += len(chunk)
                if total_written > MAX_UPLOAD:
                    out_f.close()
                    os.remove(tmp_path)
                    raise HTTPException(status_code=413, detail="Upload too large")
    except HTTPException:
        raise
    except Exception as e:
        logger.exception(f"Error saving uploaded file: {e}")
        raise HTTPException(status_code=500, detail="Failed to save uploaded file.")

    try:
        scan_res = scan_file_for_viruses(tmp_path)
        for p, stat in scan_res.items():
            if isinstance(stat, tuple) and stat[0] == "FOUND":
                logger.warning(f"Virus detected in upload: {stat} file={tmp_path}")
                os.remove(tmp_path)
                raise HTTPException(status_code=400, detail=f"File infected: {stat[1]}")
    except HTTPException:
        raise
    except Exception as e:
        logger.exception("Antivirus scanning failed")
        os.remove(tmp_path)
        raise HTTPException(status_code=500, detail="Antivirus scanning failed")

    try:
        job = celery_app.send_task("tasks.convert_pdf_to_xlsx", args=[tmp_path], kwargs={"output_ttl": OUTPUT_FILE_TTL})
        meta = {
            "original_name": file.filename,
            "tmp_path": tmp_path,
            "job_id": job.id,
            "created": datetime.utcnow().isoformat()
        }
        redis_client.hset(f"job:{job.id}", mapping=meta)
        redis_client.expire(f"job:{job.id}", OUTPUT_FILE_TTL + 600)  
        logger.info(f"Enqueued job {job.id} for file {tmp_path}")
        return {"job_id": job.id, "status_url": f"/status/{job.id}"}
    except Exception as e:
        logger.exception("Failed to enqueue conversion task")
        if os.path.exists(tmp_path):
            os.remove(tmp_path)
        raise HTTPException(status_code=500, detail="Failed to enqueue conversion task")

@app.get("/status/{job_id}")
@limiter.limit(RATE_LIMIT)
async def status(request: Request, job_id: str, api_key: str = Depends(verify_api_key)):
    try:
        # 1) Check Redis custom storage first
        redis_key = f"job:{job_id}:result"
        redis_result = redis_client.hgetall(redis_key)

        if redis_result:
            token = signer.sign(job_id).decode()
            return {
                "job_id": job_id,
                "state": "SUCCESS",
                "result": redis_result,
                "download_url": f"/download/{job_id}?token={token}"
            }

        # 2) Fall back to Celery state only
        res = AsyncResult(job_id, app=celery_app)
        print(res.state)
        return {
            "job_id": job_id,
            "state": res.state
        }

    except Exception:
        logger.exception("Status check error")
        raise HTTPException(status_code=500, detail="Failed to retrieve status")


# Endpoint: download file by job_id (requires token + api_key)
@app.get("/download/{job_id}")
@limiter.limit(RATE_LIMIT)
async def download(request: Request, job_id: str, token: str, api_key: str = Depends(verify_api_key)):
    # validate token
    try:
        signer.unsign(token, max_age=OUTPUT_FILE_TTL)
    except BadSignature:
        raise HTTPException(status_code=401, detail="Invalid or expired download token")

    # get mapping from redis
    meta = redis_client.hgetall(f"job:{job_id}")
    print(meta)
    if not meta:
        raise HTTPException(status_code=404, detail="Job metadata not found or expired")

    # Get Celery result to fetch output path
    res = AsyncResult(job_id, app=celery_app)
    if res.state != "SUCCESS":
        raise HTTPException(status_code=400, detail=f"Job not ready: {res.state}")

    result = res.result
    output_path = result.get("output_path")
    out_name = result.get("file_name") or os.path.basename(output_path)

    if not output_path or not os.path.exists(output_path):
        raise HTTPException(status_code=404, detail="Output file missing (expired or cleaned)")

    # Set content-type and return FileResponse
    logger.info(f"Serving download for job {job_id} file {output_path}")
    return FileResponse(path=output_path, filename=out_name, media_type="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet")
