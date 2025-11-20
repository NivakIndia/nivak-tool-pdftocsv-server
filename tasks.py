import os
import shutil
import tempfile
import traceback
from celery import Celery
from datetime import datetime
import pandas as pd
from tabula.io import read_pdf
from loguru import logger
import redis

from dotenv import load_dotenv
load_dotenv()

CELERY_BROKER_URL = os.getenv("CELERY_BROKER_URL", "redis://localhost:6379/1")
CELERY_RESULT_BACKEND = os.getenv("CELERY_RESULT_BACKEND", "redis://localhost:6379/2")
REDIS_URL = os.getenv("REDIS_URL", "redis://localhost:6379/0")

celery_app = Celery("nivak_tasks", broker=CELERY_BROKER_URL, backend=CELERY_RESULT_BACKEND)
redis_client = redis.Redis.from_url(REDIS_URL, decode_responses=True)


logger.remove()
logger.add("logs/nivak_worker.log", rotation="10 MB", retention="7 days",
           format="<green>{time:YYYY-MM-DD HH:mm:ss}</green> | <level>{level}</level> | {message} | {file}:{line}")

@celery_app.task(bind=True, name="tasks.convert_pdf_to_xlsx", acks_late=True, autoretry_for=(Exception,), retry_backoff=True, retry_kwargs={"max_retries": 3})
def convert_pdf_to_xlsx(self, input_pdf_path: str, output_ttl: int = 3600) -> dict:
    """
    Celery task to convert PDF -> XLSX using tabula-py.
    Returns: {output_path, file_name, sheets}
    """
    logger.info(f"Task started convert {input_pdf_path}")
    try:
        if not os.path.exists(input_pdf_path):
            raise FileNotFoundError("Input PDF missing")

        tables = read_pdf(input_pdf_path, pages='all', multiple_tables=True)
        if not tables or len(tables) == 0:
            # cleanup input
            os.remove(input_pdf_path)
            return {"message": "No tables found", "sheets": 0, "output_path": None}

        
        out_base = os.path.splitext(os.path.basename(input_pdf_path))[0]
        out_path = os.path.join(tempfile.gettempdir(), f"{out_base}.xlsx")

        with pd.ExcelWriter(out_path, engine="openpyxl") as writer:
            for i, table in enumerate(tables):
                sheet_name = f"Table_{i+1}"
                table.to_excel(writer, sheet_name=sheet_name, index=False)

        
        try:
            os.remove(input_pdf_path)
        except Exception:
            logger.warning("Failed to delete input PDF after conversion")

        job_id = self.request.id
        meta = {
            "output_path": out_path,
            "file_name": os.path.basename(out_path),
            "sheets": len(tables),
            "completed_at": datetime.utcnow().isoformat()
        }
        redis_client.hset(f"job:{job_id}:result", mapping=meta)
        redis_client.expire(f"job:{job_id}:result", output_ttl)

        redis_client.hset(f"job:{job_id}", mapping={"output_path": out_path, "file_name": os.path.basename(out_path)})
        redis_client.expire(f"job:{job_id}", output_ttl)

        logger.info(f"Task finished {job_id}, output {out_path}")
        return {"output_path": out_path, "file_name": os.path.basename(out_path), "sheets": len(tables)}
    except Exception as e:
        logger.exception(f"Conversion failed: {e}")
        try:
            if os.path.exists(input_pdf_path):
                os.remove(input_pdf_path)
        except Exception:
            logger.warning("Failed to clean input file on error")
        raise
