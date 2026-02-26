# ============================================================
# tasks.py - تسک‌های Celery برای سرویس classify
# ============================================================

from celery_config import celery_app
from storage import update_request_result, update_request_error
import requests
import logging
import time

logger = logging.getLogger(__name__)

# آدرس سرویس داخلی LLM
LLM_SERVICE_URL = "http://193.162.129.7:8002/classify"

HEADERS = {
    'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64; rv:148.0) Gecko/20100101 Firefox/148.0',
    'Accept': 'application/json',
    'Accept-Language': 'en-US,en;q=0.9',
    'Content-Type': 'application/json',
    'Connection': 'keep-alive',
    'Pragma': 'no-cache',
    'Cache-Control': 'no-cache',
}


@celery_app.task(bind=True, max_retries=3)
def process_classify_request(
    self,
    request_id: str,
    message: str,
    mode: str,
    model: str,
    temperature: float,
):
    """
    ارسال درخواست به سرویس classify و ذخیره نتیجه در Redis
    """
    start_time = time.time()

    try:
        logger.info(f"[{request_id}] Processing classify for: {message[:60]}...")

        payload = {
            "message": message,
            "mode": mode,
            "model": model,
            "temperature": temperature,
        }

        response = requests.post(
            LLM_SERVICE_URL,
            json=payload,
            headers=HEADERS,
            timeout=60,
        )
        response.raise_for_status()
        result = response.json()

        duration_ms = (time.time() - start_time) * 1000
        update_request_result(request_id, result, duration_ms)

        logger.info(f"[{request_id}] Completed in {duration_ms:.0f}ms")
        return {"status": "success", "request_id": request_id, "result": result}

    except requests.exceptions.Timeout:
        duration_ms = (time.time() - start_time) * 1000
        error_msg = "Request timeout after 60s"
        logger.error(f"[{request_id}] {error_msg}")
        update_request_error(request_id, error_msg, duration_ms)
        raise self.retry(countdown=10, exc=Exception(error_msg))

    except requests.exceptions.RequestException as e:
        duration_ms = (time.time() - start_time) * 1000
        error_msg = f"HTTP error: {str(e)}"
        logger.error(f"[{request_id}] {error_msg}")
        update_request_error(request_id, error_msg, duration_ms)
        raise self.retry(countdown=5, exc=e)

    except Exception as e:
        duration_ms = (time.time() - start_time) * 1000
        error_msg = f"Unexpected error: {str(e)}"
        logger.error(f"[{request_id}] {error_msg}")
        update_request_error(request_id, error_msg, duration_ms)
        return {"status": "error", "request_id": request_id, "error": error_msg}