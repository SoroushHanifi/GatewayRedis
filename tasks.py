# ============================================================
# tasks.py - تسک‌های Celery
# ============================================================

from celery_config import celery_app
import requests
import logging

logger = logging.getLogger(__name__)

# آدرس سرویس داخلی LLM (بدون دسترسی از اینترنت)
LLM_SERVICE_URL = "http://193.162.129.7:8002/predict"

@celery_app.task(bind=True, max_retries=3)
def process_llm_request(self, messages: str, model: str, temperature: float, max_tokens: int):
    """
    ارسال درخواست به سرویس LLM
    این تسک دونه دونه اجرا می‌شود (به خاطر worker_prefetch_multiplier=1)
    """
    try:
        logger.info(f"Processing request for message: {messages[:50]}...")
        
        payload = {
            "messages": messages,
            "model": model,
            "temperature": temperature,
            "max_tokens": max_tokens
        }
        
        headers = {
            'Content-Type': 'application/json',
            'Accept': '*/*',
            'Connection': 'keep-alive'
        }
        
        # ارسال درخواست به سرویس LLM با timeout
        response = requests.post(
            LLM_SERVICE_URL,
            json=payload,
            headers=headers,
            timeout=60  # 60 ثانیه timeout
        )
        
        response.raise_for_status()
        result = response.json()
        
        logger.info(f"Successfully processed request")
        return {
            "status": "success",
            "prediction": result,
            "message": messages
        }
        
    except requests.exceptions.Timeout:
        logger.error("Request timeout")
        # retry با تاخیر 10 ثانیه
        raise self.retry(countdown=10, exc=Exception("Timeout"))
        
    except requests.exceptions.RequestException as e:
        logger.error(f"Request failed: {str(e)}")
        # retry با تاخیر 5 ثانیه
        raise self.retry(countdown=5, exc=e)
        
    except Exception as e:
        logger.error(f"Unexpected error: {str(e)}")
        return {
            "status": "error",
            "error": str(e),
            "message": messages
        }
