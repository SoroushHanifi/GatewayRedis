# main.py Gateway Service
from fastapi import FastAPI, HTTPException
from pydantic import BaseModel
from celery.result import AsyncResult
import uuid

app = FastAPI(title="LLM Gateway Service")

# مدل ورودی
class PredictionRequest(BaseModel):
    messages: str
    model: str = "llama-model"
    temperature: float = 0.1
    max_tokens: int = 10

class PredictionResponse(BaseModel):
    task_id: str
    status: str
    message: str

class ResultResponse(BaseModel):
    task_id: str
    status: str
    result: dict = None
    error: str = None


@app.post("/predict", response_model=PredictionResponse)
async def predict(request: PredictionRequest):
    """
    درخواست را به صف اضافه می‌کند
    """
    from tasks import process_llm_request
    
    task = process_llm_request.delay(
        messages=request.messages,
        model=request.model,
        temperature=request.temperature,
        max_tokens=request.max_tokens
    )
    
    return PredictionResponse(
        task_id=task.id,
        status="queued",
        message="درخواست شما در صف قرار گرفت"
    )


@app.get("/result/{task_id}", response_model=ResultResponse)
async def get_result(task_id: str):
    """
    نتیجه را با task_id دریافت می‌کند
    """
    from celery_config import celery_app
    
    task = AsyncResult(task_id, app=celery_app)
    
    if task.ready():
        if task.successful():
            return ResultResponse(
                task_id=task_id,
                status="completed",
                result=task.result
            )
        else:
            return ResultResponse(
                task_id=task_id,
                status="failed",
                error=str(task.info)
            )
    
    return ResultResponse(
        task_id=task_id,
        status="processing"
    )


@app.get("/health")
async def health_check():
    """
    بررسی سلامت سرویس
    """
    from celery_config import celery_app
    
    try:
        # بررسی اتصال به Redis
        celery_app.broker_connection().ensure_connection(max_retries=3)
        return {"status": "healthy", "redis": "connected"}
    except Exception as e:
        return {"status": "unhealthy", "error": str(e)}


if __name__ == "__main__":
    import uvicorn
    uvicorn.run(app, host="0.0.0.0", port=8000)




# ============================================================
# requirements.txt
# ============================================================

# fastapi==0.104.1
# uvicorn[standard]==0.24.0
# celery==5.3.4
# redis==5.0.1
# requests==2.31.0
# pydantic==2.5.0


# ============================================================
# docker-compose.yml - برای راه‌اندازی آسان
# ============================================================

# version: '3.8'
# 
# services:
#   redis:
#     image: redis:7-alpine
#     ports:
#       - "6379:6379"
#     volumes:
#       - redis_data:/data
# 
#   gateway:
#     build: .
#     ports:
#       - "8000:8000"
#     depends_on:
#       - redis
#     environment:
#       - REDIS_URL=redis://redis:6379
#     command: uvicorn main:app --host 0.0.0.0 --port 8000
# 
#   celery_worker:
#     build: .
#     depends_on:
#       - redis
#     environment:
#       - REDIS_URL=redis://redis:6379
#     command: celery -A celery_config worker --loglevel=info --concurrency=1
# 
# volumes:
#   redis_data: 