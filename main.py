# ============================================================
# main.py - Gateway Service برای سرویس Classify
# ============================================================

from fastapi import FastAPI, HTTPException, Query
from pydantic import BaseModel
from celery.result import AsyncResult
from typing import Optional
from storage import save_request, get_request, list_requests, count_requests

app = FastAPI(
    title="LLM Classify Gateway",
    description="Gateway برای سرویس classify با ذخیره‌سازی کامل درخواست‌ها در Redis",
    version="2.0.0",
)


# ─── مدل‌های ورودی/خروجی ─────────────────────────────────

class ClassifyRequest(BaseModel):
    message: str
    mode: str = "mode2"
    model: str = "string"
    temperature: float = 0.1

class ClassifyResponse(BaseModel):
    request_id: str
    task_id: str
    status: str
    message: str

class TaskStatusResponse(BaseModel):
    task_id: str
    request_id: Optional[str] = None
    status: str
    result: Optional[dict] = None
    error: Optional[str] = None

class RequestLogItem(BaseModel):
    request_id: str
    created_at: str
    status: str
    input: Optional[dict] = None
    output: Optional[dict] = None
    error: Optional[str] = None
    duration_ms: Optional[float] = None

class RequestListResponse(BaseModel):
    total: int
    skip: int
    limit: int
    items: list[dict]


# ─── Endpoints اصلی ──────────────────────────────────────

@app.post("/classify", response_model=ClassifyResponse, tags=["Gateway"])
async def classify(request: ClassifyRequest):
    """
    درخواست classify را در صف قرار می‌دهد و request_id + task_id برمی‌گرداند.
    ورودی و خروجی در Redis ذخیره می‌شود.
    """
    from tasks import process_classify_request

    # ذخیره درخواست در Redis (با وضعیت pending)
    request_id = save_request(
        message=request.message,
        mode=request.mode,
        model=request.model,
        temperature=request.temperature,
    )

    # ارسال به صف Celery
    task = process_classify_request.delay(
        request_id=request_id,
        message=request.message,
        mode=request.mode,
        model=request.model,
        temperature=request.temperature,
    )

    return ClassifyResponse(
        request_id=request_id,
        task_id=task.id,
        status="queued",
        message="درخواست در صف قرار گرفت",
    )


@app.get("/task/{task_id}", response_model=TaskStatusResponse, tags=["Gateway"])
async def get_task_status(task_id: str):
    """وضعیت اجرای یک تسک را با task_id برمی‌گرداند"""
    from celery_config import celery_app

    task = AsyncResult(task_id, app=celery_app)

    if task.ready():
        if task.successful():
            return TaskStatusResponse(
                task_id=task_id,
                request_id=task.result.get("request_id"),
                status="completed",
                result=task.result,
            )
        else:
            return TaskStatusResponse(
                task_id=task_id,
                status="failed",
                error=str(task.info),
            )

    return TaskStatusResponse(task_id=task_id, status="processing")


# ─── Endpoints مشاهده لاگ‌ها ─────────────────────────────

@app.get("/requests", response_model=RequestListResponse, tags=["Logs"])
async def get_all_requests(
    skip: int = Query(0, ge=0, description="تعداد رکورد برای رد شدن"),
    limit: int = Query(50, ge=1, le=500, description="تعداد رکورد برای دریافت"),
):
    """
    لیست همه درخواست‌های ذخیره‌شده را برمی‌گرداند (جدیدترین اول).
    برای مطالعه و بررسی تاریخچه کامل.
    """
    items = list_requests(skip=skip, limit=limit)
    total = count_requests()
    return RequestListResponse(total=total, skip=skip, limit=limit, items=items)


@app.get("/requests/{request_id}", tags=["Logs"])
async def get_single_request(request_id: str):
    """
    جزئیات کامل یک درخواست خاص را با request_id برمی‌گرداند.
    شامل ورودی، خروجی، وضعیت و زمان پردازش.
    """
    data = get_request(request_id)
    if not data:
        raise HTTPException(status_code=404, detail="درخواست پیدا نشد")
    return data


@app.get("/requests/filter/status/{status}", tags=["Logs"])
async def filter_by_status(
    status: str,
    skip: int = Query(0, ge=0),
    limit: int = Query(50, ge=1, le=500),
):
    """
    فیلتر درخواست‌ها بر اساس وضعیت: pending | completed | failed
    """
    all_items = list_requests(skip=0, limit=count_requests())
    filtered = [item for item in all_items if item.get("status") == status]
    total = len(filtered)
    return RequestListResponse(
        total=total,
        skip=skip,
        limit=limit,
        items=filtered[skip: skip + limit],
    )


# ─── Health Check ─────────────────────────────────────────

@app.get("/health", tags=["System"])
async def health_check():
    """بررسی سلامت سرویس و اتصال به Redis"""
    from celery_config import celery_app
    import redis

    results = {}

    # بررسی Redis Celery
    try:
        celery_app.broker_connection().ensure_connection(max_retries=2)
        results["redis_celery"] = "connected"
    except Exception as e:
        results["redis_celery"] = f"error: {str(e)}"

    # بررسی Redis لاگ‌ها
    try:
        r = redis.Redis(host='localhost', port=6379, db=2)
        r.ping()
        results["redis_logs"] = "connected"
        results["total_requests_logged"] = count_requests()
    except Exception as e:
        results["redis_logs"] = f"error: {str(e)}"

    overall = "healthy" if all("error" not in str(v) for v in results.values()) else "degraded"
    return {"status": overall, **results}


if __name__ == "__main__":
    import uvicorn
    uvicorn.run(app, host="0.0.0.0", port=8000, reload=False)