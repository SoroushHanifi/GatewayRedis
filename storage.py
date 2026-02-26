# ============================================================
# storage.py - ذخیره‌سازی همه درخواست‌ها و پاسخ‌ها در Redis
# ============================================================

import redis
import json
import uuid
from datetime import datetime
from typing import Optional

# Redis DB 2 برای ذخیره لاگ‌ها (جدا از Celery)
redis_client = redis.Redis(host='localhost', port=6379, db=2, decode_responses=True)

# کلیدها
REQUESTS_LIST_KEY = "gateway:requests"       # لیست مرتب همه ID‌ها
REQUEST_KEY_PREFIX = "gateway:request:"      # هش هر درخواست
MAX_REQUESTS = 10_000                        # حداکثر تعداد نگهداری


def save_request(
    message: str,
    mode: str,
    model: str,
    temperature: float,
) -> str:
    """درخواست جدید رو در Redis ذخیره می‌کنه و request_id برمی‌گردونه"""
    request_id = str(uuid.uuid4())
    now = datetime.utcnow().isoformat()

    data = {
        "request_id": request_id,
        "created_at": now,
        "status": "pending",
        "input": json.dumps({
            "message": message,
            "mode": mode,
            "model": model,
            "temperature": temperature,
        }, ensure_ascii=False),
        "output": "",
        "error": "",
        "duration_ms": "",
    }

    pipe = redis_client.pipeline()
    pipe.hset(f"{REQUEST_KEY_PREFIX}{request_id}", mapping=data)
    # اضافه به اول لیست (جدیدترین اول)
    pipe.lpush(REQUESTS_LIST_KEY, request_id)
    # برش لیست تا MAX_REQUESTS
    pipe.ltrim(REQUESTS_LIST_KEY, 0, MAX_REQUESTS - 1)
    pipe.execute()

    return request_id


def update_request_result(
    request_id: str,
    output: dict,
    duration_ms: float,
):
    """بعد از دریافت پاسخ، نتیجه رو آپدیت می‌کنه"""
    redis_client.hset(f"{REQUEST_KEY_PREFIX}{request_id}", mapping={
        "status": "completed",
        "output": json.dumps(output, ensure_ascii=False),
        "duration_ms": str(round(duration_ms, 2)),
    })


def update_request_error(request_id: str, error: str, duration_ms: float):
    """در صورت خطا، وضعیت رو آپدیت می‌کنه"""
    redis_client.hset(f"{REQUEST_KEY_PREFIX}{request_id}", mapping={
        "status": "failed",
        "error": error,
        "duration_ms": str(round(duration_ms, 2)),
    })


def get_request(request_id: str) -> Optional[dict]:
    """یک درخواست خاص رو برمی‌گردونه"""
    data = redis_client.hgetall(f"{REQUEST_KEY_PREFIX}{request_id}")
    if not data:
        return None
    return _deserialize(data)


def list_requests(skip: int = 0, limit: int = 50) -> list[dict]:
    """لیست درخواست‌ها رو با صفحه‌بندی برمی‌گردونه (جدیدترین اول)"""
    ids = redis_client.lrange(REQUESTS_LIST_KEY, skip, skip + limit - 1)
    results = []
    for rid in ids:
        data = redis_client.hgetall(f"{REQUEST_KEY_PREFIX}{rid}")
        if data:
            results.append(_deserialize(data))
    return results


def count_requests() -> int:
    """تعداد کل درخواست‌های ذخیره‌شده"""
    return redis_client.llen(REQUESTS_LIST_KEY)


def _deserialize(data: dict) -> dict:
    """فیلدهای JSON رو parse می‌کنه"""
    for field in ("input", "output"):
        if data.get(field):
            try:
                data[field] = json.loads(data[field])
            except (json.JSONDecodeError, TypeError):
                pass
    if data.get("duration_ms"):
        try:
            data["duration_ms"] = float(data["duration_ms"])
        except ValueError:
            pass
    return data