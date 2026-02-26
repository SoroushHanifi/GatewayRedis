# ============================================================
# celery_config.py - تنظیمات Celery
# ============================================================

from celery import Celery

celery_app = Celery(
    'llm_gateway',
    broker='redis://localhost:6379/0',
    backend='redis://localhost:6379/1',
    include=['tasks']
)

# تنظیمات Celery
celery_app.conf.update(
    task_serializer='json',
    accept_content=['json'],
    result_serializer='json',
    timezone='Asia/Tehran',
    enable_utc=True,
    task_track_started=True,
    task_time_limit=120,  # حداکثر 2 دقیقه برای هر تسک
    worker_prefetch_multiplier=1,  # فقط یک تسک در هر زمان (سریالی)
    worker_max_tasks_per_child=50,
)