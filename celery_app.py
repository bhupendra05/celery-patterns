"""Celery application configuration.

Production-ready settings with:
- Redis as broker and result backend
- JSON serialization (safer than pickle)
- Late acknowledgment (tasks requeued on worker crash)
- Prefetch multiplier = 1 (fair distribution)
- Task result expiry
"""
from celery import Celery
import os

BROKER_URL = os.getenv("CELERY_BROKER_URL", "redis://localhost:6379/0")
RESULT_BACKEND = os.getenv("CELERY_RESULT_BACKEND", "redis://localhost:6379/1")

app = Celery("tasks", broker=BROKER_URL, backend=RESULT_BACKEND)

app.conf.update(
    # Serialization — use JSON (safer than default pickle)
    task_serializer="json",
    result_serializer="json",
    accept_content=["json"],

    # Timezone
    timezone="UTC",
    enable_utc=True,

    # Task behavior
    task_track_started=True,           # STARTED state reported to backend
    task_acks_late=True,               # Ack after task completes (safer)
    task_reject_on_worker_lost=True,   # Requeue on worker crash
    worker_prefetch_multiplier=1,      # Fair: one task per worker at a time

    # Results
    result_expires=3600,               # Delete results after 1 hour

    # Timeouts
    task_soft_time_limit=300,          # Raises SoftTimeLimitExceeded after 5min
    task_time_limit=360,               # Hard kill after 6min

    # Retries
    task_max_retries=3,

    # Routing (optional — send to specific queues by task name)
    task_routes={
        "tasks.email_tasks.*": {"queue": "email"},
        "tasks.data_pipeline.*": {"queue": "pipeline"},
        "tasks.monitoring.*": {"queue": "monitoring"},
    },

    # Queue definitions
    task_default_queue="default",
    task_create_missing_queues=True,
)

# Auto-discover tasks in all tasks/*.py files
app.autodiscover_tasks(["tasks"])
