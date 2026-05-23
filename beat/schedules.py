"""Celery Beat periodic task schedules.

Celery Beat is a scheduler that sends tasks to the queue at configured times.
Run alongside a worker: celery -A celery_app beat --loglevel=info

Schedule types:
- crontab: cron-style scheduling
- timedelta / float: run every N seconds
- solar: sunrise/sunset based (requires lat/lng)
"""
from celery.schedules import crontab
from celery_app import app

app.conf.beat_schedule = {
    # ──────────────── Health & Monitoring ────────────────
    "health-check-every-minute": {
        "task": "tasks.monitoring.health_check",
        "schedule": 60.0,  # every 60 seconds
        "options": {"queue": "monitoring", "expires": 55},
    },

    # ──────────────── Daily Maintenance ──────────────────
    "cleanup-expired-sessions": {
        "task": "tasks.monitoring.cleanup_sessions",
        "schedule": crontab(hour=2, minute=0),          # 2:00 AM UTC daily
        "options": {"queue": "default"},
    },

    "send-daily-report": {
        "task": "tasks.monitoring.daily_report",
        "schedule": crontab(hour=7, minute=0, day_of_week="mon-fri"),  # 7AM weekdays
        "options": {"queue": "email"},
    },

    # ──────────────── Weekly Tasks ────────────────────────
    "weekly-data-cleanup": {
        "task": "tasks.monitoring.cleanup_sessions",
        "schedule": crontab(hour=3, minute=0, day_of_week="sunday"),
        "options": {"queue": "pipeline"},
    },

    # ──────────────── Monthly Tasks ───────────────────────
    "monthly-report": {
        "task": "tasks.monitoring.daily_report",
        "schedule": crontab(day_of_month=1, hour=6, minute=0),  # 1st of month at 6AM
        "options": {"queue": "pipeline"},
    },

    # ──────────────── Pipeline Schedules ─────────────────
    "hourly-data-sync": {
        "task": "tasks.data_pipeline.extract_data",
        "schedule": crontab(minute=0),  # top of every hour
        "args": ("primary_db",),
        "kwargs": {"filters": {"status": "pending"}},
        "options": {"queue": "pipeline"},
    },
}

# Optional: more granular approach using on_after_configure
@app.on_after_configure.connect
def setup_periodic_tasks(sender, **kwargs):
    """Alternative: programmatically add periodic tasks."""
    # Run health check every 60 seconds
    sender.add_periodic_task(
        60.0,
        "tasks.monitoring.health_check",
        name="health-check-periodic",
    )


if __name__ == "__main__":
    print("Celery Beat schedules configured:")
    for task_name, config in app.conf.beat_schedule.items():
        schedule = config["schedule"]
        if isinstance(schedule, float):
            schedule_str = f"every {schedule}s"
        else:
            schedule_str = str(schedule)
        print(f"  {task_name}: {config['task']} — {schedule_str}")
