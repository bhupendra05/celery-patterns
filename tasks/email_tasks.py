"""Email tasks with retry logic, bulk sending, and result tracking.

Patterns demonstrated:
- Exponential backoff retry
- Task state management (STARTED, SUCCESS, FAILURE)
- Canvas group for parallel execution
- Shared_task vs app.task
"""
import time
import random
from typing import List, Dict, Any, Optional
from celery import group, shared_task
from celery.utils.log import get_task_logger
from celery_app import app

logger = get_task_logger(__name__)


# ─────────────────────────── Single Email ──────────────────────────────

@app.task(
    bind=True,
    max_retries=3,
    default_retry_delay=60,
    name="tasks.email_tasks.send_welcome_email",
    queue="email",
)
def send_welcome_email(self, user_id: int, email: str, name: str) -> Dict[str, Any]:
    """Send a welcome email to a newly registered user.

    Uses bind=True to access self (the task instance) for:
    - self.retry() — schedule a retry
    - self.request.retries — how many times we've retried
    - self.update_state() — report custom progress

    Retry policy: 60s, 120s, 240s (exponential via countdown)
    """
    logger.info(f"Sending welcome email to {email} (attempt {self.request.retries + 1}/4)")

    self.update_state(state="STARTED", meta={"email": email, "status": "Connecting to SMTP"})

    try:
        # Simulate potential transient failure
        if random.random() < 0.1:  # 10% failure rate for demo
            raise ConnectionError("SMTP connection refused")

        # Simulate email send
        time.sleep(0.3)
        self.update_state(state="STARTED", meta={"email": email, "status": "Email sent"})

        result = {
            "status": "sent",
            "to": email,
            "user_id": user_id,
            "template": "welcome",
            "message_id": f"msg_{user_id}_{int(time.time())}",
        }
        logger.info(f"Welcome email sent to {email}")
        return result

    except Exception as exc:
        logger.warning(f"Failed to send email to {email}: {exc}. Retrying...")
        # Exponential backoff: 60s, 120s, 240s
        raise self.retry(
            exc=exc,
            countdown=60 * (2 ** self.request.retries),
        )


@app.task(
    bind=True,
    max_retries=5,
    name="tasks.email_tasks.send_password_reset",
    queue="email",
)
def send_password_reset(self, email: str, reset_token: str) -> Dict[str, Any]:
    """Send password reset email with short TTL."""
    logger.info(f"Sending password reset to {email}")
    time.sleep(0.2)
    return {
        "status": "sent",
        "to": email,
        "expires_in_minutes": 15,
    }


@app.task(
    bind=True,
    name="tasks.email_tasks.send_order_confirmation",
    queue="email",
    max_retries=3,
)
def send_order_confirmation(
    self,
    order_id: int,
    email: str,
    items: List[Dict],
    total: float,
) -> Dict[str, Any]:
    """Send order confirmation with item list."""
    logger.info(f"Sending order #{order_id} confirmation to {email}")
    time.sleep(0.4)
    return {
        "status": "sent",
        "order_id": order_id,
        "to": email,
        "items_count": len(items),
        "total": total,
    }


# ─────────────────────────── Bulk Email ────────────────────────────────

@app.task(name="tasks.email_tasks.send_bulk_email")
def send_bulk_email(
    user_list: List[Dict[str, Any]],
    template: str,
    subject: str,
    batch_size: int = 50,
) -> Dict[str, Any]:
    """Send emails to a large user list using Celery groups for parallelism.

    Args:
        user_list: [{"id": 1, "email": "...", "name": "..."}, ...]
        template: Email template name
        subject: Email subject
        batch_size: Users per parallel batch

    Returns:
        Group result ID for tracking progress
    """
    logger.info(f"Scheduling bulk email to {len(user_list)} users (template={template})")

    # Create a group of individual email tasks (run in parallel)
    tasks = group(
        send_template_email.s(
            user_id=user["id"],
            email=user["email"],
            name=user.get("name", "User"),
            template=template,
            subject=subject,
        )
        for user in user_list
    )

    result = tasks.apply_async()
    return {
        "group_id": result.id,
        "total_recipients": len(user_list),
        "template": template,
        "status": "queued",
    }


@app.task(
    bind=True,
    max_retries=2,
    name="tasks.email_tasks.send_template_email",
    queue="email",
)
def send_template_email(
    self,
    user_id: int,
    email: str,
    name: str,
    template: str,
    subject: str,
    context: Optional[Dict] = None,
) -> Dict[str, Any]:
    """Send a templated email to a single user."""
    try:
        time.sleep(0.1)
        return {"status": "sent", "to": email, "template": template}
    except Exception as exc:
        raise self.retry(exc=exc, countdown=30)


# ─────────────────────────── Newsletter Campaign ───────────────────────

@app.task(name="tasks.email_tasks.run_email_campaign")
def run_email_campaign(
    campaign_id: str,
    segment_user_ids: List[int],
    template: str,
) -> Dict[str, Any]:
    """Send a marketing campaign email to a segment.

    Breaks users into chunks and processes in parallel,
    then aggregates results using a chord.
    """
    from celery import chord

    # Simulate fetching user data
    users = [{"id": uid, "email": f"user{uid}@example.com", "name": f"User {uid}"}
             for uid in segment_user_ids]

    # Chunk into batches of 100
    chunk_size = 100
    chunks = [users[i:i+chunk_size] for i in range(0, len(users), chunk_size)]

    # Send each chunk in parallel, then aggregate
    workflow = chord(
        group(process_campaign_chunk.s(chunk, template) for chunk in chunks),
        aggregate_campaign_results.s(campaign_id=campaign_id),
    )

    result = workflow()
    return {"campaign_id": campaign_id, "workflow_id": result.id, "chunks": len(chunks)}


@app.task(name="tasks.email_tasks.process_campaign_chunk")
def process_campaign_chunk(users: List[Dict], template: str) -> Dict[str, Any]:
    """Process a chunk of campaign emails."""
    sent = 0
    failed = 0
    for user in users:
        try:
            time.sleep(0.01)  # simulate each email
            sent += 1
        except Exception:
            failed += 1
    return {"sent": sent, "failed": failed, "chunk_size": len(users)}


@app.task(name="tasks.email_tasks.aggregate_campaign_results")
def aggregate_campaign_results(results: List[Dict], campaign_id: str) -> Dict[str, Any]:
    """Aggregate results from all campaign chunks (chord callback)."""
    total_sent = sum(r.get("sent", 0) for r in results)
    total_failed = sum(r.get("failed", 0) for r in results)
    return {
        "campaign_id": campaign_id,
        "total_sent": total_sent,
        "total_failed": total_failed,
        "success_rate": f"{100*total_sent/(total_sent+total_failed):.1f}%" if (total_sent+total_failed) > 0 else "N/A",
    }


# ─────────────────────────── Demo ──────────────────────────────────────

if __name__ == "__main__":
    print("Email task examples (requires running Celery worker):")
    print()
    print("# Send single welcome email:")
    print("result = send_welcome_email.delay(user_id=1, email='alice@example.com', name='Alice')")
    print("print(result.get(timeout=10))")
    print()
    print("# Send bulk email:")
    print("users = [{'id': i, 'email': f'user{i}@example.com', 'name': f'User {i}'} for i in range(100)]")
    print("result = send_bulk_email.delay(users, template='promo', subject='Special offer!')")
    print("print(result.get())")
