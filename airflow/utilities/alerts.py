import logging
import os
import smtplib
from email.message import EmailMessage

log = logging.getLogger(__name__)


def build_message(context):
    ti = context.get("ti") or context.get("task_instance")
    dag_id = getattr(ti, "dag_id", None) or getattr(context.get("dag"), "dag_id", "unknown")
    task_id = getattr(ti, "task_id", "unknown")
    run_id = getattr(ti, "run_id", None) or context.get("run_id", "unknown")
    try_number = getattr(ti, "try_number", "?")
    map_index = getattr(ti, "map_index", -1)
    task = task_id if map_index in (-1, None) else f"{task_id}[{map_index}]"
    error = str(context.get("exception", "no exception recorded"))[:1500]
    subject = f"[Airflow] FAILED: {dag_id}.{task}"
    body = (
        f"DAG: {dag_id}\nTask: {task}\nRun: {run_id}\nAttempt: {try_number}\n\nError:\n{error}\n\n"
        "Open the task log in the Airflow UI for the full output."
    )
    return subject, body


def send_email(subject, body):
    host, to = os.getenv("SMTP_HOST"), os.getenv("ALERT_EMAIL_TO")
    if not host or not to:
        return False
    user, password = os.getenv("SMTP_USER"), os.getenv("SMTP_PASSWORD")
    message = EmailMessage()
    message["Subject"], message["From"], message["To"] = subject, user or to, to
    message.set_content(body)
    with smtplib.SMTP(host, int(os.getenv("SMTP_PORT", "587")), timeout=15) as smtp:
        smtp.starttls()
        if user and password:
            smtp.login(user, password)
        smtp.send_message(message)
    return True


def notify_failure(context):
    """Airflow on_failure_callback: runs once the task has used up its retries."""
    try:
        subject, body = build_message(context)
    except Exception:
        log.exception("Could not build the failure alert")
        return
    log.error("%s\n%s", subject, body)
    try:
        send_email(subject, body)
    except Exception:
        log.warning("Email alert failed", exc_info=True)


"""Failure alerts. Always logged; also emailed when SMTP is configured. Never raises."""
