"""
Email alerts for the pipelines (Gmail SMTP + app password).

Settings come from .env:
    ALERT_EMAIL_FROM      the Gmail account that sends the alerts
    ALERT_EMAIL_PASSWORD  the Gmail app password (16 characters)
    ALERT_EMAIL_TO        who receives the alerts, separated by commas
    ALERT_ON_SUCCESS      true = also send an email when a run finishes OK (default: false)
"""

import os
import smtplib
from datetime import datetime
from email.message import EmailMessage

UI_URL = os.getenv("AIRFLOW_UI_URL", "http://localhost:8080")

# A short hint for each task, so the email says where to look first
HINTS = {
    "rows_before": "MySQL is not reachable from Airflow, or FactMarketTicks is missing.",
    "send_to_kafka": "Kafka may be down, or Yahoo Finance did not answer.",
    "verify_load": "Events were sent but no rows reached MySQL. The Spark service is probably down.",
}


def send_email(subject, body):
    sender = os.getenv("ALERT_EMAIL_FROM")
    password = os.getenv("ALERT_EMAIL_PASSWORD", "").replace(" ", "")
    recipients = [
        address.strip()
        for address in os.getenv("ALERT_EMAIL_TO", "").split(",")
        if address.strip()
    ]

    if not sender or not password or not recipients:
        print("Email alert skipped: ALERT_EMAIL_* settings are missing.")
        return False

    message = EmailMessage()
    message["Subject"] = subject
    message["From"] = sender
    message["To"] = ", ".join(recipients)
    message.set_content(body)

    try:
        with smtplib.SMTP_SSL("smtp.gmail.com", 465, timeout=30) as server:
            server.login(sender, password)
            server.send_message(message)

        print("Email alert sent to:", message["To"])
        return True

    except Exception as e:
        # An alert problem must never break the pipeline itself
        print("Email alert failed:", e)
        return False


def notify_failure(context):
    ti = context.get("task_instance") or context.get("ti")

    dag_id = getattr(ti, "dag_id", "unknown_dag")
    task_id = getattr(ti, "task_id", "unknown_task")
    run_id = getattr(ti, "run_id", "")
    try_number = getattr(ti, "try_number", "")

    error = str(context.get("exception") or "No error message")[:1500]
    link = f"{UI_URL}/dags/{dag_id}/runs/{run_id}/tasks/{task_id}"
    hint = HINTS.get(task_id, "Open the task log for details.")

    body = (
        f"A pipeline task failed.\n\n"
        f"DAG:      {dag_id}\n"
        f"Task:     {task_id}\n"
        f"Run:      {run_id}\n"
        f"Attempt:  {try_number}\n"
        f"Time:     {datetime.utcnow():%Y-%m-%d %H:%M:%S} UTC\n\n"
        f"Where to look first:\n{hint}\n\n"
        f"Error:\n{error}\n\n"
        f"Task log: {link}\n"
    )

    send_email(f"[Pipeline FAILED] {dag_id} / {task_id}", body)


def notify_success(context):
    if os.getenv("ALERT_ON_SUCCESS", "false").lower() != "true":
        return

    dag_run = context.get("dag_run")
    dag_id = getattr(dag_run, "dag_id", "pipeline")
    run_id = getattr(dag_run, "run_id", "")

    body = (
        f"The run finished successfully.\n\n"
        f"DAG: {dag_id}\n"
        f"Run: {run_id}\n"
        f"Time: {datetime.utcnow():%Y-%m-%d %H:%M:%S} UTC\n"
    )

    send_email(f"[Pipeline OK] {dag_id}", body)
