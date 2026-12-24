import json
import logging
import os
import re
import threading
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path

import boto3
from boto3.dynamodb.conditions import Attr
from botocore.exceptions import BotoCoreError, ClientError
from flask import Flask, flash, redirect, render_template, request, url_for

BASE = Path(__file__).resolve().parent
MAX_ATTEMPTS = 3
AWS_REGION = os.environ.get("AWS_REGION", "ap-southeast-2")
REQUESTS_TABLE_NAME = os.environ.get("REQUESTS_TABLE", "ServiceRequests")
DLQ_TABLE_NAME = os.environ.get("DLQ_TABLE", "DeadLetterJobs")
SQS_QUEUE_URL = os.environ.get(
    "SQS_QUEUE_URL",
    "https://sqs.ap-southeast-2.amazonaws.com/516216669493/CarQ.fifo",
)

app = Flask(__name__)
app.secret_key = os.environ.get("SECRET_KEY") or uuid.uuid4().hex

dynamodb = boto3.resource("dynamodb", region_name=AWS_REGION)
sqs = boto3.client("sqs", region_name=AWS_REGION)
requests_table = dynamodb.Table(REQUESTS_TABLE_NAME)
dlq_table = dynamodb.Table(DLQ_TABLE_NAME)

started = False
lock = threading.Lock()

logging.basicConfig(
    filename=str(BASE / "garage.log"),
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(message)s",
)
log = logging.getLogger("garage")


def now():
    return datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S")


def scan_all(table, **kwargs):
    items = []
    response = table.scan(**kwargs)
    items.extend(response.get("Items", []))
    while "LastEvaluatedKey" in response:
        response = table.scan(
            **kwargs, ExclusiveStartKey=response["LastEvaluatedKey"]
        )
        items.extend(response.get("Items", []))
    return items


def get_job(task_id):
    response = requests_table.get_item(Key={"id": task_id})
    return response.get("Item")


def update(task_id, **fields):
    fields["updated"] = now()
    names = {f"#field{index}": name for index, name in enumerate(fields)}
    values = {f":value{index}": value for index, value in enumerate(fields.values())}
    assignments = ", ".join(
        f"#field{index} = :value{index}" for index in range(len(fields))
    )
    requests_table.update_item(
        Key={"id": task_id},
        UpdateExpression=f"SET {assignments}",
        ExpressionAttributeNames=names,
        ExpressionAttributeValues=values,
    )


def put_dlq(task_id, item, reason):
    dlq_table.put_item(
        Item={
            "task_id": task_id,
            "job_card": item["job_card"],
            "plate": item["plate"],
            "reason": reason,
            "attempts": item["attempts"],
            "moved_at": now(),
        }
    )
    update(task_id, status="Failed", error=reason)
    log.error("%s moved to DynamoDB DLQ: %s", item["job_card"], reason)


def send_task(task_id):
    sqs.send_message(
        QueueUrl=SQS_QUEUE_URL,
        MessageBody=json.dumps({"task_id": task_id}),
        MessageGroupId=task_id,
        MessageDeduplicationId=uuid.uuid4().hex,
    )


def process(item):
    time.sleep(2)
    if item.get("simulate_failure"):
        raise RuntimeError("Simulated failure requested for testing.")
    if not item.get("customer", "").strip() or not item.get("plate", "").strip():
        raise ValueError("Customer or number plate is missing.")
    return f"Service request accepted: {item['service']}"


def delete_message(message):
    sqs.delete_message(
        QueueUrl=SQS_QUEUE_URL,
        ReceiptHandle=message["ReceiptHandle"],
    )


def handle_message(message):
    try:
        body = json.loads(message.get("Body", ""))
    except json.JSONDecodeError:
        log.error("Discarding malformed SQS message.")
        delete_message(message)
        return

    task_id = body.get("task_id") if isinstance(body, dict) else None
    if not task_id:
        log.error("Discarding SQS message without a task_id.")
        delete_message(message)
        return

    item = get_job(task_id)
    if not item:
        log.warning("Discarding queue message for missing request %s.", task_id)
        delete_message(message)
        return
    if item.get("status") in ("Completed", "Failed"):
        delete_message(message)
        return

    attempt = int(item.get("attempts", 0)) + 1
    update(task_id, status="Processing", attempts=attempt, error=None)
    item["attempts"] = attempt

    try:
        result = process(item)
    except (RuntimeError, ValueError) as error:
        reason = str(error)[:400]
        log.exception("%s failed on attempt %s", item["job_card"], attempt)
        if attempt < MAX_ATTEMPTS:
            update(task_id, status="Submitted", error=reason)
            sqs.change_message_visibility(
                QueueUrl=SQS_QUEUE_URL,
                ReceiptHandle=message["ReceiptHandle"],
                VisibilityTimeout=2,
            )
        else:
            put_dlq(task_id, item, reason)
            delete_message(message)
        return

    update(task_id, status="Completed", error=None)
    log.info("%s completed: %s", item["job_card"], result)
    delete_message(message)


def worker():
    log.info("SQS background worker started")
    while True:
        try:
            response = sqs.receive_message(
                QueueUrl=SQS_QUEUE_URL,
                MaxNumberOfMessages=1,
                WaitTimeSeconds=20,
                VisibilityTimeout=60,
            )
            for message in response.get("Messages", []):
                handle_message(message)
        except (BotoCoreError, ClientError):
            log.exception("AWS queue worker error; will retry.")
            time.sleep(5)


def start_worker():
    global started
    with lock:
        if not started:
            threading.Thread(
                target=worker, daemon=True, name="garage-sqs-worker"
            ).start()
            started = True


@app.route("/")
def dashboard():
    records = scan_all(requests_table)
    failed = scan_all(dlq_table)
    records.sort(key=lambda item: item.get("created", ""), reverse=True)
    failed.sort(key=lambda item: item.get("moved_at", ""), reverse=True)
    counts = {
        "total": len(records),
        "submitted": sum(item.get("status") == "Submitted" for item in records),
        "processing": sum(item.get("status") == "Processing" for item in records),
        "completed": sum(item.get("status") == "Completed" for item in records),
        "failed": sum(item.get("status") == "Failed" for item in records),
    }
    return render_template(
        "dashboard.html",
        records=records,
        failed=failed,
        counts=counts,
        max_attempts=MAX_ATTEMPTS,
    )


@app.route("/add", methods=["POST"])
def add():
    customer = request.form.get("customer", "").strip()
    plate = re.sub(r"[\s-]+", "", request.form.get("plate", "").upper())
    color = request.form.get("color", "").strip()
    model = request.form.get("model", "").strip()
    service = request.form.get("service", "").strip()
    notes = request.form.get("notes", "").strip()
    simulate = bool(request.form.get("simulate_failure"))

    if not all([customer, plate, color, model, service]):
        flash("Please fill all required fields.", "error")
        return redirect(url_for("dashboard"))
    if not (6 <= len(plate) <= 15):
        flash("Enter a valid number plate (6–15 letters/numbers).", "error")
        return redirect(url_for("dashboard"))

    active = next(
        (
            item
            for item in scan_all(
                requests_table,
                FilterExpression=Attr("plate").eq(plate),
            )
            if item.get("status") in ("Submitted", "Processing")
        ),
        None,
    )
    if active:
        flash(
            f"Duplicate active request: {plate} already belongs to "
            f"{active['job_card']} ({active['status']}).",
            "error",
        )
        return redirect(url_for("dashboard"))

    task_id = uuid.uuid4().hex[:10].upper()
    job_card = "GAR-" + datetime.now(timezone.utc).strftime("%y%m%d") + "-" + task_id[:4]
    timestamp = now()
    item = {
        "id": task_id,
        "job_card": job_card,
        "customer": customer,
        "plate": plate,
        "color": color,
        "model": model,
        "service": service,
        "notes": notes,
        "status": "Submitted",
        "attempts": 0,
        "simulate_failure": simulate,
        "created": timestamp,
        "updated": timestamp,
    }
    try:
        requests_table.put_item(
            Item=item,
            ConditionExpression="attribute_not_exists(id)",
        )
    except (BotoCoreError, ClientError):
        log.exception("Could not save request %s to DynamoDB.", job_card)
        flash("Could not save the request to AWS. Check the EC2 IAM role and DynamoDB table.", "error")
        return redirect(url_for("dashboard"))

    try:
        send_task(task_id)
    except (BotoCoreError, ClientError):
        log.exception("Could not enqueue request %s in SQS.", job_card)
        try:
            requests_table.delete_item(Key={"id": task_id})
        except (BotoCoreError, ClientError):
            log.exception("Could not remove unqueued request %s.", job_card)
        flash("Could not submit the request to SQS. Check the queue URL and EC2 IAM role.", "error")
        return redirect(url_for("dashboard"))

    log.info("%s submitted to SQS for %s", job_card, plate)
    flash(f"Service request submitted. Job card: {job_card}", "success")
    return redirect(url_for("dashboard"))


@app.route("/retry/<task_id>", methods=["POST"])
def retry(task_id):
    item = get_job(task_id)
    if not item or item.get("status") != "Failed":
        flash("Only failed jobs can be retried.", "error")
        return redirect(url_for("dashboard"))

    try:
        dlq_table.delete_item(Key={"task_id": task_id})
        update(
            task_id,
            status="Submitted",
            attempts=0,
            error=None,
            simulate_failure=False,
        )
        send_task(task_id)
    except (BotoCoreError, ClientError) as error:
        log.exception("Could not retry job %s.", item["job_card"])
        try:
            update(
                task_id,
                status="Failed",
                attempts=int(item.get("attempts", 0)),
                error=item.get("error") or str(error)[:400],
                simulate_failure=item.get("simulate_failure", False),
            )
            put_dlq(
                task_id,
                item,
                item.get("error") or str(error)[:400],
            )
        except (BotoCoreError, ClientError):
            log.exception("Could not restore failed job %s.", item["job_card"])
        flash("AWS could not retry this job. Check the EC2 IAM role and AWS resources.", "error")
        return redirect(url_for("dashboard"))

    flash(f"{item['job_card']} was submitted to the queue again.", "success")
    return redirect(url_for("dashboard"))


@app.route("/logs")
def logs():
    path = BASE / "garage.log"
    content = (
        path.read_text(encoding="utf-8", errors="replace")
        if path.exists()
        else "No logs yet."
    )
    return render_template("logs.html", content=content[-25000:])


start_worker()

if __name__ == "__main__":
    app.run(
        host="0.0.0.0",
        port=int(os.environ.get("PORT", "5000")),
        debug=False,
        use_reloader=False,
    )
