import os, re, time, uuid, queue, sqlite3, logging, threading
from pathlib import Path
from datetime import datetime
from flask import Flask, render_template, request, redirect, url_for, flash

BASE = Path(__file__).resolve().parent
DB = BASE / "garage.db"
MAX_ATTEMPTS = 3
app = Flask(__name__)
app.secret_key = os.environ.get("SECRET_KEY", "local-garage-demo-key")
jobs = queue.Queue()
started = False
lock = threading.Lock()

logging.basicConfig(filename=str(BASE / "garage.log"), level=logging.INFO,
                    format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger("garage")

def now():
    return datetime.now().strftime("%Y-%m-%d %H:%M:%S")

def connect():
    c = sqlite3.connect(DB, timeout=15)
    c.row_factory = sqlite3.Row
    return c

def init_db():
    with connect() as c:
        c.execute("""CREATE TABLE IF NOT EXISTS requests(
          id TEXT PRIMARY KEY, job_card TEXT, customer TEXT, plate TEXT, color TEXT,
          model TEXT, service TEXT, notes TEXT, status TEXT, attempts INTEGER DEFAULT 0,
          simulate_failure INTEGER DEFAULT 0, error TEXT, created TEXT, updated TEXT)""")
        c.execute("""CREATE TABLE IF NOT EXISTS dlq(
          id INTEGER PRIMARY KEY AUTOINCREMENT, task_id TEXT, job_card TEXT, plate TEXT,
          reason TEXT, attempts INTEGER, moved_at TEXT)""")

def get_job(task_id):
    with connect() as c:
        return c.execute("SELECT * FROM requests WHERE id=?", (task_id,)).fetchone()

def update(task_id, **fields):
    fields["updated"] = now()
    sql = ", ".join(f"{k}=?" for k in fields)
    with connect() as c:
        c.execute(f"UPDATE requests SET {sql} WHERE id=?", (*fields.values(), task_id))

def put_dlq(task_id, reason):
    item = get_job(task_id)
    with connect() as c:
        c.execute("INSERT INTO dlq(task_id,job_card,plate,reason,attempts,moved_at) VALUES(?,?,?,?,?,?)",
                  (task_id, item["job_card"], item["plate"], reason, item["attempts"], now()))
    update(task_id, status="Failed", error=reason)
    log.error("%s moved to DLQ: %s", item["job_card"], reason)

def process(item):
    time.sleep(2)  # visible background processing delay for demonstration
    if item["simulate_failure"]:
        raise RuntimeError("Simulated failure requested for testing.")
    if not item["customer"].strip() or not item["plate"].strip():
        raise ValueError("Customer or number plate is missing.")
    return f"Service request accepted: {item['service']}"

def worker():
    log.info("Background worker started")
    while True:
        task_id = jobs.get()
        try:
            item = get_job(task_id)
            if not item:
                continue
            attempt = item["attempts"] + 1
            update(task_id, status="Processing", attempts=attempt, error=None)
            item = get_job(task_id)
            result = process(item)
            update(task_id, status="Completed", error=None)
            log.info("%s completed: %s", item["job_card"], result)
        except Exception as e:
            item = get_job(task_id)
            if item:
                reason = str(e)[:400]
                log.exception("%s failed on attempt %s", item["job_card"], item["attempts"])
                if item["attempts"] < MAX_ATTEMPTS:
                    update(task_id, status="Submitted", error=reason)
                    time.sleep(1)
                    jobs.put(task_id)
                else:
                    put_dlq(task_id, reason)
        finally:
            jobs.task_done()

def start_worker():
    global started
    with lock:
        if not started:
            threading.Thread(target=worker, daemon=True, name="garage-worker").start()
            started = True

@app.route("/")
def dashboard():
    with connect() as c:
        records = c.execute("SELECT * FROM requests ORDER BY created DESC").fetchall()
        failed = c.execute("SELECT * FROM dlq ORDER BY moved_at DESC").fetchall()
    counts = {
      "total": len(records),
      "submitted": sum(x["status"] == "Submitted" for x in records),
      "processing": sum(x["status"] == "Processing" for x in records),
      "completed": sum(x["status"] == "Completed" for x in records),
      "failed": sum(x["status"] == "Failed" for x in records)
    }
    return render_template("dashboard.html", records=records, failed=failed,
                           counts=counts, max_attempts=MAX_ATTEMPTS)

@app.route("/add", methods=["POST"])
def add():
    customer = request.form.get("customer", "").strip()
    plate = re.sub(r"[\s-]+", "", request.form.get("plate", "").upper())
    color = request.form.get("color", "").strip()
    model = request.form.get("model", "").strip()
    service = request.form.get("service", "").strip()
    notes = request.form.get("notes", "").strip()
    simulate = 1 if request.form.get("simulate_failure") else 0
    if not all([customer, plate, color, model, service]):
        flash("Please fill all required fields.", "error")
        return redirect(url_for("dashboard"))
    if not (6 <= len(plate) <= 15):
        flash("Enter a valid number plate (6–15 letters/numbers).", "error")
        return redirect(url_for("dashboard"))
    with connect() as c:
        active = c.execute("""SELECT job_card,status FROM requests
          WHERE plate=? AND status IN ('Submitted','Processing') LIMIT 1""", (plate,)).fetchone()
        if active:
            flash(f"Duplicate active request: {plate} already belongs to {active['job_card']} ({active['status']}).", "error")
            return redirect(url_for("dashboard"))
        task_id = uuid.uuid4().hex[:10].upper()
        job_card = "GAR-" + datetime.now().strftime("%y%m%d") + "-" + task_id[:4]
        c.execute("""INSERT INTO requests
          (id,job_card,customer,plate,color,model,service,notes,status,attempts,
           simulate_failure,created,updated)
          VALUES(?,?,?,?,?,?,?,?, 'Submitted',0,?,?,?)""",
          (task_id,job_card,customer,plate,color,model,service,notes,simulate,now(),now()))
    jobs.put(task_id)
    log.info("%s submitted to queue for %s", job_card, plate)
    flash(f"Service request submitted. Job card: {job_card}", "success")
    return redirect(url_for("dashboard"))

@app.route("/retry/<task_id>", methods=["POST"])
def retry(task_id):
    item = get_job(task_id)
    if not item or item["status"] != "Failed":
        flash("Only failed jobs can be retried.", "error")
        return redirect(url_for("dashboard"))
    with connect() as c:
        c.execute("DELETE FROM dlq WHERE task_id=?", (task_id,))
    update(task_id, status="Submitted", attempts=0, error=None, simulate_failure=0)
    jobs.put(task_id)
    flash(f"{item['job_card']} was submitted to the queue again.", "success")
    return redirect(url_for("dashboard"))

@app.route("/logs")
def logs():
    p = BASE / "garage.log"
    content = p.read_text(encoding="utf-8", errors="replace") if p.exists() else "No logs yet."
    return render_template("logs.html", content=content[-25000:])

init_db()
start_worker()
if __name__ == "__main__":
    app.run(host="127.0.0.1", port=5000, debug=True, use_reloader=False)
