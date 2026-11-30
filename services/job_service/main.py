"""Job Service: the producer. Validates, charges, records, publishes, and returns at once.

POST /job  -> {"job_id", "status": "queued"} in milliseconds, however long the model takes.
GET  /job/{id} -> poll for the result.

The pattern, in order (each step can stop the request before anything is published):
  1. look up the model and its price     (404 unknown model, 502 model service down)
  2. charge the account                  (400/404 from accounts, 502 account service down)
  3. insert the job row as 'queued'
  4. publish to RabbitMQ                 (reconnect once; else refund, mark failed, 503)
"""
import json
import os
from contextlib import asynccontextmanager

import pika
import requests
from fastapi import FastAPI, Header, HTTPException
from pydantic import BaseModel

import store

JOB_DB = os.getenv("JOB_DB", "/data/job.db")
RABBITMQ_HOST = os.getenv("RABBITMQ_HOST", "rabbitmq")
ACCOUNT_URL = os.getenv("ACCOUNT_SERVICE_URL", "http://account-service:6001")
MODEL_URL = os.getenv("MODEL_SERVICE_URL", "http://model-service:6002")
QUEUE = "job_queue"
DLQ = "job_queue.dead"
QUEUE_ARGS = {"x-dead-letter-exchange": "", "x-dead-letter-routing-key": DLQ}

conn = None      # module-level so the publish path can rebuild them after a drop
ch = None


@asynccontextmanager
async def lifespan(app: FastAPI):
    store.init_db(JOB_DB)
    try:
        setup_rabbitmq_producer()
    except pika.exceptions.AMQPConnectionError:
        pass       # broker still booting; publish_message reconnects on first use
    yield
    try:
        if conn and conn.is_open:
            conn.close()
    except Exception:
        pass

app = FastAPI(title="Job Service", lifespan=lifespan)


class JobRequest(BaseModel):
    account_id: int
    model: str
    inputs: dict


def setup_rabbitmq_producer():
    """Connect, open a channel, declare the queues. `global` so we replace the
    module-level handles rather than creating locals that vanish on return."""
    global conn, ch
    conn = pika.BlockingConnection(pika.ConnectionParameters(host=RABBITMQ_HOST))
    ch = conn.channel()
    ch.queue_declare(queue=DLQ, durable=True)
    ch.queue_declare(queue=QUEUE, durable=True, arguments=QUEUE_ARGS)   # durable: the queue survives a broker restart


def publish_message(msg: dict) -> None:
    """Publish as JSON with delivery_mode=Persistent, so the *message* also survives
    a restart (a durable queue alone doesn't keep its contents).

    Web producers sit idle between requests and the broker drops idle connections,
    so the first publish after a quiet minute may fail. Try once, reconnect,
    try again, then give up with 503."""
    body = json.dumps(msg)
    props = pika.BasicProperties(delivery_mode=pika.DeliveryMode.Persistent,
                                 content_type="application/json")
    for attempt in (1, 2):
        try:
            if ch is None or ch.is_closed:
                raise pika.exceptions.AMQPConnectionError("no channel")
            ch.basic_publish(exchange="", routing_key=QUEUE, body=body, properties=props)
            return
        except Exception:
            if attempt == 2:
                raise HTTPException(status_code=503, detail="Message broker unavailable")
            try:
                setup_rabbitmq_producer()
            except Exception:
                raise HTTPException(status_code=503, detail="Message broker unavailable")


def get_model_info(shortname: str) -> dict:
    try:
        r = requests.get(f"{MODEL_URL}/model/{shortname}", timeout=5)
    except requests.exceptions.RequestException as e:
        raise HTTPException(status_code=502, detail=f"Model service unreachable: {e}")
    if r.status_code == 404:
        raise HTTPException(status_code=404, detail="Model not found")
    r.raise_for_status()
    return r.json()


def charge(account_id: int, amount: int) -> None:
    try:
        r = requests.post(f"{ACCOUNT_URL}/account/{account_id}/deduct_credits",
                          json={"amount": amount}, timeout=5)
    except requests.exceptions.RequestException as e:
        raise HTTPException(status_code=502, detail=f"Account service unreachable: {e}")
    if r.status_code in (400, 404):
        raise HTTPException(status_code=r.status_code, detail=r.json().get("detail"))


def refund(account_id: int, amount: int) -> None:
    try:
        requests.post(f"{ACCOUNT_URL}/account/{account_id}/add_credits", json={"amount": amount}, timeout=5)
    except requests.exceptions.RequestException:
        pass     # logged by the caller's 503; a reconciliation job would catch this in production


@app.get("/healthz")
def healthz():
    return {"status": "ok", "broker": bool(conn and conn.is_open)}


@app.post("/job", status_code=202)
def submit_job(j: JobRequest, idempotency_key: str | None = Header(default=None)):
    # Tapping "submit" twice must not charge twice: same key -> same job, no new charge.
    if idempotency_key:
        prior = store.by_idempotency_key(JOB_DB, idempotency_key)
        if prior:
            return {"job_id": prior["id"], "status": prior["status"], "replayed": True}

    model = get_model_info(j.model)                    # 1
    charge(j.account_id, model["cost"])                # 2  (raises -> nothing published)
    try:
        jid = store.insert(JOB_DB, j.account_id, j.model, j.inputs, model["cost"], idempotency_key)   # 3
    except store.sqlite3.IntegrityError:
        # two identical requests raced past the check above: keep the first, undo our charge
        refund(j.account_id, model["cost"])
        prior = store.by_idempotency_key(JOB_DB, idempotency_key)
        return {"job_id": prior["id"], "status": prior["status"], "replayed": True}
    try:
        publish_message({"job_id": jid, "account_id": j.account_id,
                         "model": j.model, "inputs": j.inputs})                                  # 4
    except HTTPException:
        refund(j.account_id, model["cost"])
        store.set_status(JOB_DB, jid, "failed", error="Message broker unavailable")
        raise
    return {"job_id": jid, "status": "queued"}


@app.get("/job/{jid}")
def get_job(jid: str):
    job = store.get(JOB_DB, jid)
    if job is None:
        raise HTTPException(status_code=404, detail="Job not found")
    return job
