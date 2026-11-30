"""Worker: the consumer. Pulls one job at a time, runs the model, stores the result,
refunds on failure, and only then acknowledges the message.

Why ack last: if the worker crashes mid-job, the un-acked message goes back on
the queue and another worker picks it up (at-least-once delivery). The cost is
that a job can occasionally run twice, so processing must be safe to repeat;
the 'done' check in process() makes it so.
"""
import json
import os
import time

import pika
import requests

import store

RABBITMQ_HOST = os.getenv("RABBITMQ_HOST", "rabbitmq")
ACCOUNT_URL = os.getenv("ACCOUNT_SERVICE_URL", "http://account-service:6001")
MODEL_URL = os.getenv("MODEL_SERVICE_URL", "http://model-service:6002")
JOB_DB = os.getenv("JOB_DB", "/data/job.db")
QUEUE = "job_queue"
DLQ = "job_queue.dead"
QUEUE_ARGS = {"x-dead-letter-exchange": "", "x-dead-letter-routing-key": DLQ}


def log(**kv):
    print(json.dumps({"svc": "worker", "ts": round(time.time(), 3), **kv}), flush=True)


def setup_rabbitmq_consumer():
    """Same durable queue declaration as the producer (the arguments must match
    exactly, or RabbitMQ refuses with PRECONDITION_FAILED). prefetch_count=1
    means a busy worker isn't handed a second job, so jobs spread fairly
    across replicas (`docker compose up --scale worker=3`)."""
    for attempt in range(30):                      # broker may still be booting
        try:
            conn = pika.BlockingConnection(pika.ConnectionParameters(host=RABBITMQ_HOST, heartbeat=60))
            break
        except pika.exceptions.AMQPConnectionError:
            time.sleep(2)
    else:
        raise SystemExit("RabbitMQ unreachable")
    ch = conn.channel()
    ch.queue_declare(queue=DLQ, durable=True)
    ch.queue_declare(queue=QUEUE, durable=True, arguments=QUEUE_ARGS)
    ch.basic_qos(prefetch_count=1)
    ch.basic_consume(queue=QUEUE, on_message_callback=process)   # auto_ack=False by default
    log(event="consuming", queue=QUEUE)
    ch.start_consuming()


def get_model_info(shortname):
    r = requests.get(f"{MODEL_URL}/model/{shortname}", timeout=5)
    r.raise_for_status()
    return r.json()


def refund_account(account_id, amount):
    requests.post(f"{ACCOUNT_URL}/account/{account_id}/add_credits",
                  json={"amount": amount}, timeout=5)


def call_model(job_id, account_id, fullname, endpoint, inputs, cost):
    """POST to the model runner. Success -> 'done' + result. Any failure -> refund + 'failed' + error."""
    t0 = time.perf_counter()
    try:
        r = requests.post(endpoint, json={"model": fullname, "inputs": inputs}, timeout=5)
        r.raise_for_status()
        store.set_status(JOB_DB, job_id, "done", result=r.json()["result"])
        log(event="done", job_id=job_id, model=fullname, ms=round((time.perf_counter() - t0) * 1000, 1))
    except Exception as e:
        detail = str(e)
        if isinstance(e, requests.HTTPError) and e.response is not None:
            try:
                detail = f"{e.response.status_code}: {e.response.json().get('detail')}"
            except ValueError:
                pass
        refund_account(account_id, cost)
        store.set_status(JOB_DB, job_id, "failed", error=detail)
        log(event="failed", job_id=job_id, error=detail, refunded=cost)


def process(ch, method, _props, body):
    try:
        msg = json.loads(body)
        job = store.get(JOB_DB, msg["job_id"])
        if job and job["status"] in ("done", "failed"):
            log(event="duplicate_delivery_skipped", job_id=msg["job_id"])   # redelivery after a crash
        else:
            model = get_model_info(msg["model"])        # message carries the short name; resolve fullname, endpoint, cost
            store.set_status(JOB_DB, msg["job_id"], "running")
            call_model(msg["job_id"], msg["account_id"], model["fullname"],
                       model["endpoint"], msg["inputs"], model["cost"])
        ch.basic_ack(delivery_tag=method.delivery_tag)  # manual ack, only after the work is recorded
    except Exception as e:
        # A message we can't even parse would fail forever: dead-letter it instead of requeueing
        log(event="poison_message", error=str(e))
        ch.basic_nack(delivery_tag=method.delivery_tag, requeue=False)


if __name__ == "__main__":
    store.init_db(JOB_DB)
    setup_rabbitmq_consumer()
