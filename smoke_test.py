"""End-to-end demo against the running stack. Doubles as the video demo.

    docker compose up --build -d
    python smoke_test.py              # happy path, credits running out, top-up, idempotency
    python smoke_test.py --refund     # stops the model runner, shows the refund, restarts it

Needs only `requests`. Exits non-zero on the first failed check.
"""
import argparse
import subprocess
import sys
import time
import uuid

import requests

ACC, MOD, JOB = "http://localhost:6001", "http://localhost:6002", "http://localhost:6003"
OK = "\033[32m✓\033[0m"


def check(cond, msg):
    print(f"  {OK if cond else '✗'} {msg}")
    if not cond:
        sys.exit(1)


def poll(jid, timeout=15):
    t0 = time.time()
    while time.time() - t0 < timeout:
        j = requests.get(f"{JOB}/job/{jid}", timeout=5).json()
        if j["status"] in ("done", "failed"):
            return j, time.time() - t0
        time.sleep(0.2)
    raise TimeoutError(jid)


def wait_up():
    for _ in range(60):
        try:
            if all(requests.get(f"{u}/healthz", timeout=2).ok for u in (ACC, MOD, JOB)):
                return
        except requests.RequestException:
            pass
        time.sleep(1)
    sys.exit("services not up: run `docker compose up --build -d` first")


def main():
    ap = argparse.ArgumentParser(); ap.add_argument("--refund", action="store_true"); a = ap.parse_args()
    wait_up()
    name = f"analyst-{uuid.uuid4().hex[:6]}"

    print("\n1. Catalogue")
    models = requests.get(f"{MOD}/models", timeout=5).json()
    for m in models:
        print(f"     {m['shortname']:4} {m['cost']} cr  {m['description']}")
    check(requests.get(f"{MOD}/model/nope", timeout=5).status_code == 404, "unknown model -> 404")

    print("\n2. Register")
    acct = requests.post(f"{ACC}/account", json={"name": name}, timeout=5).json()
    check(acct["credits"] == 5, f"{name} starts with 5 credits")
    aid = acct["id"]
    check(requests.post(f"{ACC}/account", json={"name": name}, timeout=5).status_code == 400, "duplicate name -> 400")

    if a.refund:
        print("\n3. Model runner goes down: the job is accepted, then fails, then is refunded")
        subprocess.run(["docker", "compose", "stop", "model-runner"], check=True, capture_output=True)
        r = requests.post(f"{JOB}/job", json={"account_id": aid, "model": "wp",
                          "inputs": {"margin": 3, "seconds_left": 30}}, timeout=5).json()
        check(requests.get(f"{ACC}/account/{aid}", timeout=5).json()["credits"] == 4, "charged 1 credit on submit")
        j, _ = poll(r["job_id"])
        check(j["status"] == "failed", f"job failed: {j['error'][:60]}...")
        check(requests.get(f"{ACC}/account/{aid}", timeout=5).json()["credits"] == 5, "refunded back to 5")
        subprocess.run(["docker", "compose", "start", "model-runner"], check=True, capture_output=True)
        print("     model runner restarted")
        return

    print("\n3. NBA Cup quarter-final, live: home up 5, 2:00 left, away ball")
    r = requests.post(f"{JOB}/job", json={"account_id": aid, "model": "wp",
                      "inputs": {"margin": 5, "seconds_left": 120, "possession": -1, "spread": 3}}, timeout=5)
    check(r.status_code == 202 and r.json()["status"] == "queued", f"202 queued, job {r.json()['job_id'][:8]}…")
    j, secs = poll(r.json()["job_id"])
    check(j["status"] == "done", f"done in {secs:.2f}s -> home win prob {j['result']['home_win_prob']:.1%}")

    print("\n4. Same state, simulated possession by possession (3 credits)")
    j, _ = poll(requests.post(f"{JOB}/job", json={"account_id": aid, "model": "sim",
                "inputs": {"margin": 5, "seconds_left": 120, "n": 20000}}, timeout=5).json()["job_id"])
    res = j["result"]
    check(j["status"] == "done", f"sim: {res['home_win_prob']:.1%} win, {res['overtime_prob']:.1%} OT, "
                                 f"margin P10-P90 {res['margin_p10']}..{res['margin_p90']}")

    print("\n5. Out of credits (1 left, Elo costs 2)")
    r = requests.post(f"{JOB}/job", json={"account_id": aid, "model": "elo",
                      "inputs": {"home_elo": 1620, "away_elo": 1580}}, timeout=5)
    check(r.status_code == 400 and r.json()["detail"] == "Insufficient credits", "400 Insufficient credits, nothing queued")

    print("\n6. Top up and retry")
    check(requests.post(f"{ACC}/account/{aid}/add_credits", json={"amount": 5}, timeout=5).json()["credits"] == 6, "topped up to 6")
    check(requests.post(f"{ACC}/account/{aid}/add_credits", json={"amount": 0}, timeout=5).status_code == 400, "non-positive top-up -> 400")
    j, _ = poll(requests.post(f"{JOB}/job", json={"account_id": aid, "model": "elo",
                "inputs": {"home_elo": 1620, "away_elo": 1580}}, timeout=5).json()["job_id"])
    check(j["status"] == "done", f"Elo: {j['result']['home_win_prob']:.1%}, implied spread {j['result']['implied_spread']}")

    print("\n7. Double-tap: same Idempotency-Key twice -> one job, one charge")
    hdr = {"Idempotency-Key": uuid.uuid4().hex}
    body = {"account_id": aid, "model": "wp", "inputs": {"margin": 0, "seconds_left": 2880}}
    a1 = requests.post(f"{JOB}/job", json=body, headers=hdr, timeout=5).json()
    a2 = requests.post(f"{JOB}/job", json=body, headers=hdr, timeout=5).json()
    credits = requests.get(f"{ACC}/account/{aid}", timeout=5).json()["credits"]
    check(a1["job_id"] == a2["job_id"] and a2.get("replayed") and credits == 3, "same job id, charged once (6 -> 3)")

    print("\n8. Bad inputs reach the model and fail cleanly (refunded)")
    j, _ = poll(requests.post(f"{JOB}/job", json={"account_id": aid, "model": "wp",
                "inputs": {"margin": 5}}, timeout=5).json()["job_id"])
    credits = requests.get(f"{ACC}/account/{aid}", timeout=5).json()["credits"]
    check(j["status"] == "failed" and credits == 3, f"failed with '{j['error']}', refunded (back to 3)")
    check(requests.get(f"{JOB}/job/does-not-exist", timeout=5).status_code == 404, "unknown job -> 404")
    print("\nAll checks passed. RabbitMQ UI: http://localhost:15672 (guest/guest)\n")


if __name__ == "__main__":
    main()
