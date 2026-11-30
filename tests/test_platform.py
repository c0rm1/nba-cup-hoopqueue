"""Unit and flow tests: models, storage, producer and consumer logic with fakes.
The full HTTP + RabbitMQ path is covered by smoke_test.py against `docker compose up`."""
import importlib.util
import json
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1] / "services"


def load(service, module="main"):
    """Import services/<service>/<module>.py in isolation (each has its own store.py)."""
    for m in ("store", "models", "main"):
        sys.modules.pop(m, None)
    sys.path.insert(0, str(ROOT / service))
    try:
        spec = importlib.util.spec_from_file_location(f"{service}_{module}", ROOT / service / f"{module}.py")
        mod = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(mod)
        return mod
    finally:
        sys.path.pop(0)


# ---------- models -----------------------------------------------------------
models = load("model_runner", "models")


def test_wp_even_game_is_coin_flip():
    assert models.win_probability({"margin": 0, "seconds_left": 2880})["home_win_prob"] == 0.5


def test_wp_monotone_in_margin_and_time():
    p = [models.win_probability({"margin": m, "seconds_left": 120})["home_win_prob"] for m in (-6, -2, 0, 2, 6)]
    assert p == sorted(p)
    early = models.win_probability({"margin": 6, "seconds_left": 2400})["home_win_prob"]
    late = models.win_probability({"margin": 6, "seconds_left": 60})["home_win_prob"]
    assert late > early


def test_wp_final_buzzer():
    assert models.win_probability({"margin": 1, "seconds_left": 0})["home_win_prob"] == 1.0


def test_sim_agrees_with_closed_form_late():
    wp = models.win_probability({"margin": 5, "seconds_left": 120})["home_win_prob"]
    sim = models.simulate({"margin": 5, "seconds_left": 120, "n": 8000})["home_win_prob"]
    assert abs(wp - sim) < 0.05


def test_elo_symmetry_and_neutral_site():
    p = models.elo({"home_elo": 1550, "away_elo": 1550, "neutral": 1})["home_win_prob"]
    assert p == 0.5
    assert models.elo({"home_elo": 1550, "away_elo": 1550})["home_win_prob"] > 0.5


def test_bad_inputs_raise():
    with pytest.raises(ValueError):
        models.win_probability({"margin": 3})                  # missing seconds_left
    with pytest.raises(ValueError):
        models.elo({"home_elo": "abc", "away_elo": 1500})
    with pytest.raises(KeyError):
        models.run("hoops/nope:1.0", {})


# ---------- storage ----------------------------------------------------------
def test_model_catalogue(tmp_path):
    st = load("model_service", "store")
    db = str(tmp_path / "m.db")
    st.init_db(db, "http://runner:6004")
    assert st.get_model(db, "wp")["endpoint"] == "http://runner:6004/predict"
    assert st.get_model(db, "nope") is None
    assert [m["shortname"] for m in st.all_models(db)] == ["wp", "elo", "sim"]


def test_accounts_validation_order(tmp_path):
    st = load("account_service", "store")
    db = str(tmp_path / "a.db"); st.init_db(db)
    a = st.create(db, "bob")
    assert a["credits"] == 5
    with pytest.raises(ValueError):
        st.create(db, "bob")
    with pytest.raises(ValueError, match="positive"):
        st.deduct(db, 999, 0)                   # amount checked before existence
    with pytest.raises(LookupError):
        st.deduct(db, 999, 1)
    with pytest.raises(st.InsufficientCredits):
        st.deduct(db, a["id"], 6)
    assert st.deduct(db, a["id"], 5) == 0
    assert st.add(db, a["id"], 3) == 3


def test_jobs_status_cases(tmp_path):
    st = load("job_service", "store")
    db = str(tmp_path / "j.db"); st.init_db(db)
    jid = st.insert(db, 1, "wp", {"margin": 1}, 1)
    assert st.get(db, jid)["status"] == "queued" and st.get(db, jid)["result"] is None
    st.set_status(db, jid, "running")
    st.set_status(db, jid, "done", result={"p": 0.6})
    j = st.get(db, jid)
    assert j["status"] == "done" and j["result"] == {"p": 0.6} and j["error"] is None
    jid2 = st.insert(db, 1, "wp", {}, 1)
    st.set_status(db, jid2, "failed", error="boom")
    assert st.get(db, jid2)["error"] == "boom"


# ---------- producer flow (job service) ---------------------------------------
class FakeResp:
    def __init__(self, code, body):
        self.status_code, self._b = code, body
    def json(self): return self._b
    def raise_for_status(self):
        if self.status_code >= 400:
            raise RuntimeError(self.status_code)


class FakeChannel:
    def __init__(self, fail_times=0):
        self.published, self.fail_times, self.is_closed = [], fail_times, False
    def queue_declare(self, **k): pass
    def basic_publish(self, exchange, routing_key, body, properties):
        if self.fail_times:
            self.fail_times -= 1
            raise ConnectionError("stale connection")
        self.published.append((routing_key, json.loads(body), properties))


@pytest.fixture
def job(tmp_path, monkeypatch):
    m = load("job_service")
    m.JOB_DB = str(tmp_path / "j.db"); m.store.init_db(m.JOB_DB)
    bank = {"credits": 5, "calls": []}

    def fake_get(url, timeout):
        assert timeout == 5
        return FakeResp(200, {"shortname": "sim", "cost": 3}) if url.endswith("/sim") else FakeResp(404, {})

    def fake_post(url, json, timeout):
        bank["calls"].append((url.rsplit("/", 1)[-1], json["amount"]))
        if url.endswith("deduct_credits"):
            if bank["credits"] < json["amount"]:
                return FakeResp(400, {"detail": "Insufficient credits"})
            bank["credits"] -= json["amount"]
        else:
            bank["credits"] += json["amount"]
        return FakeResp(200, {"status": "ok"})

    monkeypatch.setattr(m.requests, "get", fake_get)
    monkeypatch.setattr(m.requests, "post", fake_post)
    m.ch = FakeChannel()
    m.setup_rabbitmq_producer = lambda: None
    return m, bank


def test_submit_publishes_persistent_message(job):
    m, bank = job
    out = m.submit_job(m.JobRequest(account_id=1, model="sim", inputs={"margin": 2}))
    assert out["status"] == "queued" and bank["credits"] == 2
    key, msg, props = m.ch.published[0]
    assert key == "job_queue" and msg["job_id"] == out["job_id"] and props["delivery_mode"] == 2


def test_no_publish_on_unknown_model_or_no_credits(job):
    m, bank = job
    with pytest.raises(m.HTTPException) as e:
        m.submit_job(m.JobRequest(account_id=1, model="nope", inputs={}))
    assert e.value.status_code == 404
    m.submit_job(m.JobRequest(account_id=1, model="sim", inputs={}))      # 5 -> 2
    with pytest.raises(m.HTTPException) as e:
        m.submit_job(m.JobRequest(account_id=1, model="sim", inputs={}))  # needs 3
    assert e.value.status_code == 400 and len(m.ch.published) == 1


def test_reconnect_once_then_succeed(job):
    m, _ = job
    m.ch.fail_times = 1
    m.submit_job(m.JobRequest(account_id=1, model="sim", inputs={}))
    assert len(m.ch.published) == 1


def test_broker_down_refunds_and_503(job):
    m, bank = job
    m.ch.fail_times = 2
    with pytest.raises(m.HTTPException) as e:
        m.submit_job(m.JobRequest(account_id=1, model="sim", inputs={}))
    assert e.value.status_code == 503 and bank["credits"] == 5


def test_idempotency_key_charges_once(job):
    m, bank = job
    a = m.submit_job(m.JobRequest(account_id=1, model="sim", inputs={}), idempotency_key="tap-1")
    b = m.submit_job(m.JobRequest(account_id=1, model="sim", inputs={}), idempotency_key="tap-1")
    assert a["job_id"] == b["job_id"] and b["replayed"] and bank["credits"] == 2


# ---------- consumer flow (worker) --------------------------------------------
class FakeAckChannel:
    def __init__(self): self.acked, self.nacked = [], []
    def basic_ack(self, delivery_tag): self.acked.append(delivery_tag)
    def basic_nack(self, delivery_tag, requeue): self.nacked.append((delivery_tag, requeue))


@pytest.fixture
def worker(tmp_path, monkeypatch):
    w = load("worker_service")
    w.JOB_DB = str(tmp_path / "j.db"); w.store.init_db(w.JOB_DB)
    w.log = lambda **k: None
    refunds = []
    runner_up = {"ok": True}
    runner = load("model_runner", "models")

    def fake_get(url, timeout):
        return FakeResp(200, {"fullname": "hoops/wp:1.0", "endpoint": "http://runner/predict", "cost": 1})

    def fake_post(url, json, timeout):
        if url.endswith("add_credits"):
            refunds.append(json["amount"]); return FakeResp(200, {})
        if not runner_up["ok"]:
            raise w.requests.exceptions.ConnectionError("runner down")
        return FakeResp(200, {"result": runner.run(json["model"], json["inputs"])})

    monkeypatch.setattr(w.requests, "get", fake_get)
    monkeypatch.setattr(w.requests, "post", fake_post)
    return w, refunds, runner_up


def _deliver(w, jid, inputs, tag=1):
    ch = FakeAckChannel()
    body = json.dumps({"job_id": jid, "account_id": 1, "model": "wp", "inputs": inputs}).encode()
    w.process(ch, type("M", (), {"delivery_tag": tag})(), None, body)
    return ch


def test_worker_success_then_ack(worker):
    w, refunds, _ = worker
    jid = w.store.insert(w.JOB_DB, 1, "wp", {}, 1)
    ch = _deliver(w, jid, {"margin": 5, "seconds_left": 120})
    j = w.store.get(w.JOB_DB, jid)
    assert j["status"] == "done" and 0.95 < j["result"]["home_win_prob"] < 0.99
    assert ch.acked == [1] and refunds == []


def test_worker_runner_down_refunds(worker):
    w, refunds, runner_up = worker
    runner_up["ok"] = False
    jid = w.store.insert(w.JOB_DB, 1, "wp", {}, 1)
    ch = _deliver(w, jid, {"margin": 5, "seconds_left": 120})
    j = w.store.get(w.JOB_DB, jid)
    assert j["status"] == "failed" and "runner down" in j["error"] and refunds == [1] and ch.acked == [1]


def test_worker_redelivery_is_idempotent(worker):
    w, refunds, _ = worker
    jid = w.store.insert(w.JOB_DB, 1, "wp", {}, 1)
    _deliver(w, jid, {"margin": 1, "seconds_left": 60})
    first = w.store.get(w.JOB_DB, jid)["updated_at"]
    ch = _deliver(w, jid, {"margin": 1, "seconds_left": 60}, tag=2)   # broker redelivers
    assert w.store.get(w.JOB_DB, jid)["updated_at"] == first and ch.acked == [2]


def test_poison_message_dead_lettered(worker):
    w, _, _ = worker
    ch = FakeAckChannel()
    w.process(ch, type("M", (), {"delivery_tag": 9})(), None, b"not json")
    assert ch.nacked == [(9, False)] and ch.acked == []
