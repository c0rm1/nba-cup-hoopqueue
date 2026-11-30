"""Model Runner: the compute tier. Stateless, so it scales horizontally.

POST /predict {"model": "hoops/wp:1.0", "inputs": {...}} -> {"model", "result"}
FAIL_RATE (0-1) injects failures so the worker's refund path can be demonstrated
without stopping the container.
"""
import os
import random
import time

from fastapi import FastAPI, HTTPException
from pydantic import BaseModel

import models

app = FastAPI(title="Model Runner")
FAIL_RATE = float(os.getenv("FAIL_RATE", "0"))


class PredictRequest(BaseModel):
    model: str
    inputs: dict


@app.get("/healthz")
def healthz():
    return {"status": "ok"}


@app.post("/predict")
def predict(req: PredictRequest):
    if FAIL_RATE and random.random() < FAIL_RATE:
        raise HTTPException(status_code=503, detail="Injected failure (FAIL_RATE)")
    t0 = time.perf_counter()
    try:
        result = models.run(req.model, req.inputs)
    except KeyError as e:
        raise HTTPException(status_code=404, detail=str(e).strip("'"))
    except ValueError as e:
        raise HTTPException(status_code=422, detail=str(e))
    return {"model": req.model, "result": result,
            "runtime_ms": round((time.perf_counter() - t0) * 1000, 2)}
