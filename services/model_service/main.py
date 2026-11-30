"""Model Service: the catalogue of models, their endpoints and their price in credits."""
import os
from contextlib import asynccontextmanager

from fastapi import FastAPI, HTTPException

import store

MODEL_DB = os.getenv("MODEL_DB", "/data/model.db")
RUNNER_URL = os.getenv("MODEL_RUNNER_URL", "http://model-runner:6004")


@asynccontextmanager
async def lifespan(app: FastAPI):
    store.init_db(MODEL_DB, RUNNER_URL)
    yield

app = FastAPI(title="Model Service", lifespan=lifespan)


@app.get("/healthz")
def healthz():
    return {"status": "ok"}


@app.get("/models")
def list_models():
    return store.all_models(MODEL_DB)


@app.get("/model/{shortname}")
def get_model(shortname: str):
    m = store.get_model(MODEL_DB, shortname)
    if m is None:
        raise HTTPException(status_code=404, detail="Model not found")
    return m
