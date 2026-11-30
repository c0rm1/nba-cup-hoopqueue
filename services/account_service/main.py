"""Account Service: analysts register, get 5 credits, top up, and spend credits on model runs."""
import os
from contextlib import asynccontextmanager

from fastapi import FastAPI, HTTPException
from pydantic import BaseModel

import store

ACCOUNT_DB = os.getenv("ACCOUNT_DB", "/data/account.db")


@asynccontextmanager
async def lifespan(app: FastAPI):
    store.init_db(ACCOUNT_DB)
    yield

app = FastAPI(title="Account Service", lifespan=lifespan)


class CreateAccount(BaseModel):
    name: str


class AmountBody(BaseModel):
    amount: int


@app.get("/healthz")
def healthz():
    return {"status": "ok"}


@app.post("/account", status_code=201)
def create_account(body: CreateAccount):
    try:
        return store.create(ACCOUNT_DB, body.name)
    except ValueError as e:
        raise HTTPException(status_code=400, detail=str(e))


@app.get("/account/{account_id}")
def get_account(account_id: int):
    try:
        return store.get(ACCOUNT_DB, account_id)
    except LookupError as e:
        raise HTTPException(status_code=404, detail=str(e))


@app.post("/account/{account_id}/add_credits")
def add_credits(account_id: int, body: AmountBody):
    try:
        return {"status": "ok", "credits": store.add(ACCOUNT_DB, account_id, body.amount)}
    except ValueError as e:
        raise HTTPException(status_code=400, detail=str(e))
    except LookupError as e:
        raise HTTPException(status_code=404, detail=str(e))


@app.post("/account/{account_id}/deduct_credits")
def deduct_credits(account_id: int, body: AmountBody):
    try:
        return {"status": "ok", "credits": store.deduct(ACCOUNT_DB, account_id, body.amount)}
    except ValueError as e:                     # non-positive amount
        raise HTTPException(status_code=400, detail=str(e))
    except LookupError as e:                    # no such account
        raise HTTPException(status_code=404, detail=str(e))
    except store.InsufficientCredits as e:      # not enough credits
        raise HTTPException(status_code=400, detail=str(e))
