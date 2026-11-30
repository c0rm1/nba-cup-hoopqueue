"""Test harness. If fastapi/pika aren't installed (e.g. CI without Docker), minimal
stand-ins are registered so the service logic can still be exercised with fakes.
With the real packages installed the stand-ins are skipped."""
import importlib
import sys
import types


def _stub_fastapi():
    fa = types.ModuleType("fastapi")

    class HTTPException(Exception):
        def __init__(self, status_code, detail=None):
            super().__init__(detail)
            self.status_code, self.detail = status_code, detail

    class FastAPI:
        def __init__(self, *a, **k): pass
        def _deco(self, *a, **k): return lambda f: f
        get = post = put = delete = _deco

    fa.FastAPI, fa.HTTPException = FastAPI, HTTPException
    fa.Header = lambda default=None, **k: default
    sys.modules["fastapi"] = fa


def _stub_pika():
    pk = types.ModuleType("pika")
    exc = types.ModuleType("pika.exceptions")

    class AMQPConnectionError(Exception): pass
    exc.AMQPConnectionError = AMQPConnectionError
    pk.exceptions = exc
    pk.BasicProperties = lambda **k: k
    pk.DeliveryMode = types.SimpleNamespace(Persistent=2)
    pk.ConnectionParameters = lambda **k: k
    pk.BlockingConnection = None          # tests install a fake
    sys.modules["pika"], sys.modules["pika.exceptions"] = pk, exc


for name, stub in (("fastapi", _stub_fastapi), ("pika", _stub_pika)):
    try:
        importlib.import_module(name)
    except ImportError:
        stub()
