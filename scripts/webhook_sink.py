"""Demo webhook receiver.

``POST /webhook`` accepts notifications and stores the last 100 of them
(``GET /received`` returns them, ``DELETE /received`` clears them).
``POST /fail`` always responds with HTTP 500 and is handy for reproducing
retries and dead-lettering.
"""

from __future__ import annotations

import logging
import os
from typing import Any

import uvicorn
from common_tools.logging import setup_logging
from fastapi import FastAPI, Request, status
from fastapi.responses import JSONResponse

logger = logging.getLogger("scripts.webhook_sink")

app = FastAPI(title="Webhook sink", version="1.0.0")

_MAX_RECEIVED = 100
_received: list[dict[str, Any]] = []


async def _optional_json(request: Request) -> dict[str, Any]:
    try:
        payload = await request.json()
    except Exception:
        return {}
    return payload if isinstance(payload, dict) else {"payload": payload}


@app.post("/webhook")
async def receive_webhook(request: Request) -> dict[str, bool]:
    payload = await request.json()
    record = {
        "headers": {key.lower(): value for key, value in request.headers.items()},
        "payload": payload,
    }
    _received.append(record)
    del _received[:-_MAX_RECEIVED]
    logger.info(
        "webhook received",
        extra={
            "event_id": payload.get("event_id"),
            "payment_id": payload.get("payment_id"),
            "status": payload.get("status"),
            "webhook_attempt": request.headers.get("x-webhook-attempt"),
        },
    )
    return {"received": True}


@app.post("/fail")
async def fail_webhook(request: Request) -> JSONResponse:
    payload = await _optional_json(request)
    logger.warning(
        "simulated webhook failure",
        extra={
            "payment_id": payload.get("payment_id"),
            "webhook_attempt": request.headers.get("x-webhook-attempt"),
        },
    )
    return JSONResponse(
        status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
        content={"detail": "simulated webhook failure"},
    )


@app.get("/received")
async def list_received() -> list[dict[str, Any]]:
    return list(_received)


@app.delete("/received", status_code=status.HTTP_204_NO_CONTENT)
async def clear_received() -> None:
    _received.clear()


def main() -> None:
    port = int(os.environ.get("WEBHOOK_SINK_PORT", "9000"))
    setup_logging(os.environ.get("LOG_LEVEL", "INFO"), service_name="webhook-sink")
    uvicorn.run(app, host="0.0.0.0", port=port, log_config=None, access_log=False)


if __name__ == "__main__":
    main()
