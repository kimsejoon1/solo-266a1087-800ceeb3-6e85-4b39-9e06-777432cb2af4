"""FastAPI application: single-machine differential disk service.

Block endpoints serve raw 4 KiB octet streams (natural for callers that read
and write fixed-size blocks); JSON batch endpoints are provided for mixed
write/discard requests and convenience tooling.
"""

from __future__ import annotations

import base64
import binascii
import contextlib

from fastapi import FastAPI, Request, Response
from fastapi.responses import JSONResponse

from . import storage
from . import config
from .schemas import (
    BatchResponse,
    BlockAction,
    GCRunResponse,
    HealthResponse,
    ReadResponse,
    StatsResponse,
    StatusResponse,
)
from .storage import (
    BadBlockSize,
    BLOCK_SIZE,
    DiskError,
    DiskStore,
    GCConflict,
    BlockOutOfRange,
    NotFound,
)

@contextlib.asynccontextmanager
async def lifespan(_app: FastAPI):
    global store
    current = config.load_settings()
    store = DiskStore(
        data_dir=current.data_dir,
        template_path=current.template_path,
        gc_batch_size=current.gc_batch_size,
    )
    try:
        yield
    finally:
        if store is not None:
            store.close()
            store = None


app = FastAPI(
    title="Differential Disk API",
    version="1.0.0",
    description=(
        "4 KiB block differential disk over a read-only template, with "
        "discard (TRIM) semantics and space reclamation (mark-sweep GC)."
    ),
    lifespan=lifespan,
)

store: DiskStore | None = None


# ---------------------------------------------------------------- error map
@app.exception_handler(DiskError)
async def _disk_error_handler(_request: Request, exc: DiskError) -> JSONResponse:
    if isinstance(exc, GCConflict):
        status = 409
    elif isinstance(exc, (BlockOutOfRange, NotFound)):
        status = 404
    elif isinstance(exc, BadBlockSize):
        status = 400
    else:
        status = 500
    return JSONResponse(
        status_code=status, content={"error": type(exc).__name__, "detail": str(exc)}
    )


async def _read_limited_body(request: Request) -> bytes:
    limit = config.settings.max_body_bytes
    body = await request.body()
    if len(body) > limit:
        raise BadBlockSize(
            f"request body {len(body)} bytes exceeds limit {limit}"
        )
    return body


# ------------------------------------------------------------------- health
@app.get("/health", response_model=HealthResponse, tags=["meta"])
def health() -> HealthResponse:
    return HealthResponse(
        status="ok",
        block_count=store.block_count,
        block_size=BLOCK_SIZE,
        gc_running=store.gc_running(),
    )


@app.get("/v1/stats", response_model=StatsResponse, tags=["meta"])
def get_stats() -> StatsResponse:
    return StatsResponse(**store.stats())


# -------------------------------------------------------------- raw blocks
@app.get(
    "/v1/blocks/{index}",
    tags=["blocks"],
    responses={200: {"content": {"application/octet-stream": {}}}},
)
def read_block(index: int) -> Response:
    """Read one 4 KiB block as raw bytes.

    State is carried in ``X-Block-State`` (template|data|discarded); discarded
    blocks always return 4096 zero bytes until rewritten.
    """
    data = store.read_block(index)
    state = store.block_status(index)
    return Response(
        content=data,
        media_type="application/octet-stream",
        headers={
            "X-Block-State": state,
            "X-Block-Zero": "true" if data == storage.ZERO_BLOCK else "false",
        },
    )


@app.put(
    "/v1/blocks/{index}",
    tags=["blocks"],
    responses={200: {"content": {"application/octet-stream": {}}}},
)
async def write_block(index: int, request: Request) -> Response:
    """Write one 4 KiB block (raw ``application/octet-stream`` body).

    Writing a previously discarded block revives it: subsequent reads return
    the new content, not zeros.
    """
    body = await _read_limited_body(request)
    if len(body) != BLOCK_SIZE:
        raise BadBlockSize(
            f"write body must be exactly {BLOCK_SIZE} bytes, got {len(body)}"
        )
    store.write_block(index, body)
    return Response(
        content=body,
        media_type="application/octet-stream",
        headers={"X-Block-State": storage.STATE_NAMES[storage.STATE_DATA]},
    )


@app.post("/v1/blocks/{index}/discard", tags=["blocks"])
def discard_block(index: int) -> StatusResponse:
    """Discard (TRIM) one block. Reads return zero until rewritten."""
    store.discard_block(index)
    return StatusResponse(
        index=index, state=storage.STATE_NAMES[storage.STATE_DISCARDED]
    )


@app.get("/v1/blocks/{index}/status", tags=["blocks"])
def block_status(index: int) -> StatusResponse:
    return StatusResponse(index=index, state=store.block_status(index))


# --------------------------------------------------------- JSON convenience
@app.get("/v1/blocks/{index}/data", response_model=ReadResponse, tags=["blocks"])
def read_block_json(index: int) -> ReadResponse:
    """JSON variant of block read (base64 payload)."""
    data = store.read_block(index)
    state = store.block_status(index)
    return ReadResponse(
        index=index,
        state=state,
        data=base64.b64encode(data).decode("ascii"),
        zero=data == storage.ZERO_BLOCK,
    )


@app.post("/v1/blocks/batch", response_model=BatchResponse, tags=["blocks"])
async def batch_actions(request: Request) -> BatchResponse:
    """Apply a batch of writes/discards, in order.

    Each action: ``{"index": n, "discard": true}`` or
    ``{"index": n, "data": "<base64 4096 bytes>"}``. Accepts either a single
    action object or ``{"actions": [...]}``.
    """
    import json

    body = await _read_limited_body(request)
    try:
        raw = json.loads(body.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise BadBlockSize(f"invalid JSON batch payload: {exc}") from exc

    if isinstance(raw, dict) and "actions" in raw:
        if not isinstance(raw["actions"], list):
            raise BadBlockSize('"actions" must be a list')
        action_dicts = raw["actions"]
    elif isinstance(raw, dict):
        action_dicts = [raw]
    else:
        raise BadBlockSize(
            'batch payload must be {"actions": [...]} or a single action object'
        )
    actions = [BlockAction.model_validate(a) for a in action_dicts]

    results = []
    for action in actions:
        if action.discard:
            store.discard_block(action.index)
            applied = True
        else:
            if action.data is None:
                raise BadBlockSize(
                    f"write action for block {action.index} requires base64 data"
                )
            try:
                payload_bytes = base64.b64decode(action.data, validate=True)
            except (binascii.Error, ValueError) as exc:
                raise BadBlockSize(f"invalid base64 for block {action.index}: {exc}")
            if len(payload_bytes) != BLOCK_SIZE:
                raise BadBlockSize(
                    f"block {action.index} payload decodes to "
                    f"{len(payload_bytes)} bytes, expected {BLOCK_SIZE}"
                )
            store.write_block(action.index, payload_bytes)
            applied = True
        results.append(
            {
                "index": action.index,
                "state": store.block_status(action.index),
                "applied": applied,
            }
        )
    return BatchResponse(results=results, count=len(results))


@app.post("/v1/blocks/discard", tags=["blocks"])
def discard_many(payload: dict) -> dict:
    """Discard many blocks: ``{"indices": [0, 7, 12]}``."""
    indices = payload.get("indices")
    if not isinstance(indices, list) or not all(
        isinstance(i, int) and not isinstance(i, bool) for i in indices
    ):
        raise BadBlockSize('payload must be {"indices": [int, ...]}')
    count = store.discard_blocks(indices)
    return {"discarded": count}


# -------------------------------------------------------------------- GC API
@app.post("/v1/gc/start", response_model=GCRunResponse, tags=["gc"])
def gc_start() -> GCRunResponse:
    """Start a reclamation run; returns immediately, work runs in background."""
    return GCRunResponse(**store.start_gc())


@app.get("/v1/gc/runs", response_model=list[GCRunResponse], tags=["gc"])
def gc_list(limit: int = 20) -> list[GCRunResponse]:
    return [GCRunResponse(**r) for r in store.list_gc_runs(limit)]


@app.get("/v1/gc/runs/{run_id}", response_model=GCRunResponse, tags=["gc"])
def gc_get(run_id: int) -> GCRunResponse:
    run = store.get_gc_run(run_id)
    if run is None:
        raise NotFound(f"gc run {run_id} not found")
    return GCRunResponse(**run)


@app.post("/v1/gc/runs/{run_id}/retry", response_model=GCRunResponse, tags=["gc"])
def gc_retry(run_id: int) -> GCRunResponse:
    """Retry a failed run. Already-confirmed writes and discards stay intact."""
    return GCRunResponse(**store.retry_gc(run_id))
