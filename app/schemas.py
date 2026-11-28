"""Pydantic response/request schemas."""

from __future__ import annotations

from typing import List, Optional

from pydantic import BaseModel, Field


class BlockAction(BaseModel):
    """A single block operation in a batch request.

    ``data`` is base64-encoded raw bytes and must decode to exactly 4096 bytes
    for writes; discard actions omit it.
    """

    index: int = Field(..., ge=0, description="4 KiB block index")
    data: Optional[str] = Field(
        default=None, description="base64-encoded 4096-byte payload (writes only)"
    )
    discard: bool = Field(
        default=False, description="true to discard (TRIM) the block"
    )


class BatchResult(BaseModel):
    index: int
    state: str
    applied: bool


class BatchResponse(BaseModel):
    results: List[BatchResult]
    count: int


class ReadResponse(BaseModel):
    index: int
    state: str
    data: str  # base64
    zero: bool


class StatusResponse(BaseModel):
    index: int
    state: str


class GCRunResponse(BaseModel):
    run_id: int
    state: str
    old_gens: List[int]
    bytes_reclaimed: int
    bytes_copied: int
    error: Optional[str]
    created_at: float
    updated_at: float


class StatsResponse(BaseModel):
    block_count: int
    block_size: int
    blocks: dict
    active_gen: int
    chunks: dict
    differential_bytes: int
    live_bytes: int
    garbage_bytes: int


class HealthResponse(BaseModel):
    status: str
    block_count: int
    block_size: int
    gc_running: bool
