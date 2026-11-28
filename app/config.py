"""Application configuration from environment variables."""

from __future__ import annotations

import os
from dataclasses import dataclass


@dataclass(frozen=True)
class Settings:
    data_dir: str
    template_path: str
    gc_batch_size: int
    max_body_bytes: int


def load_settings() -> Settings:
    data_dir = os.environ.get("DIFF_DISK_DATA", "/data")
    template_path = os.environ.get("DIFF_DISK_TEMPLATE", "/data/template.img")
    gc_batch_size = int(os.environ.get("DIFF_DISK_GC_BATCH", "256"))
    max_body_bytes = int(
        os.environ.get("DIFF_DISK_MAX_BODY_BYTES", str(4096 * 4))
    )
    return Settings(
        data_dir=data_dir,
        template_path=template_path,
        gc_batch_size=gc_batch_size,
        max_body_bytes=max_body_bytes,
    )


# Re-importable module-level singleton; tests call reload_settings().
settings = load_settings()


def reload_settings() -> Settings:
    global settings
    settings = load_settings()
    return settings
