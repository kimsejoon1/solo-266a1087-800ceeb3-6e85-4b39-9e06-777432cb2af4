"""Shared pytest fixtures.

Run with:

    PYTHONPATH=.pylibs/lib/python3.11/site-packages:. \\
        .pylibs/bin/python -m pytest    # if a venv exists
or:
    PYTHONPATH=.pylibs/lib/python3.11/site-packages:. python3 -m pytest
"""

from __future__ import annotations

import os
import sys

# Make the workspace importable when pytest is driven via the local prefix.
ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if ROOT not in sys.path:
    sys.path.insert(0, ROOT)

import pytest

from app.storage import BLOCK_SIZE, DiskStore

BLOCKS = 128  # 512 KiB template
TEMPLATE_SIZE = BLOCKS * BLOCK_SIZE


def make_template(path: str, size: int = TEMPLATE_SIZE) -> bytes:
    """Write a deterministic template: block i filled with byte (i & 0xff)."""
    with open(path, "wb") as f:
        for i in range(size // BLOCK_SIZE):
            f.write(bytes([i & 0xFF]) * BLOCK_SIZE)
    return bytes(((i & 0xFF) for i in range(size)))


def template_block(i: int) -> bytes:
    return bytes([i & 0xFF]) * BLOCK_SIZE


@pytest.fixture
def paths(tmp_path):
    template = tmp_path / "template.img"
    data_dir = tmp_path / "data"
    make_template(str(template))
    return tmp_path, str(template), str(data_dir)


@pytest.fixture
def store(paths):
    _, template, data_dir = paths
    s = DiskStore(data_dir=data_dir, template_path=template, gc_batch_size=8)
    yield s
    s.close()
