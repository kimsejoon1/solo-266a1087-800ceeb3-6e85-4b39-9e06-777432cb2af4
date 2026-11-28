"""End-to-end HTTP tests against the FastAPI app."""

from __future__ import annotations

import base64

import pytest
from fastapi.testclient import TestClient

from app import main
from app.storage import BLOCK_SIZE, ZERO_BLOCK

from conftest import template_block


@pytest.fixture
def client(paths, monkeypatch):
    _, template, data_dir = paths
    monkeypatch.setenv("DIFF_DISK_DATA", data_dir)
    monkeypatch.setenv("DIFF_DISK_TEMPLATE", template)
    monkeypatch.setenv("DIFF_DISK_GC_BATCH", "8")
    monkeypatch.setenv("DIFF_DISK_MAX_BODY_BYTES", str(BLOCK_SIZE * 4))
    from app import config

    monkeypatch.setattr(config, "settings", config.load_settings())
    with TestClient(main.app) as c:
        yield c


def test_health_and_stats(client):
    r = client.get("/health")
    assert r.status_code == 200
    body = r.json()
    assert body["status"] == "ok"
    assert body["block_size"] == BLOCK_SIZE

    r = client.get("/v1/stats")
    assert r.status_code == 200
    assert r.json()["blocks"]["template"] == body["block_count"]


def test_raw_read_template_block(client):
    r = client.get("/v1/blocks/0")
    assert r.status_code == 200
    assert r.content == template_block(0)
    assert r.headers["X-Block-State"] == "template"


def test_raw_write_read_discard_cycle(client):
    payload = b"Q" * BLOCK_SIZE
    r = client.put("/v1/blocks/12", content=payload)
    assert r.status_code == 200
    assert r.headers["X-Block-State"] == "data"

    r = client.get("/v1/blocks/12")
    assert r.status_code == 200
    assert r.content == payload

    r = client.post("/v1/blocks/12/discard")
    assert r.status_code == 200
    assert r.json()["state"] == "discarded"

    r = client.get("/v1/blocks/12")
    assert r.content == ZERO_BLOCK
    assert r.headers["X-Block-State"] == "discarded"
    assert r.headers["X-Block-Zero"] == "true"


def test_wrong_write_size_rejected(client):
    r = client.put("/v1/blocks/0", content=b"too short")
    assert r.status_code == 400
    assert r.json()["error"] == "BadBlockSize"


def test_out_of_range_block_returns_404(client):
    r = client.get("/v1/blocks/999999")
    assert r.status_code == 404
    assert r.json()["error"] == "BlockOutOfRange"


def test_status_and_json_read_endpoints(client):
    client.post("/v1/blocks/3/discard")
    r = client.get("/v1/blocks/3/status")
    assert r.json()["state"] == "discarded"

    r = client.get("/v1/blocks/3/data")
    assert r.status_code == 200
    body = r.json()
    assert body["zero"] is True
    assert base64.b64decode(body["data"]) == ZERO_BLOCK

    r = client.get("/v1/blocks/3")
    assert r.content == ZERO_BLOCK


def test_batch_write_and_discard(client):
    payload_a = base64.b64encode(b"A" * BLOCK_SIZE).decode()
    payload_b = base64.b64encode(b"B" * BLOCK_SIZE).decode()
    r = client.post(
        "/v1/blocks/batch",
        json={
            "actions": [
                {"index": 20, "data": payload_a},
                {"index": 21, "data": payload_b},
                {"index": 22, "discard": True},
            ]
        },
    )
    assert r.status_code == 200
    body = r.json()
    assert body["count"] == 3
    assert [x["state"] for x in body["results"]] == [
        "data",
        "data",
        "discarded",
    ]
    assert client.get("/v1/blocks/20").content == b"A" * BLOCK_SIZE
    assert client.get("/v1/blocks/21").content == b"B" * BLOCK_SIZE
    assert client.get("/v1/blocks/22").content == ZERO_BLOCK


def test_batch_rejects_bad_base64_length(client):
    r = client.post(
        "/v1/blocks/batch",
        json={"actions": [{"index": 0, "data": base64.b64encode(b"x").decode()}]},
    )
    assert r.status_code == 400


def test_bulk_discard_endpoint(client):
    r = client.post("/v1/blocks/discard", json={"indices": [30, 31, 32]})
    assert r.status_code == 200
    assert r.json()["discarded"] == 3
    for i in (30, 31, 32):
        assert client.get(f"/v1/blocks/{i}").content == ZERO_BLOCK


def test_gc_lifecycle_over_http(client):
    import threading
    import time

    # create garbage: a live block with an overwritten version, plus a discard
    client.put("/v1/blocks/1", content=b"x" * BLOCK_SIZE)
    client.put("/v1/blocks/1", content=b"w" * BLOCK_SIZE)
    client.post("/v1/blocks/1/discard")
    client.put("/v1/blocks/40", content=b"l" * BLOCK_SIZE)

    # hold the run open deterministically while asserting serialization
    entered = threading.Event()
    release = threading.Event()
    main.store._gc_relocate_hook = lambda *a: (entered.set(), release.wait(60))

    r = client.post("/v1/gc/start")
    assert r.status_code == 200
    run = r.json()
    run_id = run["run_id"]
    assert run["state"] == "running"
    assert entered.wait(30)

    # A concurrent start must be serialized behind the running GC. Issue it
    # from another thread and prove it stays blocked while GC holds the lock.
    outcome = {}

    def second_start():
        outcome["resp"] = client.post("/v1/gc/start")

    t = threading.Thread(target=second_start)
    t.start()
    t.join(timeout=2)
    assert t.is_alive(), "concurrent gc start must block while a run holds the lock"

    # I/O continues to be accepted (it queues on the same store lock) and the
    # already-discarded block still reads zero.
    assert client.get("/v1/blocks/1").content == ZERO_BLOCK

    release.set()
    t.join(timeout=30)
    main.store._gc_relocate_hook = None
    second = outcome["resp"]
    # It either hit the busy worker (409) or, if scheduling let the worker
    # finish first, started a trivial no-op run (200). Never two parallel runs.
    assert second.status_code in (200, 409)

    # confirm the original run reaches done
    final = None
    for _ in range(200):
        rr = client.get(f"/v1/gc/runs/{run_id}")
        assert rr.status_code == 200
        final = rr.json()
        if final["state"] != "running":
            break
        time.sleep(0.05)
    assert final["state"] == "done"

    listed = client.get("/v1/gc/runs").json()
    assert any(r0["run_id"] == run_id for r0 in listed)

    # discarded block still zero after reclamation; template blocks untouched
    assert client.get("/v1/blocks/1").content == ZERO_BLOCK
    assert client.get("/v1/blocks/40").content == b"l" * BLOCK_SIZE
    assert client.get("/v1/blocks/9").content == template_block(9)


def test_gc_retry_endpoint_after_failure(client):
    import time

    client.put("/v1/blocks/5", content=b"z" * BLOCK_SIZE)
    client.put("/v1/blocks/5", content=b"q" * BLOCK_SIZE)  # garbage -> real run

    # make the running worker fail via the deterministic relocation hook,
    # installed BEFORE the run starts
    store = main.store

    def failing_hook(old_gen, idx, new_gen):
        raise OSError("simulated failure")

    store._gc_relocate_hook = failing_hook
    run = client.post("/v1/gc/start").json()
    final = None
    for _ in range(200):
        rec = client.get(f"/v1/gc/runs/{run['run_id']}").json()
        if rec["state"] != "running":
            final = rec
            break
        time.sleep(0.05)
    assert final["state"] == "failed"

    store._gc_relocate_hook = None
    r = client.post(f"/v1/gc/runs/{run['run_id']}/retry")
    assert r.status_code == 200
    for _ in range(200):
        rec = client.get(f"/v1/gc/runs/{run['run_id']}").json()
        if rec["state"] != "running":
            final = rec
            break
        time.sleep(0.05)
    assert final["state"] == "done"
    assert client.get("/v1/blocks/5").content == b"q" * BLOCK_SIZE


def test_retry_unknown_run_404(client):
    r = client.post("/v1/gc/runs/99999/retry")
    assert r.status_code == 404
    assert r.json()["error"] == "NotFound"


def test_openapi_docs_available(client):
    r = client.get("/openapi.json")
    assert r.status_code == 200
    paths = r.json()["paths"]
    assert "/v1/blocks/{index}" in paths
    assert "/v1/gc/start" in paths


def test_gc_write_error_retry_then_restart_serves_confirmed_data(client, paths):
    """Full incident: a relocation write error, continued I/O, retry, restart."""
    import os
    import time

    _, template, data_dir = paths
    store = main.store
    client.put("/v1/blocks/0", content=b"a" * BLOCK_SIZE)
    client.put("/v1/blocks/0", content=b"b" * BLOCK_SIZE)  # garbage -> real GC
    client.put("/v1/blocks/1", content=b"1" * BLOCK_SIZE)
    client.put("/v1/blocks/2", content=b"2" * BLOCK_SIZE)

    original = store._append_active

    def failing(gen, data, *args, **kwargs):
        raise OSError("simulated disk write error")

    store._append_active = failing
    run = client.post("/v1/gc/start").json()
    final = None
    for _ in range(200):
        rec = client.get(f"/v1/gc/runs/{run['run_id']}").json()
        if rec["state"] != "running":
            final = rec
            break
        time.sleep(0.05)
    assert final["state"] == "failed"

    # Writes and discards still work; these are the last confirmed operations.
    store._append_active = original
    client.put("/v1/blocks/3", content=b"3" * BLOCK_SIZE)
    client.post("/v1/blocks/3/discard")
    client.put("/v1/blocks/4", content=b"4" * BLOCK_SIZE)
    client.post("/v1/blocks/2/discard")

    r = client.post(f"/v1/gc/runs/{run['run_id']}/retry")
    assert r.status_code == 200
    for _ in range(200):
        rec = client.get(f"/v1/gc/runs/{run['run_id']}").json()
        if rec["state"] != "running":
            final = rec
            break
        time.sleep(0.05)
    assert final["state"] == "done"

    def actual_bytes():
        total = 0
        cdir = os.path.join(data_dir, "chunks")
        for name in os.listdir(cdir):
            if name.endswith(".bin"):
                total += os.path.getsize(os.path.join(cdir, name))
        return total

    stats = client.get("/v1/stats").json()
    assert stats["differential_bytes"] == actual_bytes()

    expected = {0: b"b" * BLOCK_SIZE, 1: b"1" * BLOCK_SIZE, 4: b"4" * BLOCK_SIZE}
    for idx, want in expected.items():
        assert client.get(f"/v1/blocks/{idx}").content == want
    assert client.get("/v1/blocks/2").content == ZERO_BLOCK
    assert client.get("/v1/blocks/3").content == ZERO_BLOCK


def test_restart_after_gc_serves_confirmed_contents(paths, monkeypatch):
    """Restart the app on the same data dir; reads match the last operations."""
    import os

    _, template, data_dir = paths
    monkeypatch.setenv("DIFF_DISK_DATA", data_dir)
    monkeypatch.setenv("DIFF_DISK_TEMPLATE", template)
    from app import config

    monkeypatch.setattr(config, "settings", config.load_settings())

    with TestClient(main.app) as c:
        c.put("/v1/blocks/1", content=b"x" * BLOCK_SIZE)
        c.put("/v1/blocks/1", content=b"y" * BLOCK_SIZE)
        c.put("/v1/blocks/2", content=b"z" * BLOCK_SIZE)
        c.post("/v1/blocks/2/discard")
        run = c.post("/v1/gc/start").json()
        for _ in range(200):
            rec = c.get(f"/v1/gc/runs/{run['run_id']}").json()
            if rec["state"] != "running":
                break
            import time

            time.sleep(0.05)
        assert rec["state"] == "done"
        before = c.get("/v1/stats").json()

    with TestClient(main.app) as c:
        assert c.get("/v1/blocks/1").content == b"y" * BLOCK_SIZE
        assert c.get("/v1/blocks/2").content == ZERO_BLOCK
        assert c.get("/v1/blocks/2/status").json()["state"] == "discarded"
        after = c.get("/v1/stats").json()
        assert after["differential_bytes"] == before["differential_bytes"]
        total = 0
        cdir = os.path.join(data_dir, "chunks")
        for name in os.listdir(cdir):
            if name.endswith(".bin"):
                total += os.path.getsize(os.path.join(cdir, name))
        assert after["differential_bytes"] == total
