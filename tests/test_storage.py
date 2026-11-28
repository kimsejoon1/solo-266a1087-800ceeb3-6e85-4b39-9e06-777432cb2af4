"""Storage engine tests: block semantics, discard, persistence and reclamation."""

from __future__ import annotations

import os
import threading

import pytest

from app.storage import (
    BLOCK_SIZE,
    CHUNK_DELETED,
    GC_DONE,
    GC_FAILED,
    GC_RUNNING,
    BadBlockSize,
    BlockOutOfRange,
    DiskStore,
    GCConflict,
    ZERO_BLOCK,
)

from conftest import template_block


def test_unwritten_block_reads_template(store):
    assert store.read_block(0) == template_block(0)
    assert store.read_block(42) == template_block(42)
    assert store.block_status(7) == "template"
    assert store.stats()["blocks"]["template"] == store.block_count


def test_write_then_read_returns_new_content(store):
    payload = b"A" * BLOCK_SIZE
    store.write_block(3, payload)
    assert store.read_block(3) == payload
    assert store.block_status(3) == "data"
    # neighbors still come from the template
    assert store.read_block(4) == template_block(4)


def test_writes_must_be_exactly_one_block(store):
    with pytest.raises(BadBlockSize):
        store.write_block(0, b"short")
    with pytest.raises(BadBlockSize):
        store.write_block(0, b"x" * (BLOCK_SIZE + 1))


def test_index_validation(store):
    with pytest.raises(BlockOutOfRange):
        store.read_block(store.block_count)
    with pytest.raises(BlockOutOfRange):
        store.read_block(-1)


def test_discard_reads_zero_until_rewritten(store):
    store.discard_block(5)
    assert store.read_block(5) == ZERO_BLOCK
    assert store.block_status(5) == "discarded"

    # rewrite revives the block
    store.write_block(5, b"B" * BLOCK_SIZE)
    assert store.read_block(5) == b"B" * BLOCK_SIZE
    assert store.block_status(5) == "data"

    # discard again
    store.discard_block(5)
    assert store.read_block(5) == ZERO_BLOCK


def test_discard_persists_across_restart(paths):
    _, template, data_dir = paths
    s1 = DiskStore(data_dir=data_dir, template_path=template)
    s1.discard_block(9)
    s1.write_block(10, b"C" * BLOCK_SIZE)
    s1.discard_block(10)
    s1.close()

    s2 = DiskStore(data_dir=data_dir, template_path=template)
    try:
        assert s2.read_block(9) == ZERO_BLOCK
        assert s2.block_status(9) == "discarded"
        assert s2.read_block(10) == ZERO_BLOCK
        assert s2.block_status(10) == "discarded"
        assert s2.read_block(11) == template_block(11)
    finally:
        s2.close()


def test_written_data_persists_across_restart(paths):
    _, template, data_dir = paths
    s1 = DiskStore(data_dir=data_dir, template_path=template)
    s1.write_block(2, b"D" * BLOCK_SIZE)
    s1.close()

    s2 = DiskStore(data_dir=data_dir, template_path=template)
    try:
        assert s2.read_block(2) == b"D" * BLOCK_SIZE
    finally:
        s2.close()


def test_short_template_final_block_reads_zero_padded(tmp_path):
    template = tmp_path / "t.img"
    # 1.5 blocks: the last logical block is half template, half zero padding
    with open(template, "wb") as f:
        f.write(b"T" * BLOCK_SIZE + b"U" * (BLOCK_SIZE // 2))
    s = DiskStore(str(tmp_path / "d"), str(template))
    try:
        assert s.block_count == 2
        assert s.read_block(0) == b"T" * BLOCK_SIZE
        tail = s.read_block(1)
        assert tail[: BLOCK_SIZE // 2] == b"U" * (BLOCK_SIZE // 2)
        assert tail[BLOCK_SIZE // 2 :] == b"\x00" * (BLOCK_SIZE // 2)
    finally:
        s.close()


# --------------------------------------------------------------------- GC
def _chunk_files(store):
    return sorted(
        f for f in os.listdir(store.chunks_dir) if f.endswith(".bin")
    )


def test_gc_reclaims_garbage_and_keeps_live_data(store):
    # block 1 overwritten several times -> only the last copy is live
    for ch in (b"0", b"1", b"2"):
        store.write_block(1, ch * BLOCK_SIZE)
    store.write_block(2, b"X" * BLOCK_SIZE)
    store.discard_block(3)
    store.discard_block(4)

    before = store.stats()
    assert before["garbage_bytes"] >= 2 * BLOCK_SIZE
    assert len(_chunk_files(store)) == 1

    run = store.start_gc()
    result = store.wait_for_gc(run["run_id"])
    assert result["state"] == GC_DONE
    assert result["bytes_reclaimed"] >= 2 * BLOCK_SIZE

    # semantic contents unchanged
    assert store.read_block(1) == b"2" * BLOCK_SIZE
    assert store.read_block(2) == b"X" * BLOCK_SIZE
    assert store.read_block(3) == ZERO_BLOCK
    assert store.read_block(4) == ZERO_BLOCK
    assert store.read_block(5) == template_block(5)

    # old chunk file removed, only the new active generation remains
    assert len(_chunk_files(store)) == 1
    after = store.stats()
    # live blocks 1 and 2 relocated into the new chunk; discarded blocks hold
    # no data; the rest still resolves from the read-only template.
    assert after["differential_bytes"] == 2 * BLOCK_SIZE
    assert after["live_bytes"] == 2 * BLOCK_SIZE
    assert after["garbage_bytes"] == 0
    assert after["blocks"]["discarded"] == 2


def test_gc_with_nothing_to_reclaim_is_noop(store):
    run = store.start_gc()
    assert run["state"] == GC_DONE
    assert run["error"] == "nothing to reclaim"
    assert store.active_gen == 1  # no generation churn


def test_concurrent_gc_writes_land_in_new_generation_and_remain_readable(store):
    store.write_block(0, b"a" * BLOCK_SIZE)
    store.write_block(0, b"b" * BLOCK_SIZE)  # garbage -> real GC run
    started = threading.Event()

    def hook(old_gen, idx, new_gen):
        started.set()
        # writes after GC started must not touch the sealed chunk
        store.write_block(6, b"F" * BLOCK_SIZE)

    store._gc_relocate_hook = hook
    try:
        run = store.start_gc()
        sealed_gen = run["old_gens"][0]
        result = store.wait_for_gc(run["run_id"], timeout=30)
    finally:
        store._gc_relocate_hook = None
    assert started.is_set()
    assert result["state"] == GC_DONE

    row = store._db.execute(
        "SELECT gen FROM blocks WHERE block_index=6"
    ).fetchone()
    assert row["gen"] != sealed_gen
    assert store.read_block(6) == b"F" * BLOCK_SIZE
    assert store.read_block(0) == b"b" * BLOCK_SIZE


def test_rewrite_during_gc_wins_over_relocation(store):
    store.write_block(7, b"o" * BLOCK_SIZE)
    store.write_block(7, b"p" * BLOCK_SIZE)  # garbage -> real GC
    fired = threading.Event()

    def hook(old_gen, idx, new_gen):
        if idx == 7 and not fired.is_set():
            fired.set()
            # Concurrent client rewrite while the GC worker holds the same
            # lock: the conditional UPDATE must make this rewrite win.
            store.write_block(7, b"n" * BLOCK_SIZE)

    store._gc_relocate_hook = hook
    try:
        run = store.start_gc()
        result = store.wait_for_gc(run["run_id"], timeout=30)
    finally:
        store._gc_relocate_hook = None
    assert fired.is_set()
    assert result["state"] == GC_DONE
    assert store.read_block(7) == b"n" * BLOCK_SIZE
    assert store.block_status(7) == "data"


def test_discard_during_gc_makes_block_zero(store):
    store.write_block(8, b"G" * BLOCK_SIZE)
    run = store.start_gc()
    store.discard_block(8)
    result = store.wait_for_gc(run["run_id"])
    assert result["state"] == GC_DONE
    assert store.read_block(8) == ZERO_BLOCK
    assert store.block_status(8) == "discarded"


def test_only_one_gc_run_at_a_time(store):
    store.write_block(0, b"a" * BLOCK_SIZE)
    store.write_block(0, b"b" * BLOCK_SIZE)  # garbage -> real GC run
    entered = threading.Event()
    release = threading.Event()

    def hook(old_gen, idx, new_gen):
        entered.set()
        release.wait(timeout=60)

    store._gc_relocate_hook = hook
    outcome = {}
    try:
        first = store.start_gc()
        assert entered.wait(timeout=30)

        # While the worker is parked inside the hook it still holds the store
        # lock, so a concurrent start_gc blocks rather than starting a second
        # run. Run it from another thread and prove it is still blocked.
        def try_second():
            try:
                outcome["run"] = store.start_gc()
            except GCConflict as exc:
                outcome["conflict"] = str(exc)

        t = threading.Thread(target=try_second)
        t.start()
        t.join(timeout=2)
        assert t.is_alive(), "second start_gc must block while GC holds the lock"

        release.set()  # let the worker finish
        t.join(timeout=30)
        assert not t.is_alive()
        # Once unblocked the call either observed the busy worker (conflict)
        # or, if scheduling let the worker finish first, observed no run.
        assert "conflict" in outcome or outcome.get("run", {}).get("state") in (
            GC_DONE,
            GC_RUNNING,
        )
        assert store.wait_for_gc(first["run_id"], timeout=60)["state"] == GC_DONE
    finally:
        store._gc_relocate_hook = None
        release.set()
    # after completion a new run is allowed
    second = store.start_gc()
    assert second["state"] == GC_DONE  # nothing left to reclaim


def test_gc_failure_can_be_retried_and_succeeds(store):
    store.write_block(0, b"a" * BLOCK_SIZE)
    store.write_block(1, b"b" * BLOCK_SIZE)
    store.write_block(0, b"c" * BLOCK_SIZE)  # garbage -> real GC run

    def failing_hook(old_gen, idx, new_gen):
        raise OSError("simulated disk failure")

    store._gc_relocate_hook = failing_hook
    run = store.start_gc()
    run_id = run["run_id"]
    result = store.wait_for_gc(run_id, timeout=30)
    store._gc_relocate_hook = None

    assert result["state"] == GC_FAILED
    assert "simulated disk failure" in result["error"]

    # confirmed data is still served while the run is failed
    assert store.read_block(0) == b"c" * BLOCK_SIZE
    assert store.read_block(1) == b"b" * BLOCK_SIZE

    retried = store.retry_gc(run_id)
    assert retried["state"] == GC_RUNNING
    final = store.wait_for_gc(run_id, timeout=30)
    assert final["state"] == GC_DONE
    assert store.read_block(0) == b"c" * BLOCK_SIZE
    assert store.read_block(1) == b"b" * BLOCK_SIZE
    assert len(_chunk_files(store)) == 1


def test_gc_interrupted_by_process_exit_resumes_on_restart(paths):
    import time
    import sqlite3

    _, template, data_dir = paths
    s = DiskStore(data_dir=data_dir, template_path=template, gc_batch_size=4)
    for i in range(10):
        s.write_block(i, bytes([0xAA]) * BLOCK_SIZE)
    s.close()

    # Emulate a crash mid-GC directly on the persisted state: gen 1 is sealed,
    # empty gen 2 exists, active_gen points at 2, and a "running" run record
    # references gen 1. No data was relocated before the crash.
    db = sqlite3.connect(os.path.join(data_dir, "meta.sqlite"))
    db.execute("PRAGMA busy_timeout=5000")
    db.execute("BEGIN IMMEDIATE")
    chunk2 = os.path.join(data_dir, "chunks", "chunk-2.bin")
    with open(chunk2, "wb"):
        pass
    db.execute(
        "INSERT INTO chunks(gen,path,size,state) VALUES(?,?,0,?)",
        (2, chunk2, "active"),
    )
    db.execute("UPDATE chunks SET state='sealed' WHERE gen=1")
    db.execute("UPDATE meta SET value='2' WHERE key='active_gen'")
    now = time.time()
    db.execute(
        "INSERT INTO gc_runs(state,old_gens,created_at,updated_at) "
        "VALUES(?,?,?,?)",
        (GC_RUNNING, "1", now, now),
    )
    interrupted_id = db.execute("SELECT MAX(run_id) FROM gc_runs").fetchone()[0]
    db.execute("COMMIT")
    db.close()

    s2 = DiskStore(data_dir=data_dir, template_path=template, gc_batch_size=4)
    try:
        # interrupted run marked failed on recovery
        record = s2.get_gc_run(interrupted_id)
        assert record["state"] == GC_FAILED
        # data survived and still reads from the sealed chunk
        for i in range(10):
            assert s2.read_block(i) == bytes([0xAA]) * BLOCK_SIZE

        retried = s2.retry_gc(interrupted_id)
        final = s2.wait_for_gc(retried["run_id"], timeout=30)
        assert final["state"] == GC_DONE
        for i in range(10):
            assert s2.read_block(i) == bytes([0xAA]) * BLOCK_SIZE
        gens = [
            r["gen"]
            for r in s2._db.execute(
                "SELECT gen FROM chunks WHERE state != ?", (CHUNK_DELETED,)
            ).fetchall()
        ]
        assert gens == [2]
        assert not os.path.exists(
            os.path.join(data_dir, "chunks", "chunk-1.bin")
        )
    finally:
        s2.close()


def test_parallel_clients_during_gc_see_linearizable_io(store):
    n = 32
    errors = []

    def writer(base):
        try:
            for round_no in range(5):
                idx = base
                payload = bytes([(base + round_no) & 0xFF]) * BLOCK_SIZE
                store.write_block(idx, payload)
                got = store.read_block(idx)
                assert got == payload
                if round_no == 2:
                    store.discard_block(idx)
                    assert store.read_block(idx) == ZERO_BLOCK
        except Exception as exc:  # pragma: no cover - test failure reporting
            errors.append(exc)

    store.start_gc()  # gc runs concurrently with the workers
    threads = [threading.Thread(target=writer, args=(i,)) for i in range(n)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()

    assert not errors
    run = store.list_gc_runs(limit=1)[0]
    store.wait_for_gc(run["run_id"], timeout=30)
    for i in range(n):
        # last action per block: round 4 rewrite
        assert store.read_block(i) == bytes([(i + 4) & 0xFF]) * BLOCK_SIZE


# --------------------------------------------------- disk-error / upgrade
def _actual_chunk_bytes(store):
    total = 0
    for name in _chunk_files(store):
        total += os.path.getsize(os.path.join(store.chunks_dir, name))
    return total


def test_gc_write_error_retry_without_restart_survives_restart(paths):
    """A relocation write error, retried in-process, must not lose data.

    The old code appended at the real EOF while recording a size derived from
    the *stored* size, so an orphan tail made committed references sit past the
    recorded size; the next startup truncated the file and broke reads.
    """
    _, template, data_dir = paths
    s = DiskStore(data_dir=data_dir, template_path=template, gc_batch_size=4)
    try:
        for i in range(8):
            s.write_block(i, bytes([0x10 + i]) * BLOCK_SIZE)
        # garbage so GC really relocates
        s.write_block(0, b"A" * BLOCK_SIZE)
        s.write_block(1, b"B" * BLOCK_SIZE)

        original = s._append_active
        calls = {"n": 0}

        def flaky(gen, data, *args, **kwargs):
            calls["n"] += 1
            if calls["n"] == 3:
                # Simulate a disk write that leaves junk behind, then fails.
                fd = s._fd(gen)
                os.write(fd.fileno(), b"partial-garbage")
                raise OSError("simulated disk write error")
            return original(gen, data, *args, **kwargs)

        s._append_active = flaky
        run = s.start_gc()
        failed = s.wait_for_gc(run["run_id"], timeout=30)
        assert failed["state"] == GC_FAILED

        # The store stays readable/writable/discardable after the failure.
        # Only a discard here: a block *write* would append past the orphan
        # tail and incidentally repair the size, hiding the original bug.
        assert s.read_block(2) == bytes([0x12]) * BLOCK_SIZE
        s.discard_block(3)
        assert s.read_block(3) == ZERO_BLOCK

        s._append_active = original
        retried = s.retry_gc(run["run_id"])
        done = s.wait_for_gc(retried["run_id"], timeout=30)
        assert done["state"] == GC_DONE

        # differential_bytes always reflects real file lengths
        assert s.stats()["differential_bytes"] == _actual_chunk_bytes(s)
    finally:
        s._append_active = original
        s.close()

    # Restart: every block serves its last confirmed content; discarded
    # blocks read zero.
    s2 = DiskStore(data_dir=data_dir, template_path=template)
    try:
        expected = {
            0: b"A" * BLOCK_SIZE,
            1: b"B" * BLOCK_SIZE,
            2: bytes([0x12]) * BLOCK_SIZE,
            5: bytes([0x15]) * BLOCK_SIZE,
            6: bytes([0x16]) * BLOCK_SIZE,
            7: bytes([0x17]) * BLOCK_SIZE,
        }
        for idx, want in expected.items():
            assert s2.read_block(idx) == want
        assert s2.read_block(3) == ZERO_BLOCK
        assert s2.block_status(3) == "discarded"
        assert s2.stats()["differential_bytes"] == _actual_chunk_bytes(s2)
    finally:
        s2.close()


def test_store_remains_writable_and_discardable_after_gc_failure(paths):
    """A failed relocation must not poison subsequent writes/discards."""
    _, template, data_dir = paths
    s = DiskStore(data_dir=data_dir, template_path=template, gc_batch_size=4)
    original = s._append_active
    try:
        for i in range(6):
            s.write_block(i, bytes([0x20 + i]) * BLOCK_SIZE)
        s.write_block(0, b"A" * BLOCK_SIZE)

        def failing(gen, data, *args, **kwargs):
            raise OSError("simulated disk write error")

        s._append_active = failing
        run = s.start_gc()
        assert s.wait_for_gc(run["run_id"], timeout=30)["state"] == GC_FAILED

        # Fault cleared: the store must still accept writes and discards, and
        # these become each block's last confirmed operation.
        s._append_active = original
        s.write_block(1, b"C" * BLOCK_SIZE)
        s.write_block(2, b"D" * BLOCK_SIZE)
        s.discard_block(2)
        s.discard_block(4)
        retried = s.retry_gc(run["run_id"])
        assert s.wait_for_gc(retried["run_id"], timeout=30)["state"] == GC_DONE
        assert s.stats()["differential_bytes"] == _actual_chunk_bytes(s)
    finally:
        s._append_active = original
        s.close()

    s2 = DiskStore(data_dir=data_dir, template_path=template)
    try:
        assert s2.read_block(0) == b"A" * BLOCK_SIZE
        assert s2.read_block(1) == b"C" * BLOCK_SIZE
        assert s2.read_block(2) == ZERO_BLOCK
        assert s2.read_block(3) == bytes([0x23]) * BLOCK_SIZE
        assert s2.read_block(4) == ZERO_BLOCK
        assert s2.read_block(5) == bytes([0x25]) * BLOCK_SIZE
    finally:
        s2.close()


def test_stats_differential_bytes_equals_actual_files_after_gc(store):
    store.write_block(0, b"a" * BLOCK_SIZE)
    store.write_block(0, b"b" * BLOCK_SIZE)
    store.write_block(1, b"c" * BLOCK_SIZE)
    run = store.start_gc()
    assert store.wait_for_gc(run["run_id"], timeout=30)["state"] == GC_DONE
    assert store.stats()["differential_bytes"] == _actual_chunk_bytes(store)


def test_upgrade_recovery_keeps_referenced_tail_and_drops_junk_tail(paths):
    """Old versions could commit refs past the recorded chunk size."""
    import sqlite3

    _, template, data_dir = paths
    s = DiskStore(data_dir=data_dir, template_path=template)
    try:
        s.write_block(0, b"0" * BLOCK_SIZE)
        s.write_block(1, b"1" * BLOCK_SIZE)
        s.write_block(5, b"5" * BLOCK_SIZE)
        gen = s.active_gen
        chunk_path = s._chunk_path(gen)
        s.close()

        # Simulate the old bug: a relocated block's bytes were appended and
        # its row committed, but chunks.size was left at the pre-append value.
        # A failed later batch then appended more (unreferenced) tail bytes.
        payload = b"R" * BLOCK_SIZE
        with open(chunk_path, "ab") as f:
            offset = f.tell()
            f.write(payload)
            f.flush()
            os.fsync(f.fileno())
        junk_len = 777
        with open(chunk_path, "ab") as f:
            f.write(b"J" * junk_len)
            f.flush()
            os.fsync(f.fileno())

        db = sqlite3.connect(os.path.join(data_dir, "meta.sqlite"))
        db.execute("BEGIN IMMEDIATE")
        db.execute(
            "UPDATE blocks SET state=1, gen=?, offset=?, length=? "
            "WHERE block_index=?",
            (gen, offset, BLOCK_SIZE, 5),
        )
        # chunks.size intentionally left unchanged (old-buggy metadata)
        db.execute("COMMIT")
        db.close()

        repaired = DiskStore(data_dir=data_dir, template_path=template)
        try:
            assert repaired.read_block(5) == payload
            assert repaired.read_block(0) == b"0" * BLOCK_SIZE
            assert repaired.read_block(1) == b"1" * BLOCK_SIZE
            # junk tail removed, referenced tail kept
            assert os.path.getsize(chunk_path) == offset + BLOCK_SIZE
            assert repaired.stats()["differential_bytes"] == _actual_chunk_bytes(
                repaired
            )
        finally:
            repaired.close()
    finally:
        try:
            s.close()
        except Exception:
            pass
