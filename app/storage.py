"""Differential disk storage engine.

Layout under ``data_dir``::

    meta.sqlite          # block map, chunk index, GC run records (WAL mode)
    chunks/chunk-<g>.bin # append-only differential data chunks (immutable once sealed)

Block semantics (4 KiB addressing, template is read-only):

* TEMPLATE  -- never written nor discarded: reads come from the template image
* DATA      -- differential data lives in a chunk (gen, offset, length)
* DISCARDED -- guest executed TRIM/discard: reads return zero until rewritten;
               the state survives process restarts

Reclamation is a mark-sweep style compaction.  When a GC run starts the
currently active chunk is sealed and a new generation becomes the write
target.  Live references still pointing at sealed generations are relocated
into the active generation in small batches (conditional UPDATE, so blocks
rewritten or discarded concurrently are never corrupted).  Once a sealed
chunk has zero references its file is deleted, releasing disk space.
Crashes mid-run only leave sealed chunks behind; retrying the run finishes
the relocation and deletes the files.  Confirmed writes/discards are never
rolled back.
"""

from __future__ import annotations

import os
import sqlite3
import threading
import time
from typing import Optional

BLOCK_SIZE = 4096
ZERO_BLOCK = b"\x00" * BLOCK_SIZE

# block states
STATE_TEMPLATE = 0
STATE_DATA = 1
STATE_DISCARDED = 2

STATE_NAMES = {
    STATE_TEMPLATE: "template",
    STATE_DATA: "data",
    STATE_DISCARDED: "discarded",
}

# chunk lifecycle
CHUNK_ACTIVE = "active"
CHUNK_SEALED = "sealed"
CHUNK_DELETED = "deleted"

# gc run lifecycle
GC_RUNNING = "running"
GC_DONE = "done"
GC_FAILED = "failed"


class DiskError(Exception):
    """Base class for storage errors."""


class BlockOutOfRange(DiskError):
    pass


class NotFound(DiskError):
    pass


class BadBlockSize(DiskError):
    pass


class GCConflict(DiskError):
    """A GC run is already in progress."""


class DiskStore:
    """Single-machine differential disk backed by local files and SQLite."""

    def __init__(
        self,
        data_dir: str,
        template_path: str,
        gc_batch_size: int = 256,
    ) -> None:
        self.data_dir = os.path.abspath(data_dir)
        self.template_path = os.path.abspath(template_path)
        self.chunks_dir = os.path.join(self.data_dir, "chunks")
        self.db_path = os.path.join(self.data_dir, "meta.sqlite")
        self.gc_batch_size = max(1, int(gc_batch_size))

        self._lock = threading.RLock()
        self._fds: dict[int, object] = {}
        self._template_fd = None
        self._gc_thread: Optional[threading.Thread] = None
        self._closed = False
        self._gc_generation = 0  # bumped whenever a worker finishes
        # Test/observability hooks (production code leaves them as None).
        # _gc_relocate_hook is invoked once per relocated block under the
        # store lock, inside the relocation transaction.
        self._gc_relocate_hook = None

        os.makedirs(self.chunks_dir, exist_ok=True)
        self._db = sqlite3.connect(
            self.db_path, check_same_thread=False, isolation_level=None
        )
        self._db.row_factory = sqlite3.Row
        self._db.execute("PRAGMA journal_mode=WAL")
        self._db.execute("PRAGMA synchronous=FULL")
        self._db.execute("PRAGMA busy_timeout=30000")
        self._init_schema()
        self._open_or_init()

    # ------------------------------------------------------------------ setup
    def _init_schema(self) -> None:
        self._db.executescript(
            """
            CREATE TABLE IF NOT EXISTS meta (
                key   TEXT PRIMARY KEY,
                value TEXT NOT NULL
            );
            CREATE TABLE IF NOT EXISTS blocks (
                block_index INTEGER PRIMARY KEY,
                state       INTEGER NOT NULL,
                gen         INTEGER,
                offset      INTEGER,
                length      INTEGER
            );
            CREATE TABLE IF NOT EXISTS chunks (
                gen   INTEGER PRIMARY KEY,
                path  TEXT NOT NULL,
                size  INTEGER NOT NULL DEFAULT 0,
                state TEXT NOT NULL
            );
            CREATE TABLE IF NOT EXISTS gc_runs (
                run_id          INTEGER PRIMARY KEY AUTOINCREMENT,
                state           TEXT NOT NULL,
                old_gens        TEXT NOT NULL,
                bytes_reclaimed INTEGER NOT NULL DEFAULT 0,
                bytes_copied    INTEGER NOT NULL DEFAULT 0,
                error           TEXT,
                created_at      REAL NOT NULL,
                updated_at      REAL NOT NULL
            );
            """
        )

    def _meta_get(self, key: str, default: Optional[str] = None) -> Optional[str]:
        row = self._db.execute(
            "SELECT value FROM meta WHERE key=?", (key,)
        ).fetchone()
        return row["value"] if row else default

    def _meta_set(self, key: str, value) -> None:
        self._db.execute(
            "INSERT INTO meta(key,value) VALUES(?,?) "
            "ON CONFLICT(key) DO UPDATE SET value=excluded.value",
            (key, str(value)),
        )

    def _chunk_path(self, gen: int) -> str:
        return os.path.join(self.chunks_dir, f"chunk-{gen}.bin")

    def _open_chunk_fd(self, gen: int):
        # Unbuffered: fstat/truncate must observe exactly what has been written
        # to the OS, and every append is followed by an explicit fsync anyway.
        fd = open(self._chunk_path(gen), "r+b", buffering=0)
        self._fds[gen] = fd
        return fd

    def _fd(self, gen: int):
        fd = self._fds.get(gen)
        if fd is None:
            fd = self._open_chunk_fd(gen)
        return fd

    @staticmethod
    def _fsync_dir(path: str) -> None:
        try:
            dfd = os.open(path, os.O_RDONLY)
            try:
                os.fsync(dfd)
            finally:
                os.close(dfd)
        except OSError:
            pass

    def _open_or_init(self) -> None:
        """Initialize a fresh store or recover an existing one."""
        if not os.path.exists(self.template_path):
            raise DiskError(f"template image not found: {self.template_path}")
        template_size = os.path.getsize(self.template_path)
        block_count = (template_size + BLOCK_SIZE - 1) // BLOCK_SIZE

        with self._lock:
            stored_count = self._meta_get("block_count")
            if stored_count is None:
                # fresh store
                self._db.execute("BEGIN IMMEDIATE")
                try:
                    self._meta_set("template_path", self.template_path)
                    self._meta_set("template_size", template_size)
                    self._meta_set("block_count", block_count)
                    self._meta_set("active_gen", 1)
                    self._create_chunk(1)
                    self._db.execute("COMMIT")
                except Exception:
                    self._db.execute("ROLLBACK")
                    raise
                self._fsync_dir(self.chunks_dir)
            else:
                if int(stored_count) != block_count:
                    raise DiskError(
                        "template image changed size since store was initialized "
                        f"(stored={stored_count} blocks, now={block_count})"
                    )
                self._recover()

            self._template_fd = open(self.template_path, "rb")
            self._gc_generation += 1

    def _create_chunk(self, gen: int) -> None:
        """Create an empty active chunk (caller holds transaction/lock)."""
        path = self._chunk_path(gen)
        if not os.path.exists(path):
            with open(path, "wb"):
                pass
        self._db.execute(
            "INSERT INTO chunks(gen,path,size,state) VALUES(?,?,0,?) "
            "ON CONFLICT(gen) DO NOTHING",
            (gen, path, CHUNK_ACTIVE),
        )
        self._open_chunk_fd(gen)

    def _referenced_end(self, gen: int) -> int:
        """Highest byte offset referenced by live blocks in ``gen``.

        Everything past this offset is unreferenced: either an append whose
        metadata never committed or a copy superseded by a concurrent rewrite.
        It is always safe to drop as a tail.
        """
        row = self._db.execute(
            "SELECT COALESCE(MAX(offset + length), 0) AS end FROM blocks "
            "WHERE state=? AND gen=? AND offset IS NOT NULL "
            "AND length IS NOT NULL",
            (STATE_DATA, gen),
        ).fetchone()
        return int(row["end"] or 0)

    def _truncate_chunk(self, gen: int, path: str, size: int) -> None:
        """Truncate a chunk file to ``size`` and fsync it (caller holds lock).

        A no-op when the file already has that length, so the common write
        path does not pay an fsync for nothing.
        """
        fd = self._fds.get(gen)
        try:
            actual = (
                os.fstat(fd.fileno()).st_size
                if fd is not None
                else os.path.getsize(path)
            )
        except OSError:
            actual = -1
        if actual == size:
            return
        if fd is not None:
            fd.truncate(size)
            os.fsync(fd.fileno())
        else:
            with open(path, "r+b") as f:
                f.truncate(size)
                f.flush()
                os.fsync(f.fileno())

    def _reconcile_chunk(self, gen: int, path: str, actual: int) -> int:
        """Make a chunk's recorded size match its referenced extent.

        The authoritative length of a chunk is the end of its last *referenced*
        block.  Older builds could commit a block whose append was placed past
        the recorded size (or leave an uncommitted append behind after a write
        error), which made the next startup truncate live data.  Preserve every
        fully present referenced block and drop only the unreferenced tail.
        Returns the reconciled size.
        """
        ref_end = self._referenced_end(gen)
        if actual < ref_end:
            # A reference extends past the end of the file: that block was
            # already incomplete (reads report a short read) and cannot be
            # resurrected.  Keep the bytes that are present so every other
            # referenced block stays readable.
            self._db.execute("UPDATE chunks SET size=? WHERE gen=?", (actual, gen))
            return actual
        if actual > ref_end:
            self._truncate_chunk(gen, path, ref_end)
        self._db.execute("UPDATE chunks SET size=? WHERE gen=?", (ref_end, gen))
        return ref_end

    def _recover(self) -> None:
        """Crash recovery: reconcile chunk files, rows and GC runs."""
        # 1. interrupted GC runs become failed/retryable
        self._db.execute(
            "UPDATE gc_runs SET state=?, error=?, updated_at=? "
            "WHERE state=?",
            (GC_FAILED, "interrupted by restart", time.time(), GC_RUNNING),
        )

        # 2. reconcile chunk rows against files
        for row in self._db.execute("SELECT gen, path, size, state FROM chunks"):
            gen, path, size, state = row["gen"], row["path"], row["size"], row["state"]
            if state == CHUNK_DELETED:
                # a file left behind by an interrupted deletion is unreferenced
                refs = self._db.execute(
                    "SELECT COUNT(*) AS c FROM blocks WHERE state=? AND gen=?",
                    (STATE_DATA, gen),
                ).fetchone()["c"]
                if refs:
                    raise DiskError(
                        f"chunk {gen} is marked deleted but {refs} blocks "
                        "still reference it"
                    )
                if os.path.exists(path):
                    try:
                        os.remove(path)
                    except OSError:
                        pass
                continue
            if not os.path.exists(path):
                refs = self._db.execute(
                    "SELECT COUNT(*) AS c FROM blocks WHERE state=? AND gen=?",
                    (STATE_DATA, gen),
                ).fetchone()["c"]
                if refs:
                    raise DiskError(
                        f"chunk {gen} missing but {refs} blocks still reference it"
                    )
                # deletion committed before the chunk-state update
                self._db.execute(
                    "UPDATE chunks SET state=? WHERE gen=?", (CHUNK_DELETED, gen)
                )
                continue
            # Reconcile against referenced extents rather than the recorded
            # size alone: builds predating this fix could record a size smaller
            # than committed references, so a plain truncate(size) destroyed
            # live blocks.  Unreferenced tail bytes (failed relocations) go.
            actual = os.path.getsize(path)
            self._reconcile_chunk(gen, path, actual)
            if state == CHUNK_ACTIVE:
                self._open_chunk_fd(gen)
            elif state == CHUNK_SEALED:
                # kept closed until needed
                pass

        # 3. active generation must be usable
        active_gen = int(self._meta_get("active_gen"))
        active_state = self._db.execute(
            "SELECT state FROM chunks WHERE gen=?", (active_gen,)
        ).fetchone()
        if active_state is None or active_state["state"] != CHUNK_ACTIVE:
            raise DiskError(f"active generation {active_gen} is not usable")
        self._fd(active_gen)

        # 4. remove orphan .bin files in the dedicated chunks directory
        known = {
            row["path"]
            for row in self._db.execute("SELECT path FROM chunks")
        }
        for name in os.listdir(self.chunks_dir):
            full = os.path.join(self.chunks_dir, name)
            if name.endswith(".bin") and os.path.isfile(full) and full not in known:
                try:
                    os.remove(full)
                except OSError:
                    pass

    # ------------------------------------------------------------- validation
    @property
    def block_count(self) -> int:
        return int(self._meta_get("block_count"))

    @property
    def template_size(self) -> int:
        return int(self._meta_get("template_size"))

    @property
    def active_gen(self) -> int:
        return int(self._meta_get("active_gen"))

    def _validate_index(self, index: int) -> None:
        if not isinstance(index, int) or isinstance(index, bool):
            raise BlockOutOfRange("block index must be an integer")
        if index < 0 or index >= self.block_count:
            raise BlockOutOfRange(
                f"block index {index} out of range [0, {self.block_count})"
            )

    # ------------------------------------------------------------------- I/O
    def _write_all(self, fd, data: bytes) -> None:
        view = memoryview(data)
        written = 0
        while written < len(view):
            n = fd.write(view[written:])
            if not n:
                raise DiskError("short write while appending to chunk")
            written += n
        os.fsync(fd.fileno())

    def _read_exact(self, fd, offset: int, length: int) -> bytes:
        """Read exactly ``length`` bytes at ``offset`` (raw files may short-read)."""
        fd.seek(offset)
        chunks = []
        remaining = length
        while remaining > 0:
            buf = fd.read(remaining)
            if not buf:
                break
            chunks.append(buf)
            remaining -= len(buf)
        return b"".join(chunks)

    def _append_active(self, gen: int, data: bytes, offset: Optional[int] = None) -> int:
        """Append data to a chunk, fsync, return the offset.

        The write hits disk *before* any metadata referencing it is committed,
        so a committed block reference can never dangle.  ``offset`` lets the
        caller place the append at the size recorded in metadata instead of
        blindly seeking to EOF: if a previous batch died after appending but
        before committing, its orphan tail is overwritten rather than leaving
        a gap between the recorded size and the physical EOF.
        """
        fd = self._fd(gen)
        if offset is None:
            offset = os.fstat(fd.fileno()).st_size
        fd.seek(offset)
        self._write_all(fd, data)
        return offset

    def write_block(self, index: int, data) -> None:
        self._validate_index(index)
        if not isinstance(data, (bytes, bytearray)) or len(data) != BLOCK_SIZE:
            raise BadBlockSize(f"writes must be exactly {BLOCK_SIZE} bytes")
        data = bytes(data)
        with self._lock:
            gen = self.active_gen
            row = self._db.execute(
                "SELECT size FROM chunks WHERE gen=?", (gen,)
            ).fetchone()
            if row is None:
                raise DiskError(f"active generation {gen} disappeared")
            # Append at the size recorded in metadata, not the physical EOF, so
            # an orphan tail (append whose metadata never committed) is
            # overwritten instead of becoming a gap.  Keeping file length equal
            # to the recorded size is what makes startup reconciliation safe.
            base_size = row["size"]
            self._truncate_chunk(gen, self._chunk_path(gen), base_size)
            offset = self._append_active(gen, data, offset=base_size)
            new_size = offset + len(data)
            self._db.execute("BEGIN IMMEDIATE")
            try:
                self._db.execute(
                    "INSERT INTO blocks(block_index,state,gen,offset,length) "
                    "VALUES(?,?,?,?,?) "
                    "ON CONFLICT(block_index) DO UPDATE SET "
                    "state=excluded.state, gen=excluded.gen, "
                    "offset=excluded.offset, length=excluded.length",
                    (index, STATE_DATA, gen, offset, BLOCK_SIZE),
                )
                self._db.execute(
                    "UPDATE chunks SET size=? WHERE gen=?",
                    (new_size, gen),
                )
                self._db.execute("COMMIT")
            except Exception:
                self._db.execute("ROLLBACK")
                # the appended bytes are unreferenced; remove the tail
                try:
                    self._truncate_chunk(gen, self._chunk_path(gen), base_size)
                except OSError:
                    pass
                raise

    def discard_block(self, index: int) -> None:
        self._validate_index(index)
        with self._lock:
            self._db.execute("BEGIN IMMEDIATE")
            try:
                self._db.execute(
                    "INSERT INTO blocks(block_index,state,gen,offset,length) "
                    "VALUES(?,?,NULL,NULL,NULL) "
                    "ON CONFLICT(block_index) DO UPDATE SET "
                    "state=excluded.state, gen=NULL, offset=NULL, length=NULL",
                    (index, STATE_DISCARDED),
                )
                self._db.execute("COMMIT")
            except Exception:
                self._db.execute("ROLLBACK")
                raise

    def discard_blocks(self, indices) -> int:
        for index in indices:
            self.discard_block(index)
        return len(indices)

    def read_block(self, index: int) -> bytes:
        self._validate_index(index)
        with self._lock:
            row = self._db.execute(
                "SELECT state,gen,offset,length FROM blocks WHERE block_index=?",
                (index,),
            ).fetchone()
            if row is None or row["state"] == STATE_TEMPLATE:
                return self._read_template(index)
            if row["state"] == STATE_DISCARDED:
                return ZERO_BLOCK
            gen, offset, length = row["gen"], row["offset"], row["length"]
            fd = self._fd(gen)
            buf = self._read_exact(fd, offset, length)
            if len(buf) != length:
                raise DiskError(
                    f"short read from chunk {gen} offset {offset}: "
                    f"wanted {length}, got {len(buf)}"
                )
            return buf

    def _read_template(self, index: int) -> bytes:
        start = index * BLOCK_SIZE
        self._template_fd.seek(start)
        available = max(0, self.template_size - start)
        buf = self._template_fd.read(min(BLOCK_SIZE, available))
        if len(buf) < BLOCK_SIZE:
            buf = buf + b"\x00" * (BLOCK_SIZE - len(buf))
        return buf

    def block_status(self, index: int) -> str:
        self._validate_index(index)
        with self._lock:
            row = self._db.execute(
                "SELECT state FROM blocks WHERE block_index=?", (index,)
            ).fetchone()
            if row is None:
                return STATE_NAMES[STATE_TEMPLATE]
            return STATE_NAMES[row["state"]]

    # --------------------------------------------------------------- stats
    def _chunk_file_bytes(self) -> int:
        """Sum of the on-disk lengths of every chunk file in ``chunks/``.

        Reported bytes describe the bytes actually occupying disk, not the
        sizes recorded in metadata: an append that failed after writing (or a
        relocation copy whose reference lost a race) can leave an unreferenced
        tail behind until the next reclamation or restart.  Scanning the
        directory also counts any file left behind by an interrupted deletion.
        """
        total = 0
        try:
            names = os.listdir(self.chunks_dir)
        except OSError:
            return 0
        for name in names:
            if not name.endswith(".bin"):
                continue
            full = os.path.join(self.chunks_dir, name)
            try:
                if os.path.isfile(full):
                    total += os.path.getsize(full)
            except OSError:
                pass
        return total

    def stats(self) -> dict:
        with self._lock:
            rows = self._db.execute(
                "SELECT state, COUNT(*) AS c FROM blocks GROUP BY state"
            ).fetchall()
            counts = {STATE_NAMES[STATE_TEMPLATE]: 0,
                      STATE_NAMES[STATE_DATA]: 0,
                      STATE_NAMES[STATE_DISCARDED]: 0}
            for row in rows:
                counts[STATE_NAMES[row["state"]]] = row["c"]
            counts[STATE_NAMES[STATE_TEMPLATE]] = (
                self.block_count
                - counts[STATE_NAMES[STATE_DATA]]
                - counts[STATE_NAMES[STATE_DISCARDED]]
            )
            live = self._db.execute(
                "SELECT COALESCE(SUM(length),0) AS s FROM blocks WHERE state=?",
                (STATE_DATA,),
            ).fetchone()["s"]
            total_chunk_bytes = self._chunk_file_bytes()
            return {
                "block_count": self.block_count,
                "block_size": BLOCK_SIZE,
                "blocks": counts,
                "active_gen": self.active_gen,
                "chunks": {
                    row["state"]: row["s"] or 0
                    for row in self._db.execute(
                        "SELECT state, SUM(size) AS s FROM chunks "
                        "WHERE state != ? GROUP BY state",
                        (CHUNK_DELETED,),
                    )
                },
                "differential_bytes": total_chunk_bytes,
                "live_bytes": live,
                "garbage_bytes": max(0, total_chunk_bytes - live),
            }

    def _garbage_bytes(self) -> int:
        with self._lock:
            total = self._chunk_file_bytes()
            live = self._db.execute(
                "SELECT COALESCE(SUM(length),0) AS s FROM blocks WHERE state=?",
                (STATE_DATA,),
            ).fetchone()["s"]
            return max(0, total - live)

    # ------------------------------------------------------------- GC runs
    def list_gc_runs(self, limit: int = 20) -> list[dict]:
        with self._lock:
            rows = self._db.execute(
                "SELECT * FROM gc_runs ORDER BY run_id DESC LIMIT ?", (limit,)
            ).fetchall()
            return [self._run_dict(r) for r in rows]

    def get_gc_run(self, run_id: int) -> Optional[dict]:
        with self._lock:
            row = self._db.execute(
                "SELECT * FROM gc_runs WHERE run_id=?", (run_id,)
            ).fetchone()
            return self._run_dict(row) if row else None

    @staticmethod
    def _run_dict(row: sqlite3.Row) -> dict:
        return {
            "run_id": row["run_id"],
            "state": row["state"],
            "old_gens": [int(g) for g in row["old_gens"].split(",") if g],
            "bytes_reclaimed": row["bytes_reclaimed"],
            "bytes_copied": row["bytes_copied"],
            "error": row["error"],
            "created_at": row["created_at"],
            "updated_at": row["updated_at"],
        }

    def _gc_busy(self) -> bool:
        """True only when THIS store's own worker thread is still alive."""
        thread = self._gc_thread
        return bool(
            thread is not None
            and thread.is_alive()
            and getattr(thread, "_diffdisk_store", None) is self
        )

    def gc_running(self) -> bool:
        with self._lock:
            return self._gc_busy()

    def start_gc(self) -> dict:
        """Start a reclamation run in a background thread.

        Seals the active generation so every write from this point lands in a
        fresh chunk, then schedules relocation/sweep of all sealed chunks.
        Returns the run record immediately; reads and writes keep being
        served while the run proceeds.
        """
        with self._lock:
            if self._gc_busy():
                raise GCConflict("a garbage collection run is already running")

            # Nothing to reclaim: don't churn generations for a clean store.
            if self._garbage_bytes() == 0:
                now = time.time()
                cur = self._db.execute(
                    "INSERT INTO gc_runs(state,old_gens,bytes_reclaimed,"
                    "bytes_copied,error,created_at,updated_at) "
                    "VALUES(?,?,0,0,?,?,?)",
                    (GC_DONE, "", "nothing to reclaim", now, now),
                )
                return self.get_gc_run(cur.lastrowid)

            active_gen = self.active_gen
            new_gen = max(active_gen + 1, self._max_chunk_gen() + 1)
            sealed = [
                row["gen"]
                for row in self._db.execute(
                    "SELECT gen FROM chunks WHERE state IN (?,?) ORDER BY gen",
                    (CHUNK_ACTIVE, CHUNK_SEALED),
                )
            ]
            now = time.time()
            self._db.execute("BEGIN IMMEDIATE")
            try:
                self._create_chunk(new_gen)  # fresh write target
                self._db.execute(
                    "UPDATE chunks SET state=? WHERE gen=?",
                    (CHUNK_SEALED, active_gen),
                )
                self._meta_set("active_gen", new_gen)
                cur = self._db.execute(
                    "INSERT INTO gc_runs(state,old_gens,created_at,updated_at) "
                    "VALUES(?,?,?,?)",
                    (GC_RUNNING, ",".join(str(g) for g in sealed), now, now),
                )
                run_id = cur.lastrowid
                self._db.execute("COMMIT")
            except Exception:
                self._db.execute("ROLLBACK")
                # rollback means the new chunk row never existed; drop the file
                self._fds.pop(new_gen, None)
                path = self._chunk_path(new_gen)
                if os.path.exists(path):
                    try:
                        os.remove(path)
                    except OSError:
                        pass
                raise
            self._fsync_dir(self.chunks_dir)

            thread = threading.Thread(
                target=self._gc_worker,
                args=(run_id, sealed, new_gen),
                name=f"gc-run-{run_id}",
                daemon=True,
            )
            thread._diffdisk_store = self
            self._gc_thread = thread
            thread.start()
            return self.get_gc_run(run_id)

    def retry_gc(self, run_id: int) -> dict:
        """Retry a failed run. Relocation already performed is not undone."""
        with self._lock:
            if self._gc_busy():
                raise GCConflict("a garbage collection run is already running")
            row = self._db.execute(
                "SELECT * FROM gc_runs WHERE run_id=?", (run_id,)
            ).fetchone()
            if row is None:
                raise NotFound(f"gc run {run_id} not found")
            if row["state"] == GC_RUNNING:
                raise GCConflict(f"gc run {run_id} is already running")
            if row["state"] == GC_DONE:
                return self._run_dict(row)
            old_gens = [int(g) for g in row["old_gens"].split(",") if g]
            # only chunks that still exist on disk still need work
            pending = []
            for g in old_gens:
                chunk = self._db.execute(
                    "SELECT state FROM chunks WHERE gen=?", (g,)
                ).fetchone()
                if chunk is not None and chunk["state"] != CHUNK_DELETED:
                    pending.append(g)
            now = time.time()
            self._db.execute(
                "UPDATE gc_runs SET state=?, error=NULL, updated_at=? "
                "WHERE run_id=?",
                (GC_RUNNING, now, run_id),
            )
            thread = threading.Thread(
                target=self._gc_worker,
                args=(run_id, pending, self.active_gen),
                name=f"gc-run-{run_id}-retry",
                daemon=True,
            )
            thread._diffdisk_store = self
            self._gc_thread = thread
            thread.start()
            return self.get_gc_run(run_id)

    def _max_chunk_gen(self) -> int:
        row = self._db.execute("SELECT MAX(gen) AS m FROM chunks").fetchone()
        return row["m"] or 0

    def wait_for_gc(self, run_id: int, timeout: float = 30.0) -> dict:
        """Block until a run reaches a terminal state (test/helper utility)."""
        deadline = time.time() + timeout
        while time.time() < deadline:
            run = self.get_gc_run(run_id)
            if run is None:
                raise DiskError(f"gc run {run_id} not found")
            if run["state"] != GC_RUNNING:
                return run
            time.sleep(0.01)
        raise TimeoutError(f"gc run {run_id} did not finish within {timeout}s")

    def _gc_worker(self, run_id: int, old_gens: list[int], active_gen: int) -> None:
        """Sweep sealed generations. Batched; lock released between batches."""
        copied = 0
        old_total = 0
        try:
            for gen in old_gens:
                with self._lock:
                    chunk = self._db.execute(
                        "SELECT path, size, state FROM chunks WHERE gen=?",
                        (gen,),
                    ).fetchone()
                if chunk is None or chunk["state"] == CHUNK_DELETED:
                    continue
                old_total += chunk["size"]

                while True:
                    with self._lock:
                        rows = self._db.execute(
                            "SELECT block_index, offset, length FROM blocks "
                            "WHERE state=? AND gen=? ORDER BY block_index LIMIT ?",
                            (STATE_DATA, gen, self.gc_batch_size),
                        ).fetchall()
                        if not rows:
                            break
                        self._db.execute("BEGIN IMMEDIATE")
                        relocated: list[tuple[int, int, int]] = []
                        base_size = 0
                        try:
                            chunk_row = self._db.execute(
                                "SELECT size FROM chunks WHERE gen=?",
                                (active_gen,),
                            ).fetchone()
                            if chunk_row is None:
                                raise DiskError(
                                    f"active generation {active_gen} disappeared"
                                )
                            # Authoritative append position: the size recorded
                            # in metadata (not the physical EOF).  A previous
                            # failed batch may have left an orphan tail; drop
                            # it so the next committed reference starts at the
                            # recorded size and file length stays in lockstep
                            # with the metadata.
                            base_size = chunk_row["size"]
                            self._truncate_chunk(
                                active_gen, self._chunk_path(active_gen), base_size
                            )
                            new_size = base_size
                            for r in rows:
                                idx, off, length = (
                                    r["block_index"],
                                    r["offset"],
                                    r["length"],
                                )
                                old_fd = self._fd(gen)
                                payload = self._read_exact(old_fd, off, length)
                                if len(payload) != length:
                                    raise DiskError(
                                        f"short read while relocating block {idx} "
                                        f"from gen {gen}"
                                    )
                                new_off = self._append_active(
                                    active_gen, payload, offset=new_size
                                )
                                new_size += length
                                cur = self._db.execute(
                                    "UPDATE blocks SET gen=?, offset=?, length=? "
                                    "WHERE block_index=? AND state=? AND gen=? "
                                    "AND offset=?",
                                    (
                                        active_gen,
                                        new_off,
                                        length,
                                        idx,
                                        STATE_DATA,
                                        gen,
                                        off,
                                    ),
                                )
                                if cur.rowcount:
                                    copied += length
                                    relocated.append((idx, off, new_off))
                                # rowcount == 0 -> block was rewritten/discarded
                                # concurrently; the appended copy is harmless
                                # garbage collected by a future run.
                            self._db.execute(
                                "UPDATE chunks SET size=? WHERE gen=?",
                                (new_size, active_gen),
                            )
                            self._db.execute("COMMIT")
                        except Exception:
                            self._db.execute("ROLLBACK")
                            # Drop everything appended by this batch: none of
                            # its block references were committed, so the bytes
                            # are unreferenced and must not survive as a tail
                            # (a later startup would have to reconcile them).
                            try:
                                self._truncate_chunk(
                                    active_gen,
                                    self._chunk_path(active_gen),
                                    base_size,
                                )
                            except OSError:
                                pass
                            raise
                        # Hooks fire after commit, still under the store lock,
                        # so test/observer code may perform normal I/O without
                        # nesting SQLite transactions.
                        if self._gc_relocate_hook is not None:
                            for idx, old_off, new_off in relocated:
                                self._gc_relocate_hook(gen, idx, active_gen)

                # verify and sweep
                with self._lock:
                    leftovers = self._db.execute(
                        "SELECT COUNT(*) AS c FROM blocks WHERE state=? AND gen=?",
                        (STATE_DATA, gen),
                    ).fetchone()["c"]
                    if leftovers:
                        raise DiskError(
                            f"{leftovers} blocks still reference gen {gen}"
                        )
                    path = self._chunk_path(gen)
                    if os.path.exists(path):
                        os.remove(path)
                        self._fsync_dir(self.chunks_dir)
                    fd = self._fds.pop(gen, None)
                    if fd is not None:
                        fd.close()
                    self._db.execute(
                        "UPDATE chunks SET state=? WHERE gen=?",
                        (CHUNK_DELETED, gen),
                    )
                    now = time.time()
                    self._db.execute(
                        "UPDATE gc_runs SET state=?, bytes_copied=?, "
                        "updated_at=? WHERE run_id=?",
                        (GC_RUNNING, copied, now, run_id),
                    )

            reclaimed = old_total - copied
            if reclaimed < 0:
                reclaimed = 0
            with self._lock:
                now = time.time()
                self._db.execute(
                    "UPDATE gc_runs SET state=?, bytes_reclaimed=?, "
                    "bytes_copied=?, error=NULL, updated_at=? WHERE run_id=?",
                    (GC_DONE, reclaimed, copied, now, run_id),
                )
        except Exception as exc:  # worker must never die silently
            with self._lock:
                try:
                    self._db.execute(
                        "UPDATE gc_runs SET state=?, error=?, updated_at=? "
                        "WHERE run_id=?",
                        (GC_FAILED, str(exc), time.time(), run_id),
                    )
                except sqlite3.Error:
                    pass
        finally:
            with self._lock:
                self._gc_generation += 1

    # ------------------------------------------------------------- lifecycle
    def close(self) -> None:
        # Do not close SQLite out from under a still-running worker of this
        # instance; wait briefly for it to reach a terminal state.
        thread = self._gc_thread
        if thread is not None and thread.is_alive():
            thread.join(timeout=30)
        with self._lock:
            self._closed = True
            for fd in list(self._fds.values()):
                try:
                    fd.close()
                except OSError:
                    pass
            self._fds.clear()
            if self._template_fd is not None:
                self._template_fd.close()
                self._template_fd = None
            self._db.close()
