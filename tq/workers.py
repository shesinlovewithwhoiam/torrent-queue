import datetime
import logging
import math
import os
import threading
from dataclasses import dataclass, field
from pathlib import Path
from typing import Optional
from sqlalchemy import select, update
from collections.abc import Iterator

from .exceptions import Cancelled
from .models import File, QueueState, Torrent


logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class SnapshotFile:
    index: int
    name: str
    path: Path
    size: int
    progress: float
    selected: bool


@dataclass(frozen=True)
class Snapshot:
    hash: str
    name: str
    progress: float
    is_complete: bool
    files: list[SnapshotFile]
    meta: dict[str, object]


def build_info(hash, meta, snapshot, save_dir, pending=None):
    wanted = set(pending or [])
    files = [
        SnapshotFile(
            index=f['index'],
            name=f['name'],
            path=save_dir / f['name'],
            size=f['size'],
            progress=f['progress'],
            selected=f['index'] in wanted if wanted else f['priority'] > 0,
        )
        for f in snapshot['files']
    ]
    torrent = snapshot['torrent']
    return Snapshot(
        hash=hash,
        name=torrent['name'],
        progress=torrent['progress'],
        is_complete=snapshot['is_final'] and not wanted,
        files=files,
        meta=meta or {},
    )



@dataclass(frozen=True)
class ProcessFile:
    index: int
    name: str
    path: Path
    size: int


@dataclass(frozen=True)
class ProcessInfo:
    hash: str
    name: Optional[str]
    meta: Optional[dict]
    magnet: str
    files: list[ProcessFile] = field(default_factory=list)

def build_process_info(torrent, files, save_dir):
    return ProcessInfo(
        hash=torrent.hash, name=torrent.name, meta=torrent.meta, magnet=torrent.magnet,
        files=[ProcessFile(f.file_id, f.filename, save_dir / f.filename, f.size) for f in files],
    )



class Worker:
    def __init__(self, config, session, fn):
        self.session = session
        self.fn = fn
        self.save_dir = Path(os.path.abspath(os.path.expanduser(config['qbit']['save_path'])))


@dataclass
class Run:
    hash: str
    name: Optional[str]
    time_began: Optional[datetime.datetime]
    meta: dict
    cancel: threading.Event = field(default_factory=threading.Event)
    cause: Optional[str] = None
    completed_at: Optional[float] = None
    thread: Optional[threading.Thread] = None

    def check(self):
        if self.cancel.is_set():
            raise Cancelled(self.cause)


def _fence(run):
    return (
        Torrent.hash == run.hash,
        Torrent.queue_state == QueueState.ACTIVE,
        Torrent.inspection.is_(None),
        Torrent.time_began == run.time_began,
    )


def _file_indices(files):
    try:
        raw = list(files)
    except TypeError:
        raise TypeError(f"t.select needs an iterable of file indices, got {files!r}") from None
    indices = []
    for f in raw:
        i = getattr(f, 'index', f)
        if isinstance(i, bool) or not isinstance(i, int) or i < 0:
            raise TypeError(f"t.select got an invalid file index: {f!r}")
        indices.append(i)
    if not indices:
        raise TypeError("t.select needs at least one file.")
    return sorted(set(indices))


class Inspection:
    POLL_INTERVAL = 0.5

    def __init__(self, run, session, save_dir):
        self._run = run
        self._session = session
        self._save_dir = save_dir
        self.hash = run.hash
        self.meta = run.meta

    def _latest(self):
        self._run.check()
        stmt = select(
            Torrent.snapshot, Torrent.select_files, Torrent.meta,
            Torrent.queue_state, Torrent.time_began, Torrent.inspection,
        ).where(Torrent.hash == self.hash)
        with self._session() as s:
            row = s.execute(stmt).one_or_none()
        if (row is None or row.queue_state != QueueState.ACTIVE or row.inspection is not None
                or row.time_began != self._run.time_began or row.snapshot is None):
            raise Cancelled("torrent changed")
        return row

    def snapshot(self) -> Snapshot:
        row = self._latest()
        return build_info(self.hash, row.meta, row.snapshot, self._save_dir, row.select_files)

    def while_downloading(self) -> Iterator[Snapshot]:
        last = None
        while True:
            snap = self.snapshot()
            if snap.is_complete:
                return
            progress = {f.index: f.progress for f in snap.files}
            if progress != last:
                last = progress
                yield snap
            else:
                self.sleep(self.POLL_INTERVAL)

    def wait_complete(self) -> Snapshot:
        while not (snap := self.snapshot()).is_complete:
            self.sleep(self.POLL_INTERVAL)
        return snap


    def sleep(self, seconds):
        if isinstance(seconds, bool) or not isinstance(seconds, (int, float)) or not 0 < seconds < math.inf:
            raise TypeError(f"t.sleep needs a positive number of seconds, got {seconds!r}")
        self._run.check()
        self._run.cancel.wait(seconds)
        self._run.check()

    def select(self, files):
        row = self._latest()

        indices = _file_indices(files)
        have = {f['index'] for f in row.snapshot['files']}
        missing = [i for i in indices if i not in have]
        if missing:
            span = f"indices {min(have)} to {max(have)}" if have else "no files"
            raise ValueError(f"t.select got file indices that are not in this torrent: {missing}. It has {len(have)} files ({span})")

        stmt = update(Torrent).where(*_fence(self._run)).values(select_files=indices).execution_options(synchronize_session=False)
        with self._session() as s:
            written = s.execute(stmt).rowcount == 1
            s.commit()
        if not written:
            raise Cancelled("torrent changed")




class InspectWorker(Worker):
    def _eligible(self):
        stmt = select(Torrent.hash, Torrent.name, Torrent.time_began, Torrent.client_state, Torrent.meta).where(
            Torrent.queue_state == QueueState.ACTIVE,
            Torrent.inspection.is_(None),
            Torrent.snapshot_at.is_not(None),
        )
        with self.session() as s:
            return {r.hash: r for r in s.execute(stmt)}

class ProcessWorker(Worker):
    def __init__(self, config, session, fn):
        super().__init__(config, session, fn)
        self._held = None

    def _start(self):
        stmt = (
            update(Torrent)
            .where(Torrent.queue_state == QueueState.PROCESSING)
            .values(queue_state=QueueState.FAILED, reason="Processor died while processing this torrent")
            .execution_options(synchronize_session=False)
        )
        with self.session() as s:
            died = s.execute(stmt).rowcount
            s.commit()
        if died:
            logger.warning(f"{died} torrent(s) were left in PROCESSING by an earlier run and are now FAILED")

    def _next(self):
        due = (
            select(Torrent.hash)
            .where(Torrent.queue_state == QueueState.READY)
            .order_by(Torrent.queue_position)
            .limit(1)
            .scalar_subquery()
        )
        stmt = (
            update(Torrent)
            .where(Torrent.hash == due, Torrent.queue_state == QueueState.READY)
            .values(queue_state=QueueState.PROCESSING)
            .returning(Torrent.hash, Torrent.name, Torrent.meta, Torrent.magnet)
            .execution_options(synchronize_session=False)
        )
        with self.session() as s:
            row = s.execute(stmt).one_or_none()
            s.commit()
            if row is None:
                return None
            self._held = row.hash
            files = s.scalars(select(File).where(File.hash == row.hash).order_by(File.file_id)).all()

        return build_process_info(row, files, self.save_dir)

    def _cleanup(self):
        if self._held is None:
            return
        try:
            stmt = (
                update(Torrent)
                .where(Torrent.hash == self._held, Torrent.queue_state == QueueState.PROCESSING)
                .values(queue_state=QueueState.READY)
                .execution_options(synchronize_session=False)
            )
            with self.session() as s:
                s.execute(stmt)
                s.commit()
        except Exception:
            logger.warning(f"Failed to release {self._held}. It stays PROCESSING and will be marked FAILED on the next start")
        self._held = None
