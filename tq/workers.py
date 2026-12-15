import math
import os
import threading
from dataclasses import dataclass, field
from pathlib import Path
from typing import Optional
from uuid import uuid4
from sqlalchemy import select, update
from collections.abc import Iterator

from .exceptions import Cancelled
from .models import File, QueueState, Torrent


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

    def _claim_next(self, session, *conditions, **changes):
        next_hash = (
            select(Torrent.hash)
            .where(Torrent.owner_id.is_(None), *conditions)
            .order_by(Torrent.queue_position)
            .limit(1)
            .scalar_subquery()
        )
        stmt = (
            update(Torrent)
            .where(Torrent.hash == next_hash)
            .values(owner_id=uuid4().hex, **changes)
            .returning(
                Torrent.hash, Torrent.owner_id, Torrent.name,
                Torrent.magnet, Torrent.meta, Torrent.saved_state,
            )
            .execution_options(synchronize_session=False)
        )
        row = session.execute(stmt).mappings().one_or_none()
        return Run(**row) if row else None


@dataclass
class Run:
    hash: str
    owner_id: str
    name: Optional[str]
    magnet: str
    meta: dict
    saved_state: Optional[dict]
    cancel: threading.Event = field(default_factory=threading.Event)
    cause: Optional[str] = None
    completed_at: Optional[float] = None
    thread: Optional[threading.Thread] = None

    def check(self):
        if self.cancel.is_set():
            raise Cancelled(self.cause)


def _inspection_owner(run):
    return (
        Torrent.hash == run.hash,
        Torrent.queue_state == QueueState.ACTIVE,
        Torrent.inspection.is_(None),
        Torrent.owner_id == run.owner_id,
    )


def _update_inspection(session, run, **changes):
    stmt = update(Torrent).where(*_inspection_owner(run)).values(**changes)
    with session.begin() as s:
        if s.execute(stmt).rowcount != 1:
            raise Cancelled("Inspection no longer owns this torrent")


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
        ).where(*_inspection_owner(self._run))
        with self._session() as s:
            row = s.execute(stmt).one_or_none()
        if row is None or row.snapshot is None:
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

        _update_inspection(self._session, self._run, select_files=indices)


class InspectWorker(Worker):
    def _next(self):
        with self.session.begin() as s:
            return self._claim_next(
                s,
                Torrent.queue_state == QueueState.ACTIVE,
                Torrent.inspection.is_(None),
                Torrent.snapshot.is_not(None),
            )

    def _release(self, run):
        _update_inspection(self.session, run, owner_id=None)


class ProcessWorker(Worker):
    def _next(self):
        with self.session.begin() as s:
            run = self._claim_next(
                s,
                Torrent.queue_state == QueueState.READY,
                queue_state=QueueState.PROCESSING,
            )
            if run is None:
                return None
            files = s.scalars(select(File).where(File.hash == run.hash).order_by(File.file_id)).all()
            return run, build_process_info(run, files, self.save_dir)
