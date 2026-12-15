import os
import threading
from dataclasses import dataclass, field
from pathlib import Path
from time import monotonic
from types import SimpleNamespace
from typing import Optional
from uuid import uuid4

from sqlalchemy import case, select, update

from .api import Torrent as TorrentInfo
from .exceptions import Cancelled, SelectionError
from .inspection import Inspection
from .models import File, QueueState, Torrent
from .utils import local_path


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
        version = s.scalar(stmt.returning(Torrent.selection_version))
        if version is None:
            raise Cancelled("Inspection no longer owns this torrent")
        return version


class _QueueBackend:
    POLL_INTERVAL = 0.5
    CONFIRMATION_TIMEOUT = 30

    def __init__(self, run, session, save_dir):
        self.run = run
        self.session = session
        self.save_dir = save_dir.resolve()

    def _read(self, *columns):
        self.run.check()
        with self.session() as s:
            row = s.execute(select(*columns).where(*_inspection_owner(self.run))).one_or_none()
        if row is None:
            raise Cancelled("Inspection no longer owns this torrent")
        return row

    def check_active(self):
        self._read(Torrent.hash)

    def save(self, data):
        self.run.check()
        _update_inspection(self.session, self.run, saved_state=data)

    def request(self, ids):
        self.run.check()
        version = _update_inspection(
            self.session, self.run,
            select_files=list(ids),
            selection_version=Torrent.selection_version + 1,
            snapshot=None,
        )
        return version, monotonic() + self.CONFIRMATION_TIMEOUT

    def _status(self, after_update_num=-1):
        changed = Torrent.update_num > after_update_num
        snapshot = case((changed, Torrent.snapshot)).label('snapshot')
        row = self._read(Torrent.selection_version, Torrent.update_num, snapshot)
        if row.snapshot is None:
            return None

        files = row.snapshot['files']
        return SimpleNamespace(
            hash=self.run.hash,
            attempt_id=self.run.owner_id,
            selection_version=row.selection_version,
            update_num=row.update_num,
            enabled_ids=frozenset(f['index'] for f in files if f['priority'] > 0),
            all_files=tuple((f['index'], f['name'], f['size']) for f in files),
            file_progress={f['index']: f['progress'] for f in files},
            client_complete=row.snapshot['is_final'],
        )

    def current(self):
        status = self._status()
        if status is None:
            raise SelectionError("No confirmed selection")
        return status

    def wait_change(self, after_update_num, deadline):
        while deadline is None or monotonic() < deadline:
            status = self._status(after_update_num)
            if status is not None:
                return status
            self.sleep_until(deadline)

    def sleep_until(self, deadline):
        delay = self.POLL_INTERVAL
        if deadline is not None:
            delay = min(delay, max(0, deadline - monotonic()))
        self.run.cancel.wait(delay)

    def local_path(self, file, *, required):
        return local_path(self.save_dir, file, required=required)


class InspectWorker(Worker):
    def _make_inspection(self, run, initial_state=None):
        torrent = TorrentInfo(run.hash, run.name, run.magnet, run.meta)
        backend = _QueueBackend(run, self.session, self.save_dir)
        return Inspection(torrent, backend, initial_state=initial_state, checkpoint=run.saved_state)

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
