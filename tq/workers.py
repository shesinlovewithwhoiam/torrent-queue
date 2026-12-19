import threading
import traceback
from dataclasses import dataclass, field
from time import monotonic
from types import SimpleNamespace
from typing import Optional
from uuid import uuid4

from sqlalchemy import case, func, select, update

from .api import (
    Accept, Download, File, LocalFile, Reject, Torrent as TorrentInfo,
    validate_decision, validate_outcome,
)
from .exceptions import Cancelled, SelectionError
from .inspection import Inspection
from .models import File as StoredFile, InspectionResult, QueueState, Torrent, set_queue_state
from .utils import local_path


class Worker:
    def __init__(self, queue, fn):
        self.queue = queue
        self.session = queue.sessionmaker
        self.fn = fn
        self.save_dir = queue.save_path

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

    def _end_run(self, run, state, *, reason=None, cleanup=None, details=None):
        with self.session.begin() as s:
            s.connection().exec_driver_sql("BEGIN IMMEDIATE")
            torrent = s.get(Torrent, run.hash)
            if torrent is None or torrent.owner_id != run.owner_id or torrent.queue_state != self._claimed_state:
                raise Cancelled("Worker no longer owns this torrent")
            if state != QueueState.INTERRUPTED:
                run.check()

            if self._claimed_state == QueueState.ACTIVE:
                torrent.inspection = InspectionResult.REJECTED if state == QueueState.INVALID else InspectionResult.FAILED
            torrent.reason = reason
            torrent.pending_cleanup = cleanup
            if state == QueueState.FAILED:
                torrent.failed_during = "inspection" if self._claimed_state == QueueState.ACTIVE else "processing"
                torrent.traceback = details
            set_queue_state(torrent, state)

    def _fail(self, run, error):
        reason = f"{type(error).__name__}: {error}"
        details = "".join(traceback.format_exception(error))
        self._end_run(run, QueueState.FAILED, reason=reason, details=details)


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


def _update_inspection(session, run, *, approved_files=(), **changes):
    stmt = update(Torrent).where(*_inspection_owner(run)).values(**changes)
    with session.begin() as s:
        version = s.scalar(stmt.returning(Torrent.selection_version))
        if version is None:
            raise Cancelled("Inspection no longer owns this torrent")
        s.add_all(
            StoredFile(hash=run.hash, file_id=f.index, filename=str(f.relative), size=f.size)
            for f in approved_files
        )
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

    def request(self, ids, sequential, first_last):
        self.run.check()
        version = _update_inspection(
            self.session, self.run,
            select_files=list(ids),
            sequential=sequential,
            first_last=first_last,
            selection_version=Torrent.selection_version + 1,
            snapshot=None,
        )
        return self.run.owner_id, version, monotonic() + self.CONFIRMATION_TIMEOUT

    @property
    def all_files(self):
        files = self._read(Torrent.all_files).all_files
        return tuple((f['index'], f['name'], f['size']) for f in files)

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
            file_progress={f['index']: f['progress'] for f in files},
            client_complete=row.snapshot['is_final'],
            sequential=row.snapshot['sequential'],
            first_last=row.snapshot['first_last'],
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
    _claimed_state = QueueState.ACTIVE

    def _make_inspection(self, run, initial_state=None):
        torrent = TorrentInfo(run.hash, run.name, run.magnet, run.meta)
        backend = _QueueBackend(run, self.session, self.save_dir)
        return Inspection(
            torrent, backend, initial_state=initial_state, checkpoint=run.saved_state,
            sequential=self.queue.sequential, first_last=self.queue.first_last,
        )

    def _next(self):
        running_inspections = (
            select(func.count())
            .where(Torrent.queue_state == QueueState.ACTIVE, Torrent.owner_id.is_not(None))
            .scalar_subquery()
        )
        with self.session.begin() as s:
            return self._claim_next(
                s,
                Torrent.queue_state == QueueState.ACTIVE,
                Torrent.inspection.is_(None),
                Torrent.all_files.is_not(None),
                running_inspections < self.queue.max_inspectors,
            )

    def _finish(self, job, decision):
        run = job._backend.run
        run.check()
        if isinstance(decision, Reject):
            self._end_run(run, QueueState.INVALID, reason=decision.reason, cleanup=decision.cleanup)
            return
        try:
            self._accept(job, decision)
        except (TypeError, ValueError) as error:
            self._fail(run, error)
            raise

    def _accept(self, job, decision):
        if not isinstance(decision, Accept):
            raise TypeError("Inspector must return Accept or Reject")
        validate_decision(decision, job.files)
        sequential, first_last = job._preferences(decision.sequential, decision.first_last)
        run = job._backend.run
        run.check()
        _update_inspection(
            self.session, run,
            approved_files=decision.files,
            inspection=InspectionResult.CLEARED,
            process_data=decision.data,
            select_files=[f.index for f in decision.files],
            sequential=sequential,
            first_last=first_last,
            selection_version=Torrent.selection_version + 1,
            snapshot=None,
            owner_id=None,
        )

    def _release(self, run):
        _update_inspection(self.session, run, owner_id=None)


class ProcessWorker(Worker):
    _claimed_state = QueueState.PROCESSING

    def _next(self):
        with self.session.begin() as s:
            return self._claim_next(
                s,
                Torrent.queue_state == QueueState.READY,
                queue_state=QueueState.PROCESSING,
            )

    def _finish(self, run, outcome):
        run.check()
        try:
            validate_outcome(outcome)
        except TypeError as error:
            self._fail(run, error)
            raise
        self._end_run(run, QueueState.DONE, cleanup=outcome.cleanup)

    def _interrupt(self, run, reason):
        self._end_run(run, QueueState.INTERRUPTED, reason=reason)

    def _make_download(self, run):
        try:
            return self._load_download(run)
        except (OSError, TypeError, ValueError, RuntimeError) as error:
            self._fail(run, error)
            raise

    def _load_download(self, run):
        run.check()
        with self.session() as s:
            torrent = s.scalar(select(Torrent).where(
                Torrent.hash == run.hash,
                Torrent.queue_state == QueueState.PROCESSING,
                Torrent.owner_id == run.owner_id,
            ))
            if torrent is None:
                raise Cancelled("Processor no longer owns this torrent")
            rows = sorted(torrent.files, key=lambda f: f.file_id)
            if not rows or [f.file_id for f in rows] != torrent.select_files:
                raise ValueError("Stored files differ from approved files")
            files = [File(f.file_id, f.filename, f.size) for f in rows]
            data = torrent.process_data
            if data is None:
                raise ValueError("Missing processor data")

        root = self.save_dir.resolve()
        local = tuple(LocalFile(f, local_path(root, f, required=True)) for f in files)
        run.check()
        info = TorrentInfo(run.hash, run.name, run.magnet, run.meta)
        return Download(info, local, data)
